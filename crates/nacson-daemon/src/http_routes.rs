use std::sync::Arc;

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, RawQuery, State};
use axum::http::header::{
    ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, ETAG, IF_NONE_MATCH, VARY,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use nacson_core::{ContentEncoding, PayloadSelection};
use nacson_proto::{EnvironmentId, NodeId, SeqCursor, ThreadId, TimelineEvent};
use nacson_ssh::SshError;
use serde::Deserialize;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};

use crate::{DaemonState, HistoryLookup};

const MAX_PAIR_BODY_BYTES: usize = 4 * 1024;
const WS_CLOSE_GOING_AWAY: u16 = 1001;
const WS_CLOSE_TRY_AGAIN_LATER: u16 = 1013;

#[derive(Deserialize)]
struct PairRequest {
    token: String,
    #[serde(default)]
    peer_node_id: Option<NodeId>,
}

pub(crate) fn build_router(state: Arc<DaemonState>) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/pair", post(pair))
        .route("/api/catalog", get(catalog))
        .route("/api/threads/{id}/history", get(thread_history))
        .route("/api/events/ws", get(events_ws))
        .with_state(state)
}

async fn health(State(state): State<Arc<DaemonState>>) -> Response {
    no_store_json(
        StatusCode::OK,
        serde_json::json!({
            "ok": true,
            "environment_id": state.env_id.as_str(),
        }),
    )
}

async fn pair(State(state): State<Arc<DaemonState>>, body: Body) -> Response {
    let bytes = match axum::body::to_bytes(body, MAX_PAIR_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return no_store_json(
                StatusCode::PAYLOAD_TOO_LARGE,
                serde_json::json!({ "ok": false, "error": "pair request body exceeds size limit" }),
            );
        }
    };
    let req: PairRequest = match serde_json::from_slice(&bytes) {
        Ok(req) => req,
        Err(err) => {
            return no_store_json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({ "ok": false, "error": format!("invalid pair payload: {err}") }),
            );
        }
    };
    let peer = req
        .peer_node_id
        .unwrap_or_else(|| NodeId::from("loopback-peer"));
    match state.catalog.peer_links().redeem_pairing_token(&req.token, peer) {
        Ok(()) => no_store_json(
            StatusCode::OK,
            serde_json::json!({
                "ok": true,
                "environment_id": state.env_id.as_str(),
            }),
        ),
        Err(err @ (SshError::InvalidPairingToken | SshError::PairingTokenExpired)) => no_store_json(
            StatusCode::UNAUTHORIZED,
            serde_json::json!({ "ok": false, "error": err.to_string() }),
        ),
        Err(err) => no_store_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({ "ok": false, "error": err.to_string() }),
        ),
    }
}

async fn catalog(State(state): State<Arc<DaemonState>>, headers: HeaderMap) -> Response {
    let payload = state.catalog_payload();
    let if_none_match = joined_header_value(&headers, &IF_NONE_MATCH);
    let accept_encoding = joined_header_value(&headers, &ACCEPT_ENCODING);
    response_from_selection(payload.select(
        if_none_match.as_deref(),
        accept_encoding.as_deref(),
        false,
    ))
}

async fn thread_history(
    State(state): State<Arc<DaemonState>>,
    AxumPath(id): AxumPath<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let before_seq = match parse_u64_query_param(query.as_deref(), "before_seq") {
        Ok(seq) => seq.map(SeqCursor),
        Err(msg) => {
            return no_store_json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({ "ok": false, "error": msg }),
            );
        }
    };
    let env_id = match parse_query_param(query.as_deref(), "env") {
        Ok(env) => env.map(EnvironmentId::from),
        Err(msg) => {
            return no_store_json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({ "ok": false, "error": msg }),
            );
        }
    };
    let thread_id = ThreadId::from(id);
    let payload = match state.history_payload(&thread_id, env_id.as_ref(), before_seq) {
        Ok(HistoryLookup::Found(payload)) => payload,
        Ok(HistoryLookup::NotFound) => {
            return no_store_json(
                StatusCode::NOT_FOUND,
                serde_json::json!({ "ok": false, "error": format!("thread not found: {thread_id}") }),
            );
        }
        Ok(HistoryLookup::Ambiguous(environments)) => {
            return no_store_json(
                StatusCode::CONFLICT,
                serde_json::json!({
                    "ok": false,
                    "error": format!("ambiguous thread id: {thread_id}; specify ?env=<environment_id>"),
                    "environments": environments,
                }),
            );
        }
        Err(err) => {
            return no_store_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                serde_json::json!({ "ok": false, "error": err.to_string() }),
            );
        }
    };

    let if_none_match = joined_header_value(&headers, &IF_NONE_MATCH);
    let accept_encoding = joined_header_value(&headers, &ACCEPT_ENCODING);
    response_from_selection(payload.select(
        if_none_match.as_deref(),
        accept_encoding.as_deref(),
        false,
    ))
}

async fn events_ws(
    State(state): State<Arc<DaemonState>>,
    RawQuery(query): RawQuery,
    ws: WebSocketUpgrade,
) -> Response {
    let since = match parse_u64_query_param(query.as_deref(), "since") {
        Ok(seq) => seq.unwrap_or(0),
        Err(msg) => {
            return no_store_json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({ "ok": false, "error": msg }),
            );
        }
    };
    let (replay, truncated, rx) = match state.store.subscribe_deltas_checked(SeqCursor(since)) {
        Ok(sub) => sub,
        Err(err) => {
            return no_store_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                serde_json::json!({ "ok": false, "error": err.to_string() }),
            );
        }
    };
    let shutdown_rx = state.shutdown_rx.clone();
    ws.on_upgrade(move |socket| {
        handle_ws_stream(socket, since, replay, truncated, rx, shutdown_rx)
    })
}

async fn handle_ws_stream(
    mut socket: WebSocket,
    since: u64,
    replay: Vec<TimelineEvent>,
    truncated: bool,
    mut rx: broadcast::Receiver<TimelineEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    if truncated {
        let _ = socket
            .send(Message::Close(Some(CloseFrame {
                code: WS_CLOSE_TRY_AGAIN_LATER,
                reason: Utf8Bytes::from_static("replay_truncated:resync_required"),
            })))
            .await;
        return;
    }
    let mut last_sent_seq = since;
    for event in replay {
        if event.seq.0 <= last_sent_seq {
            continue;
        }
        let next_seq = event.seq.0;
        if !send_ws_event(&mut socket, &event).await {
            return;
        }
        last_sent_seq = next_seq;
    }

    loop {
        if *shutdown_rx.borrow() {
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: WS_CLOSE_GOING_AWAY,
                    reason: Utf8Bytes::from_static("daemon shutting down"),
                })))
                .await;
            return;
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = socket
                        .send(Message::Close(Some(CloseFrame {
                            code: WS_CLOSE_GOING_AWAY,
                            reason: Utf8Bytes::from_static("daemon shutting down"),
                        })))
                        .await;
                    return;
                }
            }
            recv = rx.recv() => match recv {
                Ok(event) => {
                    if event.seq.0 <= last_sent_seq {
                        continue;
                    }
                    let next_seq = event.seq.0;
                    if !send_ws_event(&mut socket, &event).await {
                        return;
                    }
                    last_sent_seq = next_seq;
                }
                Err(RecvError::Lagged(skipped)) => {
                    let reason = format!("lagged:{skipped}:resync_required");
                    let _ = socket
                        .send(Message::Close(Some(CloseFrame {
                            code: WS_CLOSE_TRY_AGAIN_LATER,
                            reason: Utf8Bytes::from(reason),
                        })))
                        .await;
                    return;
                }
                Err(RecvError::Closed) => return,
            },
            incoming = socket.recv() => match incoming {
                None | Some(Ok(Message::Close(_))) | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            }
        }
    }
}

async fn send_ws_event(socket: &mut WebSocket, event: &TimelineEvent) -> bool {
    let Ok(json) = serde_json::to_string(event) else {
        return false;
    };
    socket
        .send(Message::Text(Utf8Bytes::from(json)))
        .await
        .is_ok()
}

fn response_from_selection(selection: PayloadSelection) -> Response {
    match selection {
        PayloadSelection::NotModified { etag } => {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::NOT_MODIFIED;
            insert_cache_headers(resp.headers_mut(), etag.as_str());
            resp
        }
        PayloadSelection::Hit {
            bytes,
            encoding,
            etag,
        } => {
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = StatusCode::OK;
            let headers = resp.headers_mut();
            insert_cache_headers(headers, etag.as_str());
            match encoding {
                ContentEncoding::IdentityJson => {
                    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                }
                ContentEncoding::ZstdJson => {
                    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                    headers.insert(CONTENT_ENCODING, HeaderValue::from_static("zstd"));
                }
                ContentEncoding::GzipJson => {
                    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                    headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
                }
                ContentEncoding::Postcard => {
                    headers.insert(
                        CONTENT_TYPE,
                        HeaderValue::from_static("application/octet-stream"),
                    );
                }
            }
            resp
        }
    }
}

fn insert_cache_headers(headers: &mut HeaderMap, etag: &str) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("public, no-cache"));
    headers.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    if let Ok(value) = HeaderValue::from_str(etag) {
        headers.insert(ETAG, value);
    }
}

fn no_store_json(status: StatusCode, payload: serde_json::Value) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    (status, headers, Json(payload)).into_response()
}

fn joined_header_value(headers: &HeaderMap, name: &HeaderName) -> Option<String> {
    let mut out = String::new();
    for value in headers.get_all(name) {
        let Ok(text) = value.to_str() else {
            continue;
        };
        if !out.is_empty() {
            out.push_str(", ");
        }
        out.push_str(text);
    }
    (!out.is_empty()).then_some(out)
}

fn parse_query_param<'a>(query: Option<&'a str>, key: &str) -> Result<Option<&'a str>, &'static str> {
    let Some(query) = query else {
        return Ok(None);
    };
    let mut found = None;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            if found.is_some() {
                return Err("duplicate query parameter");
            }
            if v.is_empty() {
                return Err("empty query parameter");
            }
            found = Some(v);
        }
    }
    Ok(found)
}

fn parse_u64_query_param(query: Option<&str>, key: &str) -> Result<Option<u64>, &'static str> {
    let Some(v) = parse_query_param(query, key)? else {
        return Ok(None);
    };
    if !v.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid numeric query parameter");
    }
    v.parse::<u64>()
        .map(Some)
        .map_err(|_| "numeric query parameter overflow")
}
