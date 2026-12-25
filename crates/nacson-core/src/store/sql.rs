use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, MAX_EVENTS_PER_PAGE, Provenance, RunId, SeqCursor,
    ThreadId, ThreadKind, TimelineEvent, TimelineEventBody, TimelinePage,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{CoreError, MentionContext, ThreadRecord};
use crate::snapshot::PrebuiltPayload;

pub(super) fn init_schema(conn: &Connection) -> Result<(), CoreError> {
    // execute_batch discards the row returned by PRAGMA journal_mode = WAL.
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA busy_timeout = 5000;
         PRAGMA foreign_keys = ON;
         PRAGMA synchronous = NORMAL;

         CREATE TABLE IF NOT EXISTS threads (
             thread_id       TEXT PRIMARY KEY,
             title           TEXT NOT NULL,
             kind_json       TEXT NOT NULL,
             provenance_json TEXT,
             pinned          INTEGER NOT NULL DEFAULT 0,
             active_run_id   TEXT,
             snoozed         INTEGER NOT NULL DEFAULT 0,
             settled         INTEGER NOT NULL DEFAULT 0,
             unread_result   INTEGER NOT NULL DEFAULT 0,
             failed          INTEGER NOT NULL DEFAULT 0,
             diff_added      INTEGER,
             diff_removed    INTEGER,
             mail_count      INTEGER NOT NULL DEFAULT 0,
             last_seq        INTEGER NOT NULL DEFAULT 0
         );

         CREATE TABLE IF NOT EXISTS gates (
             thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
             gate_id   TEXT NOT NULL,
             question  TEXT NOT NULL,
             PRIMARY KEY (thread_id, gate_id)
         );

         CREATE TABLE IF NOT EXISTS events (
             seq          INTEGER PRIMARY KEY AUTOINCREMENT,
             thread_id    TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
             timestamp_ms INTEGER NOT NULL,
             body_json    TEXT NOT NULL
         );

         CREATE INDEX IF NOT EXISTS idx_events_thread_seq ON events(thread_id, seq DESC);

         CREATE TABLE IF NOT EXISTS prompt_mentions (
             seq           INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
             mentions_json TEXT NOT NULL
         );",
    )?;
    Ok(())
}

pub(super) fn load_threads(conn: &Connection) -> Result<HashMap<ThreadId, ThreadRecord>, CoreError> {
    let mut stmt = conn.prepare(
        "SELECT thread_id, title, kind_json, provenance_json, pinned, active_run_id,
                snoozed, settled, unread_result, failed, diff_added, diff_removed,
                mail_count, last_seq
         FROM threads",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, i64>(6)?,
            row.get::<_, i64>(7)?,
            row.get::<_, i64>(8)?,
            row.get::<_, i64>(9)?,
            row.get::<_, Option<u32>>(10)?,
            row.get::<_, Option<u32>>(11)?,
            row.get::<_, i64>(12)?,
            row.get::<_, i64>(13)?,
        ))
    })?;

    let mut threads = HashMap::new();
    for row in rows {
        let (
            thread_id,
            title,
            kind_json,
            provenance_json,
            pinned,
            active_run_id,
            snoozed,
            settled,
            unread_result,
            failed,
            diff_added,
            diff_removed,
            mail_count,
            last_seq,
        ) = row?;
        let tid = ThreadId::from(thread_id);
        let kind: ThreadKind = serde_json::from_str(&kind_json)?;
        let provenance: Option<Provenance> = provenance_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?;
        threads.insert(
            tid.clone(),
            ThreadRecord {
                thread_id: tid,
                title,
                kind,
                provenance,
                pinned: pinned != 0,
                active_run_id: active_run_id.map(RunId::from),
                snoozed: snoozed != 0,
                settled: settled != 0,
                unread_result: unread_result != 0,
                failed: failed != 0,
                diff_added,
                diff_removed,
                mail_count: usize::try_from(mail_count).unwrap_or(0),
                last_seq: SeqCursor(u64::try_from(last_seq).unwrap_or(0)),
                open_gates: BTreeMap::new(),
            },
        );
    }

    let mut gate_stmt = conn.prepare("SELECT thread_id, gate_id, question FROM gates")?;
    let gate_rows = gate_stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    for gate_row in gate_rows {
        let (thread_id, gate_id, question) = gate_row?;
        if let Some(rec) = threads.get_mut(&ThreadId::from(thread_id)) {
            rec.open_gates.insert(gate_id, question);
        }
    }

    Ok(threads)
}

pub(super) fn load_history_page(
    conn: &Connection,
    env_id: &EnvironmentId,
    thread_id: &ThreadId,
    before_seq: Option<SeqCursor>,
) -> Result<Arc<PrebuiltPayload>, CoreError> {
    let limit = i64::try_from(MAX_EVENTS_PER_PAGE + 1).unwrap_or(101);
    let mut raw_rows: Vec<(i64, i64, String)> = match before_seq {
        Some(cursor) => {
            let mut stmt = conn.prepare(
                "SELECT seq, timestamp_ms, body_json
                 FROM events
                 WHERE thread_id = ?1 AND seq < ?2
                 ORDER BY seq DESC
                 LIMIT ?3",
            )?;
            let mapped = stmt.query_map(
                params![thread_id.as_str(), seq_to_i64(cursor)?, limit],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            mapped.collect::<Result<Vec<_>, _>>()?
        }
        None => {
            let mut stmt = conn.prepare(
                "SELECT seq, timestamp_ms, body_json
                 FROM events
                 WHERE thread_id = ?1
                 ORDER BY seq DESC
                 LIMIT ?2",
            )?;
            let mapped = stmt.query_map(params![thread_id.as_str(), limit], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        }
    };

    let has_older = raw_rows.len() > MAX_EVENTS_PER_PAGE;
    if has_older {
        raw_rows.truncate(MAX_EVENTS_PER_PAGE);
    }
    raw_rows.reverse();

    let thread_ref = GlobalThreadRef::new(env_id.clone(), thread_id.clone());
    let mut events = Vec::with_capacity(raw_rows.len());
    for (seq, timestamp_ms, body_json) in raw_rows {
        events.push(TimelineEvent {
            seq: decode_seq(seq)?,
            thread_ref: thread_ref.clone(),
            timestamp_ms,
            body: serde_json::from_str(&body_json)?,
        });
    }
    let next_before_seq = if has_older {
        events.first().map(|event| event.seq)
    } else {
        None
    };

    let mut hasher = blake3::Hasher::new();
    hasher.update(thread_id.as_str().as_bytes());
    hasher.update(b"\0");
    if let Some(cursor) = next_before_seq {
        hasher.update(&cursor.0.to_le_bytes());
    }
    hasher.update(b"\0");
    hasher.update(&serde_json::to_vec(&events)?);
    let history_etag = Etag::from_hash_hex(hasher.finalize().to_hex().as_str());

    let etag = history_etag.clone();
    let page = TimelinePage {
        thread_ref,
        events,
        next_before_seq,
        history_etag,
    };
    Ok(PrebuiltPayload::build_with_etag(&page, etag)?)
}

pub(super) fn load_events_after(
    conn: &Connection,
    env_id: &EnvironmentId,
    since: SeqCursor,
    limit: usize,
) -> Result<(Vec<TimelineEvent>, bool), CoreError> {
    let sql_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare(
        "SELECT seq, thread_id, timestamp_ms, body_json
         FROM events
         WHERE seq > ?1
         ORDER BY seq DESC
         LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![seq_to_i64(since)?, sql_limit], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut raw_rows = rows.collect::<Result<Vec<_>, _>>()?;
    let truncated = raw_rows.len() > limit;
    if truncated {
        raw_rows.truncate(limit);
    }
    raw_rows.reverse();

    let mut events = Vec::with_capacity(raw_rows.len());
    for (seq, thread_id, timestamp_ms, body_json) in raw_rows {
        events.push(TimelineEvent {
            seq: decode_seq(seq)?,
            thread_ref: GlobalThreadRef::new(env_id.clone(), ThreadId::from(thread_id)),
            timestamp_ms,
            body: serde_json::from_str(&body_json)?,
        });
    }
    Ok((events, truncated))
}

pub(super) fn load_prompt_mentions(
    conn: &Connection,
    seq: SeqCursor,
) -> Result<Vec<MentionContext>, CoreError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT mentions_json FROM prompt_mentions WHERE seq = ?1",
            params![seq_to_i64(seq)?],
            |row| row.get(0),
        )
        .optional()?;
    match raw {
        Some(json) => Ok(serde_json::from_str(&json)?),
        None => Ok(Vec::new()),
    }
}

pub(super) fn insert_prompt_mentions(
    tx: &Transaction<'_>,
    seq: SeqCursor,
    mentions: &[MentionContext],
) -> Result<(), CoreError> {
    tx.execute(
        "INSERT INTO prompt_mentions (seq, mentions_json) VALUES (?1, ?2)",
        params![seq_to_i64(seq)?, serde_json::to_string(mentions)?],
    )?;
    Ok(())
}

pub(super) fn insert_thread(tx: &Transaction<'_>, rec: &ThreadRecord) -> Result<(), CoreError> {
    let kind_json = serde_json::to_string(&rec.kind)?;
    let prov_json = rec
        .provenance
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "INSERT INTO threads (
            thread_id, title, kind_json, provenance_json, pinned, active_run_id,
            snoozed, settled, unread_result, failed, diff_added, diff_removed,
            mail_count, last_seq
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            rec.thread_id.as_str(),
            rec.title,
            kind_json,
            prov_json,
            i64::from(rec.pinned),
            rec.active_run_id.as_ref().map(RunId::as_str),
            i64::from(rec.snoozed),
            i64::from(rec.settled),
            i64::from(rec.unread_result),
            i64::from(rec.failed),
            rec.diff_added,
            rec.diff_removed,
            i64::try_from(rec.mail_count).unwrap_or(i64::MAX),
            seq_to_i64(rec.last_seq)?,
        ],
    )?;
    Ok(())
}

pub(super) fn update_thread(tx: &Transaction<'_>, rec: &ThreadRecord) -> Result<(), CoreError> {
    let kind_json = serde_json::to_string(&rec.kind)?;
    let prov_json = rec
        .provenance
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "UPDATE threads SET
            title = ?2,
            kind_json = ?3,
            provenance_json = ?4,
            pinned = ?5,
            active_run_id = ?6,
            snoozed = ?7,
            settled = ?8,
            unread_result = ?9,
            failed = ?10,
            diff_added = ?11,
            diff_removed = ?12,
            mail_count = ?13,
            last_seq = ?14
         WHERE thread_id = ?1",
        params![
            rec.thread_id.as_str(),
            rec.title,
            kind_json,
            prov_json,
            i64::from(rec.pinned),
            rec.active_run_id.as_ref().map(RunId::as_str),
            i64::from(rec.snoozed),
            i64::from(rec.settled),
            i64::from(rec.unread_result),
            i64::from(rec.failed),
            rec.diff_added,
            rec.diff_removed,
            i64::try_from(rec.mail_count).unwrap_or(i64::MAX),
            seq_to_i64(rec.last_seq)?,
        ],
    )?;
    Ok(())
}

pub(super) fn upsert_gate(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    gate_id: &str,
    question: &str,
) -> Result<(), CoreError> {
    tx.execute(
        "INSERT INTO gates (thread_id, gate_id, question)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(thread_id, gate_id) DO UPDATE SET question = excluded.question",
        params![thread_id.as_str(), gate_id, question],
    )?;
    Ok(())
}

pub(super) fn delete_gate(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    gate_id: &str,
) -> Result<(), CoreError> {
    tx.execute(
        "DELETE FROM gates WHERE thread_id = ?1 AND gate_id = ?2",
        params![thread_id.as_str(), gate_id],
    )?;
    Ok(())
}

pub(super) fn delete_all_gates(tx: &Transaction<'_>, thread_id: &ThreadId) -> Result<(), CoreError> {
    tx.execute(
        "DELETE FROM gates WHERE thread_id = ?1",
        params![thread_id.as_str()],
    )?;
    Ok(())
}

pub(super) fn append_event(
    tx: &Transaction<'_>,
    env_id: &EnvironmentId,
    thread_id: &ThreadId,
    body: TimelineEventBody,
    pending_events: &mut Vec<TimelineEvent>,
) -> Result<SeqCursor, CoreError> {
    let timestamp_ms = now_ms();
    let body_json = serde_json::to_string(&body)?;
    tx.execute(
        "INSERT INTO events (thread_id, timestamp_ms, body_json) VALUES (?1, ?2, ?3)",
        params![thread_id.as_str(), timestamp_ms, body_json],
    )?;
    let seq = decode_seq(tx.last_insert_rowid())?;
    pending_events.push(TimelineEvent {
        seq,
        thread_ref: GlobalThreadRef::new(env_id.clone(), thread_id.clone()),
        timestamp_ms,
        body,
    });
    Ok(seq)
}

fn decode_seq(raw: i64) -> Result<SeqCursor, CoreError> {
    u64::try_from(raw)
        .map(SeqCursor)
        .map_err(|_| CoreError::InvalidState(format!("negative sqlite sequence cursor: {raw}")))
}

fn seq_to_i64(seq: SeqCursor) -> Result<i64, CoreError> {
    i64::try_from(seq.0)
        .map_err(|_| CoreError::InvalidState(format!("sequence cursor out of i64 range: {}", seq.0)))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}
