pub mod ids;
pub mod thread;
pub mod wire;

pub use ids::{
    DispatchId, EnvironmentId, Etag, GlobalThreadRef, NodeId, ProjectId, RunId, SeqCursor,
    ThreadId,
};
pub use thread::{
    DriverKind, MAX_SUMMARY_WIRE_BYTES, Provenance, ShelfBucket, ThreadKind, ThreadKindTag,
    ThreadSummary, TriggerSource, WorkerMail,
};
pub use wire::{
    DEFAULT_HANDOFF_AT_TOKENS, DiffFileEntry, MAX_EVENTS_PER_PAGE, MAX_INLINE_PATCH_BYTES,
    PTY_RING_BUFFER_BYTES, ProtoError, RpcCommand, RpcError, RpcResponse, TimelineEvent,
    TimelineEventBody, TimelinePage,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_summary_postcard_fits_512_byte_budget_and_truncates_long_titles() {
        let summary = ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-01")),
            "a".repeat(900),
            ThreadKindTag::WorktreeAgent,
            Some(ProjectId::from("nac-son")),
            ShelfBucket::ActiveNeedsAttention,
            true,
            true,
            Some(GlobalThreadRef::new(
                EnvironmentId::from("zotDebian"),
                ThreadId::from("bot-poteto"),
            )),
            Some((128, 34)),
            Etag::from_hash_hex(&"f".repeat(64)),
            SeqCursor(42),
        );
        let bytes = summary.to_bounded_postcard().unwrap();
        assert!(bytes.len() <= MAX_SUMMARY_WIRE_BYTES);
        let roundtrip: ThreadSummary = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(roundtrip, summary);
    }

    #[test]
    fn thread_summary_truncates_multibyte_utf8_cleanly_within_budget() {
        let emoji_summary = ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-emoji")),
            "🚀".repeat(250),
            ThreadKindTag::BotSession,
            Some(ProjectId::from("nac-son")),
            ShelfBucket::Pinned,
            false,
            false,
            None,
            None,
            Etag::from_hash_hex(&"a".repeat(64)),
            SeqCursor(7),
        );
        let emoji_bytes = emoji_summary.to_bounded_postcard().unwrap();
        assert!(emoji_bytes.len() <= MAX_SUMMARY_WIRE_BYTES);
        assert!(emoji_summary.title.chars().all(|c| c == '🚀'));
        let emoji_rt: ThreadSummary = postcard::from_bytes(&emoji_bytes).unwrap();
        assert_eq!(emoji_rt, emoji_summary);

        let kr_summary = ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-kr")),
            "한글제목".repeat(120),
            ThreadKindTag::BotGroupRoom,
            None,
            ShelfBucket::Working,
            true,
            false,
            Some(GlobalThreadRef::new(
                EnvironmentId::from("zotDebian"),
                ThreadId::from("bot-pr"),
            )),
            Some((12, 3)),
            Etag::from_hash_hex(&format!("\"blake3:{}\"", "b".repeat(64))),
            SeqCursor(99),
        );
        let kr_bytes = kr_summary.to_bounded_postcard().unwrap();
        assert!(kr_bytes.len() <= MAX_SUMMARY_WIRE_BYTES);
        let kr_rt: ThreadSummary = postcard::from_bytes(&kr_bytes).unwrap();
        assert_eq!(kr_rt, kr_summary);
    }

    #[test]
    fn thread_summary_rejects_oversized_base_fields_and_post_build_mutation() {
        let mut oversized = ThreadSummary::new_bounded(
            GlobalThreadRef::new(
                EnvironmentId::from("e".repeat(300)),
                ThreadId::from("t".repeat(300)),
            ),
            "title".into(),
            ThreadKindTag::WorktreeAgent,
            None,
            ShelfBucket::Settled,
            false,
            false,
            None,
            None,
            Etag::from_hash_hex(&"0".repeat(64)),
            SeqCursor(1),
        );
        assert!(oversized.title.is_empty());
        assert!(matches!(
            oversized.to_bounded_postcard(),
            Err(ProtoError::SummaryExceedsWireLimit { .. })
        ));

        oversized.thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-ok"));
        oversized.title = "z".repeat(600);
        assert!(matches!(
            oversized.to_bounded_postcard(),
            Err(ProtoError::SummaryExceedsWireLimit { .. })
        ));
    }

    #[test]
    fn etag_normalizes_prefix_and_quotes_and_ids_convert_ergonomically() {
        let raw = Etag::from_hash_hex("deadbeef");
        assert_eq!(raw.as_str(), "\"blake3:deadbeef\"");
        let prefixed = Etag::from_hash_hex("blake3:deadbeef");
        assert_eq!(prefixed.as_str(), "\"blake3:deadbeef\"");
        let quoted = Etag::from_hash_hex("\"blake3:deadbeef\"");
        assert_eq!(quoted.as_str(), "\"blake3:deadbeef\"");

        assert_eq!(EnvironmentId::local().as_ref(), "local");
        assert_eq!(NodeId::from("node-1").to_string(), "node-1");
        assert_eq!(ProjectId::from(String::from("nac-son")).as_ref(), "nac-son");
        assert_eq!(RunId::from("run-1").as_ref(), "run-1");
        assert_eq!(DispatchId::from("dp-1").as_ref(), "dp-1");
        assert_eq!(
            RpcError::EnvironmentOffline {
                environment_id: EnvironmentId::from("zotDebian")
            },
            RpcError::EnvironmentOffline {
                environment_id: EnvironmentId::from("zotDebian")
            }
        );
    }

    #[test]
    fn rpc_and_timeline_types_roundtrip_via_postcard_and_json() {
        let ref_local = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-1"));
        let cmd = RpcCommand::CreateThread {
            thread_id: ThreadId::from("th-1"),
            title: "feat/init".into(),
            kind: ThreadKind::BotSession {
                profile: "poteto".into(),
                driver: DriverKind::ClaudeStreamJson {
                    binary: "claude".into(),
                },
                tokens_used: 0,
                handoff_at_tokens: DEFAULT_HANDOFF_AT_TOKENS,
            },
            provenance: Some(Provenance {
                parent_thread: ref_local.clone(),
                trigger_source: TriggerSource::EditorSessionBridge,
                root_dispatch_id: DispatchId::from("dp-9"),
            }),
            pinned: true,
        };
        assert!(cmd.is_mutating());
        assert!(!RpcCommand::GetCatalog.is_mutating());
        let encoded = postcard::to_allocvec(&cmd).unwrap();
        let decoded: RpcCommand = postcard::from_bytes(&encoded).unwrap();
        assert_eq!(decoded, cmd);

        let page = TimelinePage {
            thread_ref: ref_local.clone(),
            events: vec![TimelineEvent {
                seq: SeqCursor(1),
                thread_ref: ref_local,
                timestamp_ms: 1_700_000_000_000,
                body: TimelineEventBody::WorkerMailReceived {
                    mail: WorkerMail::WorkerDone {
                        child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-1")),
                        diff_added: 10,
                        diff_removed: 2,
                        summary: "ok".into(),
                    },
                },
            }],
            next_before_seq: None,
            history_etag: Etag::from_hash_hex("abcd"),
        };
        let json = serde_json::to_string(&page).unwrap();
        let page_rt: TimelinePage = serde_json::from_str(&json).unwrap();
        assert_eq!(page_rt, page);

        let diff = DiffFileEntry {
            path: "src/lib.rs".into(),
            added: 5,
            removed: 1,
            capped: false,
            binary: false,
            byte_len: 120,
            patch: Some("+fn ok() {}".into()),
        };
        let resp = RpcResponse::DiffSnapshot { files: vec![diff] };
        let resp_bytes = postcard::to_allocvec(&resp).unwrap();
        assert_eq!(postcard::from_bytes::<RpcResponse>(&resp_bytes).unwrap(), resp);
    }

    #[test]
    fn conditional_and_driver_switch_variants_roundtrip_and_classify_mutability() {
        let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-cond"));
        let etag = Etag::from_hash_hex(&"c".repeat(64));

        let get_cat = RpcCommand::GetCatalogConditional {
            if_none_match: Some(etag.clone()),
        };
        assert!(!get_cat.is_mutating());

        let get_hist = RpcCommand::GetHistoryPageConditional {
            thread_ref: thread_ref.clone(),
            before_seq: Some(SeqCursor(10)),
            if_none_match: Some(etag.clone()),
        };
        assert!(!get_hist.is_mutating());

        let switch = RpcCommand::SwitchThreadDriver {
            thread_ref,
            driver: DriverKind::CodexAppServer {
                binary: "codex".into(),
            },
        };
        assert!(switch.is_mutating());

        for cmd in [get_cat, get_hist, switch] {
            let encoded = postcard::to_allocvec(&cmd).unwrap();
            assert_eq!(postcard::from_bytes::<RpcCommand>(&encoded).unwrap(), cmd);
        }

        let nm = RpcResponse::NotModified { etag };
        let nm_bytes = postcard::to_allocvec(&nm).unwrap();
        assert_eq!(postcard::from_bytes::<RpcResponse>(&nm_bytes).unwrap(), nm);

        let body = TimelineEventBody::DriverSwitched {
            driver: DriverKind::Acp {
                binary: "opencode".into(),
                args: vec!["acp".into()],
            },
        };
        let body_bytes = postcard::to_allocvec(&body).unwrap();
        assert_eq!(
            postcard::from_bytes::<TimelineEventBody>(&body_bytes).unwrap(),
            body
        );

        let trunc = RpcResponse::Error(RpcError::DeltaReplayTruncated {
            latest_seq: SeqCursor(1_050),
        });
        let trunc_bytes = postcard::to_allocvec(&trunc).unwrap();
        assert_eq!(
            postcard::from_bytes::<RpcResponse>(&trunc_bytes).unwrap(),
            trunc
        );
    }
}
