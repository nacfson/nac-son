mod oracle_support;

use std::collections::{HashMap, HashSet};

use nacson_gpui::{
    DiffLayoutMode, DiffRowKind, TerminalGridAdapter, TextSegment, ThreadReferencePayload,
    align_hunk_lines, apply_mention_selection, copy_thread_reference, default_palette_items,
    extract_active_at_query, filter_palette, resolve_at_query_with_prs, split_prose_and_callouts,
};
use nacson_oracle::fingerprint_structural_diff;
use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, PTY_RING_BUFFER_BYTES, ProjectId, SeqCursor, ShelfBucket,
    ThreadId, ThreadKindTag, ThreadSummary,
};
use oracle_support::replay_gpui_controller_tape;
use proptest::prelude::*;
use serde_json::{Value, json};

fn load_tapes() -> Vec<Value> {
    let doc: Value = serde_json::from_str(include_str!(
        "../../../tests/oracle_corpus/gpui_event_tapes.json"
    ))
    .unwrap();
    doc["tapes"].as_array().unwrap().clone()
}

fn find_tape<'a>(tapes: &'a [Value], id: &str) -> &'a Value {
    tapes
        .iter()
        .find(|t| t["id"].as_str() == Some(id))
        .unwrap_or_else(|| panic!("missing tape id: {id}"))
}

#[tokio::test]
async fn gpui_state_controllers_match_t3code_client_runtime_oracle_tapes_with_zero_diff_fingerprints() {
    for tape in load_tapes() {
        let state_json = replay_gpui_controller_tape(&tape).await;
        let diffs =
            fingerprint_structural_diff("gpui_tape", &tape["expected_state"], &state_json);
        assert!(
            diffs.is_empty(),
            "UI state drift fingerprints for {}: {:?}",
            tape["id"],
            diffs
        );
    }
}

#[tokio::test]
async fn seeded_negative_controls() {
    let canary_secret = "sk-secret-canary-do-not-leak";
    let canary_pr = "https://github.com/org/private-canary/pull/99";
    let canary_prompt = "SUPER-SECRET-PROMPT-TOKEN";
    let tapes = load_tapes();

    let mut tape_1 = find_tape(&tapes, "stale_while_revalidate_catalog_paint").clone();
    tape_1["summaries"][1]["bucket"] = json!("Working");

    let mut tape_2 = find_tape(&tapes, "socket_drop_duplicate_seq_and_popout_isolation").clone();
    tape_2["duplicate_replay_seqs"]
        .as_array_mut()
        .unwrap()
        .push(json!(99));

    let mut tape_3 = find_tape(&tapes, "zotdebian_offline_fail_fast_write_rollback").clone();
    tape_3["initial_driver"] = json!({ "kind": "CodexAppServer", "binary": canary_secret });
    if let Some(actions) = tape_3["actions"].as_array_mut() {
        for action in actions {
            if action["kind"].as_str() == Some("send_prompt") {
                action["text"] = json!(canary_prompt);
            }
        }
    }

    let mut tape_4 = find_tape(&tapes, "quiet_working_to_needs_you_promotion").clone();
    tape_4["daemon_steps"]
        .as_array_mut()
        .unwrap()
        .retain(|step| step["mail"]["kind"].as_str() != Some("decision_gate"));

    let mut tape_5 = find_tape(&tapes, "at_mention_cross_server_serialization_and_pr_copy").clone();
    tape_5["pr_urls"]["local:wt-pr"] = json!(canary_pr);

    let mut tape_6 = find_tape(&tapes, "utf8_hangul_emoji_plex_diff_and_pty_boundaries").clone();
    tape_6["font_clamp_inputs"]["small"] = json!(15.5);

    let cases = [
        (
            "dropped_needs_you_total",
            find_tape(&tapes, "stale_while_revalidate_catalog_paint"),
            tape_1,
        ),
        (
            "duplicate_seq_not_deduplicated",
            find_tape(&tapes, "socket_drop_duplicate_seq_and_popout_isolation"),
            tape_2,
        ),
        (
            "offline_switch_driver_no_rollback",
            find_tape(&tapes, "zotdebian_offline_fail_fast_write_rollback"),
            tape_3,
        ),
        (
            "working_not_promoted_on_gate",
            find_tape(&tapes, "quiet_working_to_needs_you_promotion"),
            tape_4,
        ),
        (
            "mention_chip_version_and_pr_copy_drift",
            find_tape(&tapes, "at_mention_cross_server_serialization_and_pr_copy"),
            tape_5,
        ),
        (
            "unclamped_font_below_12px",
            find_tape(&tapes, "utf8_hangul_emoji_plex_diff_and_pty_boundaries"),
            tape_6,
        ),
    ];

    let mut primary_hashes = HashSet::new();
    for (name, original, mutated) in cases {
        let actual_state = replay_gpui_controller_tape(&mutated).await;
        let diffs = fingerprint_structural_diff("gpui_tape", &original["expected_state"], &actual_state);
        assert!(
            !diffs.is_empty(),
            "seeded regression {name} escaped fingerprint_structural_diff"
        );
        let serialized = serde_json::to_string(&diffs).unwrap();
        assert!(
            !serialized.contains(canary_secret)
                && !serialized.contains(canary_pr)
                && !serialized.contains(canary_prompt),
            "DiffFingerprint leaked raw payload in {name}"
        );
        for fp in &diffs {
            assert_eq!(fp.cluster_hash.len(), 64, "invalid hash len in {name}");
        }
        assert!(
            primary_hashes.insert(diffs[0].cluster_hash.clone()),
            "seeded regression {name} collided on cluster_hash"
        );
        println!(
            "CAUGHT_SEEDED_BUG name={name} diffs={} cluster={}",
            diffs.len(),
            &diffs[0].cluster_hash[..12]
        );
    }
}

fn assert_diff_row_invariants(rows: &[nacson_gpui::AlignedDiffRow]) {
    for row in rows {
        match row.kind {
            DiffRowKind::Context => {
                assert!(row.left_line.is_some() && row.right_line.is_some());
                assert_eq!(row.left_text, row.right_text);
            }
            DiffRowKind::Modified => {
                assert!(row.left_line.is_some() && row.right_line.is_some());
                assert!(row.left_text.is_some() && row.right_text.is_some());
            }
            DiffRowKind::Added => {
                assert!(row.left_line.is_none() && row.right_line.is_some());
                assert!(row.left_text.is_none() && row.right_text.is_some());
            }
            DiffRowKind::Removed => {
                assert!(row.left_line.is_some() && row.right_line.is_none());
                assert!(row.left_text.is_some() && row.right_text.is_none());
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn proptest_utf8_hangul_emoji_across_gpui_boundaries(
        text in "([a-zA-Z0-9 /_\\-@.>\\n한글제목가나다라마바사🚀🔥👨‍💻🎉]{0,160})",
        split_at in 1usize..=17usize,
    ) {
        let summary = ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-fuzz")),
            text.clone(),
            ThreadKindTag::BotSession,
            Some(ProjectId::from("nac-son")),
            ShelfBucket::ActiveNeedsAttention,
            true,
            false,
            None,
            Some((3, 1)),
            Etag::from_hash_hex(&"a".repeat(64)),
            SeqCursor(7),
        );
        let wire = summary.to_bounded_postcard().unwrap();
        prop_assert!(wire.len() <= 512);
        let decoded: ThreadSummary = postcard::from_bytes(&wire).unwrap();
        prop_assert_eq!(decoded, summary.clone());

        let query = extract_active_at_query(&text).unwrap_or("");
        let mut prs = HashMap::new();
        prs.insert(summary.thread_ref.clone(), "https://github.com/org/repo/pull/7".to_owned());
        let candidates = resolve_at_query_with_prs(query, std::slice::from_ref(&summary), &prs);
        if let Some(first) = candidates.first() {
            let applied = apply_mention_selection(&text, &first.handle);
            prop_assert!(applied.ends_with(' '));
            let payload = ThreadReferencePayload::from_candidate(first).to_json_value();
            prop_assert_eq!(payload["version"].as_u64(), Some(1));
            prop_assert_eq!(payload["source"]["environment_id"].as_str(), Some("zotDebian"));
            prop_assert_eq!(payload["records"].as_array().map(Vec::len), Some(1));
            prop_assert_eq!(copy_thread_reference(first), "https://github.com/org/repo/pull/7");
        }

        let items = default_palette_items(&[summary]);
        let indices = filter_palette(&text, &items);
        let unique: HashSet<usize> = indices.iter().copied().collect();
        prop_assert_eq!(unique.len(), indices.len());
        prop_assert!(indices.iter().all(|&i| i < items.len()));

        let segments = split_prose_and_callouts(&text);
        let expected_lines = text.lines().count();
        let actual_lines: usize = segments
            .iter()
            .map(|seg| match seg {
                TextSegment::Prose(body) | TextSegment::Callout(body) => {
                    body.split('\n').count()
                }
            })
            .sum();
        prop_assert_eq!(actual_lines, expected_lines);
        for pair in segments.windows(2) {
            prop_assert_ne!(
                matches!(pair[0], TextSegment::Callout(_)),
                matches!(pair[1], TextSegment::Callout(_))
            );
        }

        let patch = format!("@@ -1,2 +1,2 @@\n-{text}\n+{text}\n {text}\n");
        assert_diff_row_invariants(&align_hunk_lines(&patch, DiffLayoutMode::Unified));
        assert_diff_row_invariants(&align_hunk_lines(&patch, DiffLayoutMode::SideBySide));

        let mut term = TerminalGridAdapter::new(40, 8);
        for chunk in text.as_bytes().chunks(split_at) {
            term.feed_bytes(chunk);
        }
        let lines = term.visible_lines();
        prop_assert_eq!(lines.len(), 8);
        prop_assert!(term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES);
    }
}
