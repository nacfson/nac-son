mod oracle_support;

use std::collections::{HashMap, HashSet};

use nacson_gpui::{
    DiffLayoutMode, FontMode, OpenCodePlexTheme, SidebarSections, TerminalGridAdapter,
    ThemePolarity, ThreadReferencePayload, align_hunk_lines, apply_mention_selection,
    copy_thread_reference, default_palette_items, extract_active_at_query, filter_palette,
    resolve_at_query_with_prs, split_prose_and_callouts,
};
use nacson_oracle::fingerprint_structural_diff;
use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, PTY_RING_BUFFER_BYTES, ProjectId, SeqCursor, ShelfBucket,
    ThreadId, ThreadKindTag, ThreadSummary,
};
use oracle_support::{parse_summary, replay_gpui_controller_tape};
use proptest::prelude::*;
use serde_json::{Value, json};

#[tokio::test]
async fn gpui_state_controllers_match_t3code_client_runtime_oracle_tapes_with_zero_diff_fingerprints() {
    let doc: Value = serde_json::from_str(include_str!(
        "../../../tests/oracle_corpus/gpui_event_tapes.json"
    ))
    .unwrap();
    for tape in doc["tapes"].as_array().unwrap() {
        let state_json = replay_gpui_controller_tape(tape).await;
        let diffs =
            fingerprint_structural_diff("gpui_tape", &tape["expected_state"], &state_json);
        assert!(diffs.is_empty(), "UI state drift fingerprints: {:?}", diffs);
    }
}

#[test]
fn seeded_negative_controls() {
    let canary_secret = "sk-secret-canary-do-not-leak";
    let canary_pr = "https://github.com/org/private-canary/pull/99";
    let canary_prompt = "SUPER-SECRET-PROMPT-TOKEN";

    let cases: Vec<(&str, Value, Value)> = vec![
        (
            "dropped_needs_you_total",
            json!({ "needs_you_total": 3, "needs_you": ["zotDebian:wt-1"] }),
            json!({ "needs_you_total": 1, "needs_you": ["zotDebian:wt-1"] }),
        ),
        (
            "duplicate_seq_not_deduplicated",
            json!({ "deduped_seqs": [1, 2, 3, 4] }),
            json!({ "deduped_seqs": [1, 2, 2, 3, 4] }),
        ),
        (
            "offline_switch_driver_no_rollback",
            json!({ "driver_after_rollback": "ClaudeStreamJson", "prompt": canary_prompt }),
            json!({ "driver_after_rollback": "CodexAppServer", "prompt": canary_secret }),
        ),
        (
            "working_not_promoted_on_gate",
            json!({ "after_promotion_working_count": 0, "after_promotion_needs_you_total": 2 }),
            json!({ "after_promotion_working_count": 1, "after_promotion_needs_you_total": 1 }),
        ),
        (
            "mention_chip_version_and_pr_copy_drift",
            json!({ "version": 1, "copied_reference": canary_pr }),
            json!({ "version": 2, "copied_reference": "@wt-pr (local:wt-pr)" }),
        ),
        (
            "unclamped_font_below_12px",
            json!({ "font_clamps": { "small": 12.0 } }),
            json!({ "font_clamps": { "small": 9.5 } }),
        ),
    ];

    let mut primary_hashes = HashSet::new();
    for (name, oracle, mutated) in cases {
        let diffs = fingerprint_structural_diff("gpui_tape", &oracle, &mutated);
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

    let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    assert_eq!(OpenCodePlexTheme::clamp_font_px(9.5), 12.0);
    assert_eq!(paper.chrome_font().cjk_fallback, "IBM Plex Sans KR");

    let filtered = SidebarSections::partition(
        &[
            parse_summary(&json!({
                "env": "local", "thread_id": "t1", "title": "one",
                "kind": "WorktreeAgent", "bucket": "ActiveNeedsAttention",
                "needs_gate": true, "last_seq": 10
            })),
            parse_summary(&json!({
                "env": "zotDebian", "thread_id": "t2", "title": "two",
                "kind": "WorktreeAgent", "bucket": "ActiveNeedsAttention",
                "unread": true, "last_seq": 11
            })),
        ],
        Some(&EnvironmentId::from("zotDebian")),
    );
    assert_eq!(filtered.needs_you_total, 2);
    assert_eq!(filtered.needs_you.len(), 1);
}

proptest! {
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

        let _ = split_prose_and_callouts(&text);

        let patch = format!("@@ -1,2 +1,2 @@\n-{text}\n+{text}\n {text}\n");
        let _ = align_hunk_lines(&patch, DiffLayoutMode::Unified);
        let _ = align_hunk_lines(&patch, DiffLayoutMode::SideBySide);

        let mut term = TerminalGridAdapter::new(40, 8);
        for chunk in text.as_bytes().chunks(split_at) {
            term.feed_bytes(chunk);
        }
        let lines = term.visible_lines();
        prop_assert_eq!(lines.len(), 8);
        prop_assert!(term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES);
    }
}
