use std::path::PathBuf;

use nacson_gpui::{
    DiffLayoutMode, DiffRowKind, FontMode, InspectorController, LocalDaemonClient,
    OpenCodePlexTheme, TerminalGridAdapter, ThemePolarity, align_hunk_lines,
};
use nacson_proto::{
    DiffFileEntry, EnvironmentId, Etag, GlobalThreadRef, MAX_INLINE_PATCH_BYTES,
    MAX_SUMMARY_WIRE_BYTES, PTY_RING_BUFFER_BYTES, ProjectId, SeqCursor, ShelfBucket, ThreadId,
    ThreadKindTag, ThreadSummary,
};
use serde_json::{Value, json};

fn row_kind_name(kind: DiffRowKind) -> &'static str {
    match kind {
        DiffRowKind::Context => "Context",
        DiffRowKind::Modified => "Modified",
        DiffRowKind::Added => "Added",
        DiffRowKind::Removed => "Removed",
    }
}

fn parse_clamp_input(value: &Value) -> f32 {
    if let Some(num) = value.as_f64() {
        num as f32
    } else {
        match value.as_str().expect("clamp input string") {
            "NaN" => f32::NAN,
            "Infinity" => f32::INFINITY,
            "-Infinity" => f32::NEG_INFINITY,
            other => panic!("unsupported float input token: {other}"),
        }
    }
}

pub(super) fn replay_utf8_plex_diff_pty(tape: &Value) -> Value {
    let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    let charcoal_mono = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);

    let hangul_unit = tape["hangul_unit"].as_str().expect("hangul_unit");
    let emoji_unit = tape["emoji_unit"].as_str().expect("emoji_unit");
    let repeat_count = tape["repeat_count"].as_u64().expect("repeat_count") as usize;
    let hangul_summary = ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-kr")),
        hangul_unit.repeat(repeat_count),
        ThreadKindTag::BotSession,
        Some(ProjectId::from("nac-son")),
        ShelfBucket::Pinned,
        false,
        false,
        None,
        None,
        Etag::from_hash_hex(&"1".repeat(64)),
        SeqCursor(1),
    );
    let emoji_summary = ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-emoji")),
        emoji_unit.repeat(repeat_count),
        ThreadKindTag::BotGroupRoom,
        None,
        ShelfBucket::Working,
        false,
        false,
        None,
        Some((4, 2)),
        Etag::from_hash_hex(&"2".repeat(64)),
        SeqCursor(2),
    );
    let hangul_bytes = hangul_summary.to_bounded_postcard().unwrap();
    let emoji_bytes = emoji_summary.to_bounded_postcard().unwrap();
    let hangul_rt: ThreadSummary = postcard::from_bytes(&hangul_bytes).unwrap();
    let emoji_rt: ThreadSummary = postcard::from_bytes(&emoji_bytes).unwrap();

    let mut font_clamps = serde_json::Map::new();
    for (key, val) in tape["font_clamp_inputs"]
        .as_object()
        .expect("font_clamp_inputs")
    {
        font_clamps.insert(
            key.clone(),
            json!(OpenCodePlexTheme::clamp_font_px(parse_clamp_input(val))),
        );
    }

    let patch = tape["diff_patch"].as_str().expect("diff_patch");
    let unified = align_hunk_lines(patch, DiffLayoutMode::Unified);
    let split = align_hunk_lines(patch, DiffLayoutMode::SideBySide);

    let expanded_patch = format!(
        "@@ -1,1 +1,1 @@\n-{}\n+{}\n",
        "a".repeat((MAX_INLINE_PATCH_BYTES - 20) / 2),
        "b".repeat((MAX_INLINE_PATCH_BYTES - 20) / 2),
    );
    assert_eq!(expanded_patch.len(), MAX_INLINE_PATCH_BYTES);
    let dummy_client = LocalDaemonClient::disconnected(PathBuf::from("/nonexistent/nacsond.sock"));
    let mut insp = InspectorController::new(
        dummy_client,
        GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-diff")),
    );
    let capped_entry = DiffFileEntry {
        path: "large.txt".to_owned(),
        added: 1,
        removed: 1,
        capped: true,
        binary: false,
        byte_len: MAX_INLINE_PATCH_BYTES as u64,
        patch: None,
    };
    insp.apply_diff_snapshot(vec![capped_entry.clone()]);
    insp.apply_expanded_file_patch("large.txt", expanded_patch)
        .unwrap();
    let expanded_state = insp.selected_file_state().unwrap();
    let expanded_ok = !expanded_state.entry.capped
        && expanded_state.entry.byte_len == MAX_INLINE_PATCH_BYTES as u64;
    insp.apply_diff_snapshot(vec![capped_entry]);
    let preserved_after_capped_refresh = insp
        .selected_file_state()
        .is_some_and(|f| !f.entry.capped && f.reused_from_previous);

    let mut cell_width_results = Vec::new();
    for probe in tape["cell_width_probes"]
        .as_array()
        .expect("cell_width_probes")
    {
        let text = probe.as_str().expect("probe string");
        let mut probe_term = TerminalGridAdapter::new(40, 2);
        probe_term.feed_bytes(text.as_bytes());
        let (cursor_col, _) = probe_term.cursor_position();
        cell_width_results.push(json!({
            "text": text,
            "cursor_col": cursor_col,
            "visible": probe_term.visible_lines()[0],
        }));
    }

    let mut term = TerminalGridAdapter::new(40, 6);
    let pty_line = tape["pty_line"].as_str().expect("pty_line");
    let partial_credits = tape["pty_partial_credit_bytes"]
        .as_u64()
        .expect("pty_partial_credit_bytes") as usize;
    let flood_bytes = tape["pty_flood_bytes"]
        .as_u64()
        .expect("pty_flood_bytes") as usize;
    term.feed_bytes(pty_line.as_bytes());
    let first_visible = term.visible_lines()[0].clone();
    let (drained_partial, still_dirty) = term.complete_rendered_frame(partial_credits);
    let remaining_after_partial = term.pending_replenish_bytes();
    let (drained_rest, dirty_after_full) = term.complete_rendered_frame(remaining_after_partial);

    let chunk_size = 64 * 1024;
    let flood_chunk = vec![b'X'; chunk_size];
    for _ in 0..(flood_bytes / chunk_size) {
        term.feed_bytes(&flood_chunk);
    }
    let flood_within_budget = term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES;

    json!({
        "paper_theme": {
            "canvas_hex": format!("{:#08x}", paper.canvas_rgb),
            "primary_hex": format!("{:#08x}", paper.primary_rgb),
            "radius_px": paper.radius_px,
            "chrome_chain": paper.chrome_font().fallback_chain(),
            "prose_chain": paper.prose_font().fallback_chain(),
            "callout_chain": paper.callout_font().fallback_chain(),
            "fallback_cjk_only": paper.chrome_font().resolve_available(&["IBM Plex Sans KR"]),
            "fallback_none": paper.chrome_font().resolve_available(&["Other"]),
        },
        "charcoal_pure_mono": {
            "canvas_hex": format!("{:#08x}", charcoal_mono.canvas_rgb),
            "prose_primary": charcoal_mono.prose_font().primary,
            "callout_primary": charcoal_mono.callout_font().primary,
        },
        "font_clamps": font_clamps,
        "summary_bounds": {
            "hangul_within_512": hangul_bytes.len() <= MAX_SUMMARY_WIRE_BYTES,
            "hangul_roundtrip_ok": hangul_rt == hangul_summary,
            "emoji_within_512": emoji_bytes.len() <= MAX_SUMMARY_WIRE_BYTES,
            "emoji_roundtrip_ok": emoji_rt == emoji_summary,
            "emoji_preserves_zwj_prefix": emoji_summary.title.starts_with(emoji_unit),
        },
        "diff": {
            "unified_kinds": unified.iter().map(|r| row_kind_name(r.kind)).collect::<Vec<_>>(),
            "split_kinds": split.iter().map(|r| row_kind_name(r.kind)).collect::<Vec<_>>(),
            "horizontal_rule_preserved": unified.iter().any(|r| r.left_text.as_deref() == Some("----")),
            "expanded_256k_ok": expanded_ok,
            "preserved_after_capped_refresh": preserved_after_capped_refresh,
        },
        "cell_width_probes": cell_width_results,
        "pty": {
            "first_visible": first_visible,
            "drained_partial": drained_partial,
            "still_dirty_after_partial": still_dirty,
            "remaining_after_partial": remaining_after_partial,
            "drained_rest": drained_rest,
            "dirty_after_full": dirty_after_full,
            "flood_within_1mib": flood_within_budget,
        },
    })
}
