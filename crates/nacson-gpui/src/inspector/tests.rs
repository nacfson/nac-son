use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nacson_proto::{
    DiffFileEntry, EnvironmentId, GlobalThreadRef, MAX_INLINE_PATCH_BYTES, PTY_RING_BUFFER_BYTES,
    RpcCommand, RpcError, RpcResponse, SeqCursor, ThreadId,
};
use tokio::net::UnixListener;

use crate::client::{LocalDaemonClient, read_frame_bytes, write_frame_bytes};
use crate::theme::{
    DARK_CANVAS, FontMode, HAIRLINE_PX, MIN_FONT_PX, OpenCodePlexTheme, PAPER_CANVAS, RADIUS_PX,
    ThemePolarity,
};
use crate::timeline::NoticeSeverity;

use super::*;

fn sample_entry(path: &str, added: u32, removed: u32, patch: Option<&str>) -> DiffFileEntry {
    let byte_len = patch.map_or(0, |p| p.len() as u64);
    DiffFileEntry {
        path: path.to_owned(),
        added,
        removed,
        capped: false,
        binary: false,
        byte_len,
        patch: patch.map(str::to_owned),
    }
}

fn capped_entry(path: &str, added: u32, removed: u32, byte_len: u64) -> DiffFileEntry {
    DiffFileEntry {
        path: path.to_owned(),
        added,
        removed,
        capped: true,
        binary: false,
        byte_len,
        patch: None,
    }
}

fn local_thread_ref(id: &str) -> GlobalThreadRef {
    GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from(id))
}

struct FakeDiffDaemon {
    _dir: tempfile::TempDir,
    socket_path: std::path::PathBuf,
    request_count: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeDiffDaemon {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(RpcCommand, usize) -> RpcResponse + Send + Sync + 'static,
    {
        let dir = tempfile::tempdir().expect("tempdir for fake diff daemon");
        let socket_path = dir.path().join("fake-diff.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind fake diff socket");
        let request_count = Arc::new(AtomicUsize::new(0));
        let count_for_task = Arc::clone(&request_count);
        let handler = Arc::new(handler);

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                let count_for_task = Arc::clone(&count_for_task);
                tokio::spawn(async move {
                    let Ok(Some(bytes)) = read_frame_bytes(&mut stream).await else {
                        return;
                    };
                    let Ok(cmd) = postcard::from_bytes::<RpcCommand>(&bytes) else {
                        return;
                    };
                    if matches!(cmd, RpcCommand::SubscribeDeltas { since: SeqCursor(_) }) {
                        let Ok(encoded) =
                            postcard::to_allocvec(&RpcResponse::Deltas { events: Vec::new() })
                        else {
                            return;
                        };
                        let _ = write_frame_bytes(&mut stream, &encoded).await;
                        std::future::pending::<()>().await;
                        return;
                    }
                    let req_idx = count_for_task.fetch_add(1, Ordering::SeqCst);
                    let resp = handler(cmd, req_idx);
                    if let Ok(encoded) = postcard::to_allocvec(&resp) {
                        let _ = write_frame_bytes(&mut stream, &encoded).await;
                    }
                });
            }
        });

        Self {
            _dir: dir,
            socket_path,
            request_count,
            task,
        }
    }

    fn non_stream_requests(&self) -> usize {
        self.request_count.load(Ordering::SeqCst)
    }
}

impl Drop for FakeDiffDaemon {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[test]
fn side_by_side_diff_pairs_deletions_and_additions_and_pty_survives_5_mib_flood() {
    let rows = align_hunk_lines(
        "@@ -1,2 +1,2 @@\n-old\n+new\n ctx\n",
        DiffLayoutMode::SideBySide,
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].left_text.as_deref(), Some("old"));
    assert_eq!(rows[0].right_text.as_deref(), Some("new"));
    assert_eq!(rows[0].kind, DiffRowKind::Modified);
    assert_eq!(rows[0].left_line, Some(1));
    assert_eq!(rows[0].right_line, Some(1));
    assert_eq!(rows[1].left_text.as_deref(), Some("ctx"));
    assert_eq!(rows[1].right_text.as_deref(), Some("ctx"));
    assert_eq!(rows[1].kind, DiffRowKind::Context);
    assert_eq!(rows[1].left_line, Some(2));
    assert_eq!(rows[1].right_line, Some(2));

    let mut term = TerminalGridAdapter::new(100, 30);
    let flood = vec![b'x'; 5 * 1024 * 1024];
    for chunk in flood.chunks(64 * 1024) {
        term.feed_bytes(chunk);
    }
    assert!(
        term.scrollback_bytes_estimate() <= 1024 * 1024,
        "estimated scrollback {} exceeded 1 MiB cap",
        term.scrollback_bytes_estimate()
    );
    assert!(term.history_lines() > 0, "expected retained scrollback history after flood");
}

#[test]
fn unified_and_side_by_side_handle_uneven_runs_metadata_and_markdown_hr_deletions() {
    let patch = "\
diff --git a/docs/note.md b/docs/note.md
index 1111111..2222222 100644
--- a/docs/note.md
+++ b/docs/note.md
@@ -10,4 +10,2 @@ section
----
-drop_me
-extra_drop
+keep_new
 ctx_end
\\ No newline at end of file
@@ -20,1 +18,3 @@ tail
-swap_old
+swap_new_1
+swap_new_2
+swap_new_3
";

    let side = align_hunk_lines(patch, DiffLayoutMode::SideBySide);
    assert_eq!(side.len(), 7, "expected paired, leftover, context, and trailing addition rows");

    assert_eq!(side[0].kind, DiffRowKind::Modified);
    assert_eq!(side[0].left_line, Some(10));
    assert_eq!(side[0].left_text.as_deref(), Some("---"));
    assert_eq!(side[0].right_line, Some(10));
    assert_eq!(side[0].right_text.as_deref(), Some("keep_new"));

    assert_eq!(side[1].kind, DiffRowKind::Removed);
    assert_eq!(side[1].left_line, Some(11));
    assert_eq!(side[1].left_text.as_deref(), Some("drop_me"));
    assert_eq!(side[1].right_line, None);
    assert_eq!(side[1].right_text, None);

    assert_eq!(side[2].kind, DiffRowKind::Removed);
    assert_eq!(side[2].left_line, Some(12));
    assert_eq!(side[2].left_text.as_deref(), Some("extra_drop"));
    assert_eq!(side[2].right_text, None);

    assert_eq!(side[3].kind, DiffRowKind::Context);
    assert_eq!(side[3].left_line, Some(13));
    assert_eq!(side[3].right_line, Some(11));
    assert_eq!(side[3].left_text.as_deref(), Some("ctx_end"));

    assert_eq!(side[4].kind, DiffRowKind::Modified);
    assert_eq!(side[4].left_line, Some(20));
    assert_eq!(side[4].left_text.as_deref(), Some("swap_old"));
    assert_eq!(side[4].right_line, Some(18));
    assert_eq!(side[4].right_text.as_deref(), Some("swap_new_1"));

    assert_eq!(side[5].kind, DiffRowKind::Added);
    assert_eq!(side[5].left_line, None);
    assert_eq!(side[5].right_line, Some(19));
    assert_eq!(side[5].right_text.as_deref(), Some("swap_new_2"));

    assert_eq!(side[6].kind, DiffRowKind::Added);
    assert_eq!(side[6].right_line, Some(20));
    assert_eq!(side[6].right_text.as_deref(), Some("swap_new_3"));

    let unified = align_hunk_lines(patch, DiffLayoutMode::Unified);
    assert_eq!(unified.len(), 9, "unified mode emits every change and context line in order");
    assert_eq!(unified[0].kind, DiffRowKind::Removed);
    assert_eq!(unified[0].left_text.as_deref(), Some("---"));
    assert_eq!(unified[3].kind, DiffRowKind::Added);
    assert_eq!(unified[3].right_text.as_deref(), Some("keep_new"));
    assert_eq!(unified[4].kind, DiffRowKind::Context);
    assert_eq!(unified[4].left_text.as_deref(), Some("ctx_end"));
    assert_eq!(unified[8].kind, DiffRowKind::Added);
    assert_eq!(unified[8].right_text.as_deref(), Some("swap_new_3"));
}

#[test]
fn side_by_side_flushes_adjacent_delete_add_blocks_separately() {
    let patch = "@@ -1,3 +1,2 @@\n-a\n-b\n+c\n-d\n+e\n";
    let rows = align_hunk_lines(patch, DiffLayoutMode::SideBySide);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].left_text.as_deref(), Some("a"));
    assert_eq!(rows[0].right_text.as_deref(), Some("c"));
    assert_eq!(rows[1].left_text.as_deref(), Some("b"));
    assert_eq!(rows[1].right_text, None);
    assert_eq!(rows[2].left_text.as_deref(), Some("d"));
    assert_eq!(rows[2].right_text.as_deref(), Some("e"));
}

#[test]
fn order_diff_files_sorts_deterministically_by_normalized_path() {
    let unordered = vec![
        sample_entry("./src/z.rs", 1, 0, None),
        sample_entry("crates\\alpha\\lib.rs", 2, 1, None),
        sample_entry("crates/alpha/a.rs", 3, 0, None),
        sample_entry("Cargo.toml", 1, 1, None),
        sample_entry("./Cargo.lock", 10, 5, None),
    ];

    let ordered = order_diff_files(&unordered);
    let paths: Vec<&str> = ordered.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "./Cargo.lock",
            "Cargo.toml",
            "crates/alpha/a.rs",
            "crates\\alpha\\lib.rs",
            "./src/z.rs",
        ]
    );
}

#[tokio::test]
async fn snapshot_reuse_preserves_parsed_hunks_and_staged_flags_for_unchanged_entries() {
    let daemon = FakeDiffDaemon::start(|_, _| RpcResponse::DiffSnapshot { files: Vec::new() }).await;
    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let mut controller = InspectorController::new(client, local_thread_ref("th-reuse"));

    let multi_hunk = "\
@@ -1,2 +1,2 @@
-one
+two
 stay
@@ -10,1 +10,2 @@
 keep
+added
";
    let unchanged = sample_entry("src/unchanged.rs", 2, 1, Some(multi_hunk));
    let changing_v1 = sample_entry("src/changing.rs", 1, 1, Some("@@ -1,1 +1,1 @@\n-old\n+v1\n"));
    let removed = sample_entry("src/removed.rs", 1, 0, Some("@@ -1,0 +1,1 @@\n+bye\n"));

    controller.apply_diff_snapshot(vec![removed, changing_v1, unchanged.clone()]);
    assert_eq!(controller.selected_file(), Some("src/changing.rs"));

    let initial_hunks = Arc::clone(&controller.files()[2].hunks);
    assert_eq!(initial_hunks.len(), 2);
    assert!(controller.toggle_hunk_staged("src/unchanged.rs", "@@ -1,2 +1,2 @@"));
    assert!(controller.toggle_hunk_staged("src/changing.rs", "@@ -1,1 +1,1 @@"));
    assert!(controller.toggle_hunk_staged("src/removed.rs", "@@ -1,0 +1,1 @@"));
    assert_eq!(controller.staged_hunk_count(), 3);

    let changing_v2 = sample_entry("src/changing.rs", 1, 1, Some("@@ -1,1 +1,1 @@\n-old\n+v2\n"));
    controller.apply_diff_snapshot(vec![unchanged, changing_v2]);

    assert_eq!(controller.files().len(), 2);
    assert!(!controller.files()[0].reused_from_previous);
    assert!(controller.files()[1].reused_from_previous);
    assert!(
        Arc::ptr_eq(&initial_hunks, &controller.files()[1].hunks),
        "unchanged entry must reuse parsed hunk Arc"
    );
    assert!(controller.is_hunk_staged("src/unchanged.rs", "@@ -1,2 +1,2 @@"));
    assert!(!controller.is_hunk_staged("src/unchanged.rs", "@@ -10,1 +10,2 @@"));
    assert!(!controller.is_hunk_staged("src/changing.rs", "@@ -1,1 +1,1 @@"));
    assert!(!controller.is_hunk_staged("src/removed.rs", "@@ -1,0 +1,1 @@"));
    assert_eq!(controller.staged_hunk_count(), 1);
}

#[tokio::test]
async fn lazy_expand_file_patch_fetches_capped_entries_and_fails_fast_offline() {
    let oversized_len = (MAX_INLINE_PATCH_BYTES + 4096) as u64;
    let expanded_patch = format!(
        "@@ -1,1 +1,1 @@\n-before\n+{}\n",
        "x".repeat(MAX_INLINE_PATCH_BYTES + 16)
    );
    let expanded_clone = expanded_patch.clone();

    let daemon = FakeDiffDaemon::start(move |cmd, _| match cmd {
        RpcCommand::GetDiffSnapshot { .. } => RpcResponse::DiffSnapshot {
            files: vec![
                capped_entry("src/huge.rs", 1, 1, oversized_len),
                sample_entry("src/small.rs", 1, 0, Some("@@ -1,0 +1,1 @@\n+hi\n")),
            ],
        },
        RpcCommand::ExpandFilePatch { rel_path, .. } if rel_path == "src/huge.rs" => {
            RpcResponse::FilePatch {
                rel_path,
                patch: expanded_clone.clone(),
            }
        }
        other => RpcResponse::Error(RpcError::InvalidRequest(format!("unexpected {other:?}"))),
    })
    .await;

    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let mut controller = InspectorController::new(client, local_thread_ref("th-expand"));

    assert_eq!(controller.refresh_diff_snapshot().await.expect("snapshot ok"), 2);
    assert!(controller.files()[0].entry.capped);
    assert!(controller.files()[0].entry.patch.is_none());
    assert!(controller.files()[0].hunks.is_empty());

    let fetched = controller
        .expand_file_patch("src/huge.rs")
        .await
        .expect("expand capped patch");
    assert_eq!(fetched.len(), expanded_patch.len());
    assert!(!controller.files()[0].entry.capped);
    assert_eq!(
        controller.files()[0].entry.patch.as_deref(),
        Some(expanded_patch.as_str())
    );
    assert_eq!(controller.files()[0].hunks.len(), 1);
    assert_eq!(daemon.non_stream_requests(), 2);

    let offline_env = EnvironmentId::from("remote-prod");
    let offline_env_resp = offline_env.clone();
    let offline_daemon = FakeDiffDaemon::start(move |_, _| {
        RpcResponse::Error(RpcError::EnvironmentOffline {
            environment_id: offline_env_resp.clone(),
        })
    })
    .await;
    let offline_client = LocalDaemonClient::connect(offline_daemon.socket_path.clone())
        .await
        .expect("connect offline fake daemon");
    let mut offline_controller = InspectorController::new(
        offline_client,
        GlobalThreadRef::new(offline_env.clone(), ThreadId::from("th-off")),
    );
    offline_controller.apply_diff_snapshot(vec![capped_entry("src/huge.rs", 1, 1, oversized_len)]);

    let err = offline_controller
        .expand_file_patch("src/huge.rs")
        .await
        .expect_err("offline host must fail fast");
    assert_eq!(
        err,
        RpcError::EnvironmentOffline {
            environment_id: offline_env.clone()
        }
    );
    assert_eq!(
        offline_daemon.non_stream_requests(),
        1,
        "offline expansion must not queue or execute retries"
    );
    let notice = offline_controller.notice().expect("offline notice populated");
    assert_eq!(notice.severity, NoticeSeverity::Error);
    assert_eq!(notice.offline_environment, Some(offline_env));
    assert!(notice.message.to_lowercase().contains("no retry"));
    assert!(offline_controller.files()[0].entry.capped);
}

#[tokio::test]
async fn expand_file_patch_rejects_mismatched_rel_path() {
    let daemon = FakeDiffDaemon::start(|cmd, _| match cmd {
        RpcCommand::ExpandFilePatch { .. } => RpcResponse::FilePatch {
            rel_path: "src/other.rs".to_owned(),
            patch: "@@ -1,0 +1,1 @@\n+wrong\n".to_owned(),
        },
        other => RpcResponse::Error(RpcError::InvalidRequest(format!("unexpected {other:?}"))),
    })
    .await;

    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let mut controller = InspectorController::new(client, local_thread_ref("th-mismatch"));
    controller.apply_diff_snapshot(vec![capped_entry("src/huge.rs", 1, 0, 300_000)]);

    let err = controller
        .expand_file_patch("src/huge.rs")
        .await
        .expect_err("mismatched rel_path must error");
    assert!(matches!(err, RpcError::InvalidRequest(_)));
    assert!(controller.files()[0].entry.capped);
    assert!(controller.notice().is_some());
}

#[test]
fn terminal_grid_renders_ansi_sequences_and_handles_resize_within_budget() {
    let mut term = TerminalGridAdapter::new(40, 10);
    assert!(term.feed_bytes(b"\x1b[32mgreen\x1b[0m\r\nsecond\x1b[4;6Hhi"));
    assert_eq!(term.cursor_position(), (7, 3));

    let lines = term.visible_lines();
    assert_eq!(lines.len(), 10);
    assert_eq!(lines[0], "green");
    assert_eq!(lines[1], "second");
    assert_eq!(lines[3], "     hi");

    term.feed_bytes(b"\x1b[2J\x1b[H\xec\x95\x88\xeb\x85\x95");
    assert_eq!(term.visible_lines()[0], "안녕");

    term.resize(160, 40);
    assert_eq!(term.cols(), 160);
    assert_eq!(term.rows(), 40);
    let flood = vec![b'z'; 512 * 1024];
    for chunk in flood.chunks(32 * 1024) {
        term.feed_bytes(chunk);
    }
    assert!(term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES);
}

#[test]
fn terminal_coalesces_dirty_flag_and_grants_credits_only_after_frame_render() {
    let mut term = TerminalGridAdapter::new(80, 24);
    assert!(!term.is_frame_dirty());
    assert!(!term.feed_bytes(&[]), "empty chunk must not mark frame dirty");
    assert_eq!(term.pending_replenish_bytes(), 0);

    assert!(term.feed_bytes(b"first-batch\r\n"), "first chunk transitions dirty false->true");
    assert!(!term.feed_bytes(b"second-batch\r\n"), "second chunk coalesces into pending frame");
    assert!(!term.feed_bytes(b"third"), "third chunk coalesces into pending frame");
    assert!(term.is_frame_dirty());

    let expected_bytes = b"first-batch\r\n".len() + b"second-batch\r\n".len() + b"third".len();
    assert_eq!(term.pending_replenish_bytes(), expected_bytes);
    assert_eq!(term.total_replenished_bytes(), 0);

    assert_eq!(term.complete_frame_render(), expected_bytes);
    assert!(!term.is_frame_dirty());
    assert_eq!(term.pending_replenish_bytes(), 0);
    assert_eq!(term.total_replenished_bytes(), expected_bytes as u64);
    assert_eq!(term.complete_frame_render(), 0, "second render flush without input yields 0");

    assert!(term.feed_bytes(b"!"), "next frame transition reports dirty again");
    assert_eq!(term.complete_frame_render(), 1);
    assert_eq!(term.total_replenished_bytes(), (expected_bytes + 1) as u64);
}

#[tokio::test]
async fn inspector_view_tokens_tabs_and_credit_flush_respect_theme_and_frame_boundaries() {
    let daemon = FakeDiffDaemon::start(|_, _| RpcResponse::DiffSnapshot { files: Vec::new() }).await;
    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let controller = InspectorController::new(client, local_thread_ref("th-view"));
    let term = TerminalGridAdapter::new(80, 24);
    let hermes = HermesStatus::local_default();

    let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    let mut view = InspectorView::new(paper, controller, term, hermes.clone());

    let tokens = view.chrome_tokens();
    assert_eq!(tokens.canvas, gpui::rgb(PAPER_CANVAS));
    assert_eq!(tokens.hairline_width, gpui::px(HAIRLINE_PX));
    assert_eq!(tokens.corner_radius, gpui::px(RADIUS_PX));
    assert_eq!(tokens.chrome_font.family.as_ref(), "IBM Plex Mono");
    assert_eq!(
        tokens.tabular_font.features.tag_value_list(),
        [("tnum".to_owned(), 1)].as_slice()
    );
    assert!(f32::from(tokens.header_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.body_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.badge_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.code_font_px) >= MIN_FONT_PX);

    view.set_theme(OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono));
    assert_eq!(view.chrome_tokens().canvas, gpui::rgb(DARK_CANVAS));

    assert_eq!(view.active_tab(), InspectorTab::Diffs);
    view.set_active_tab(InspectorTab::Pty);
    assert_eq!(view.active_tab(), InspectorTab::Pty);
    assert_eq!(view.flush_pty_frame_credits(), None);
    assert!(view.feed_pty_bytes(b"hello"));
    assert!(!view.feed_pty_bytes(b" world"));
    assert_eq!(view.flush_pty_frame_credits(), Some(11));
    assert_eq!(view.flush_pty_frame_credits(), None);

    view.set_active_tab(InspectorTab::Hermes);
    assert_eq!(view.hermes().gateway_socket, hermes.gateway_socket);
    assert_eq!(format_byte_size(512), "512 B");
    assert_eq!(format_byte_size(256 * 1024), "256.0 KiB");
    assert_eq!(format_byte_size(2 * 1024 * 1024), "2.0 MiB");
}

#[test]
fn mid_frame_pty_chunk_credits_only_painted_bytes_and_preserves_dirty_state() {
    let mut term = TerminalGridAdapter::new(80, 24);
    let chunk_a = b"frame-one-output\r\n";
    let chunk_b = b"mid-frame-tail";

    assert!(term.feed_bytes(chunk_a));
    let painted_bytes = term.mark_frame_painted();
    assert_eq!(painted_bytes, chunk_a.len());

    assert!(!term.feed_bytes(chunk_b), "mid-frame arrival coalesces into active dirty state");
    assert_eq!(term.pending_replenish_bytes(), chunk_a.len() + chunk_b.len());

    let (drained_first, has_remaining) = term.complete_rendered_frame(painted_bytes);
    assert_eq!(drained_first, chunk_a.len());
    assert!(has_remaining, "residual mid-frame bytes must schedule another frame");
    assert!(term.is_frame_dirty(), "frame must remain dirty until chunk_b is painted");
    assert_eq!(term.pending_replenish_bytes(), chunk_b.len());
    assert_eq!(term.total_replenished_bytes(), chunk_a.len() as u64);

    let next_painted = term.mark_frame_painted();
    assert_eq!(next_painted, chunk_b.len());
    let (drained_second, has_more) = term.complete_rendered_frame(next_painted);
    assert_eq!(drained_second, chunk_b.len());
    assert!(!has_more);
    assert!(!term.is_frame_dirty());
    assert_eq!(term.pending_replenish_bytes(), 0);
    assert_eq!(
        term.total_replenished_bytes(),
        (chunk_a.len() + chunk_b.len()) as u64
    );
}

#[test]
fn align_and_parse_ignore_preamble_and_trailing_lines_outside_hunk_counts() {
    let patch = "\
-preamble_removed
+preamble_added
 preamble_context
@@ -1 +1 @@
-old_one
+new_one
-trailing_removed
+trailing_added
 trailing_context
@@ -0,0 +1,2 @@
+ins_1
+ins_2
+trailing_ins
-trailing_del
 trailing_ctx
";
    let hunks = parse_diff_hunks(patch);
    assert_eq!(hunks.len(), 2);
    assert_eq!(hunks[0].rows_for_mode(DiffLayoutMode::SideBySide).len(), 1);
    assert_eq!(hunks[0].rows_for_mode(DiffLayoutMode::Unified).len(), 2);
    assert_eq!(hunks[1].rows_for_mode(DiffLayoutMode::SideBySide).len(), 2);
    assert_eq!(hunks[1].rows_for_mode(DiffLayoutMode::Unified).len(), 2);

    let side = align_hunk_lines(patch, DiffLayoutMode::SideBySide);
    assert_eq!(side.len(), 3);
    assert_eq!(side[0].kind, DiffRowKind::Modified);
    assert_eq!(side[0].left_text.as_deref(), Some("old_one"));
    assert_eq!(side[0].right_text.as_deref(), Some("new_one"));
    assert_eq!(side[1].kind, DiffRowKind::Added);
    assert_eq!(side[1].right_text.as_deref(), Some("ins_1"));
    assert_eq!(side[2].kind, DiffRowKind::Added);
    assert_eq!(side[2].right_text.as_deref(), Some("ins_2"));

    let unified = align_hunk_lines(patch, DiffLayoutMode::Unified);
    assert_eq!(unified.len(), 4);
    assert_eq!(unified[0].left_text.as_deref(), Some("old_one"));
    assert_eq!(unified[1].right_text.as_deref(), Some("new_one"));
    assert_eq!(unified[2].right_text.as_deref(), Some("ins_1"));
    assert_eq!(unified[3].right_text.as_deref(), Some("ins_2"));

    let no_hunks = "-not_a_diff\n+also_not\n plain\n";
    assert!(parse_diff_hunks(no_hunks).is_empty());
    assert!(align_hunk_lines(no_hunks, DiffLayoutMode::SideBySide).is_empty());
}

#[test]
fn terminal_resize_growing_rows_at_fixed_cols_stays_within_budget_after_flood() {
    let mut term = TerminalGridAdapter::new(100, 30);
    let initial_history_cap = term.max_scrolling_history();
    let flood = vec![b'q'; 5 * 1024 * 1024];
    for chunk in flood.chunks(64 * 1024) {
        term.feed_bytes(chunk);
    }
    assert!(term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES);

    term.resize(100, 100);
    assert_eq!(term.cols(), 100);
    assert_eq!(term.rows(), 100);
    assert!(
        term.max_scrolling_history() < initial_history_cap,
        "vertical viewport growth must lower scrolling history budget"
    );
    assert!(
        term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES,
        "estimated memory {} exceeded 1 MiB cap after vertical resize",
        term.scrollback_bytes_estimate()
    );
}

#[tokio::test]
async fn parsed_hunks_cache_aligned_rows_and_view_paginates_large_diffs() {
    let mut large_patch = format!("@@ -1,0 +1,{} @@\n", MAX_RENDERED_DIFF_ROWS_STEP + 250);
    for idx in 0..(MAX_RENDERED_DIFF_ROWS_STEP + 250) {
        large_patch.push_str(&format!("+line-{idx}\n"));
    }

    let daemon = FakeDiffDaemon::start(|_, _| RpcResponse::DiffSnapshot { files: Vec::new() }).await;
    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let mut controller = InspectorController::new(client, local_thread_ref("th-cache"));

    let entry = sample_entry("src/big.rs", (MAX_RENDERED_DIFF_ROWS_STEP + 250) as u32, 0, Some(&large_patch));
    controller.apply_diff_snapshot(vec![entry.clone()]);
    let first_unified = Arc::clone(&controller.files()[0].hunks[0].unified_rows);
    let first_side = Arc::clone(&controller.files()[0].hunks[0].side_by_side_rows);
    assert_eq!(first_unified.len(), MAX_RENDERED_DIFF_ROWS_STEP + 250);
    assert_eq!(first_side.len(), MAX_RENDERED_DIFF_ROWS_STEP + 250);

    controller.apply_diff_snapshot(vec![entry]);
    assert!(Arc::ptr_eq(
        &first_unified,
        &controller.files()[0].hunks[0].unified_rows
    ));
    assert!(Arc::ptr_eq(
        &first_side,
        &controller.files()[0].hunks[0].side_by_side_rows
    ));

    let mut view = InspectorView::new(
        OpenCodePlexTheme::default(),
        controller,
        TerminalGridAdapter::new(80, 24),
        HermesStatus::local_default(),
    );
    assert_eq!(
        view.visible_row_limit_for("src/big.rs"),
        MAX_RENDERED_DIFF_ROWS_STEP
    );
    assert_eq!(
        view.expand_rendered_rows("src/big.rs"),
        MAX_RENDERED_DIFF_ROWS_STEP * 2
    );
    assert_eq!(
        view.visible_row_limit_for("src/big.rs"),
        MAX_RENDERED_DIFF_ROWS_STEP * 2
    );
    assert_eq!(
        view.visible_row_limit_for("src/other.rs"),
        MAX_RENDERED_DIFF_ROWS_STEP
    );
}

#[test]
fn deleted_triple_dash_space_line_inside_hunk_remains_removed_row() {
    let patch = "\
diff --git a/docs/note.md b/docs/note.md
index 1111111..2222222 100644
--- a/docs/note.md
+++ b/docs/note.md
@@ -1,2 +1,1 @@
--- note
 keep
";
    let unified = align_hunk_lines(patch, DiffLayoutMode::Unified);
    assert_eq!(unified.len(), 2);
    assert_eq!(unified[0].kind, DiffRowKind::Removed);
    assert_eq!(unified[0].left_text.as_deref(), Some("-- note"));
    assert_eq!(unified[1].kind, DiffRowKind::Context);

    let side = align_hunk_lines(patch, DiffLayoutMode::SideBySide);
    assert_eq!(side.len(), 2);
    assert_eq!(side[0].kind, DiffRowKind::Removed);
    assert_eq!(side[0].left_text.as_deref(), Some("-- note"));
}

#[tokio::test]
async fn apply_expanded_file_patch_preserves_snapshot_byte_len_across_refresh() {
    let daemon = FakeDiffDaemon::start(|_, _| RpcResponse::DiffSnapshot { files: Vec::new() }).await;
    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let mut ctrl = InspectorController::new(client, local_thread_ref("th-expand-len"));
    let expanded_patch = "@@ -1,1 +1,2 @@\n fn a() {}\n+fn b() {}\n";
    let snapshot_byte_len = 312_000u64;
    assert_ne!(snapshot_byte_len, expanded_patch.len() as u64);

    let capped = capped_entry("src/big.rs", 1, 0, snapshot_byte_len);
    ctrl.apply_diff_snapshot(vec![capped.clone()]);
    ctrl.apply_expanded_file_patch("src/big.rs", expanded_patch.to_owned())
        .expect("expand should succeed");
    assert_eq!(ctrl.files()[0].entry.byte_len, snapshot_byte_len);
    assert!(!ctrl.files()[0].entry.capped);
    assert_eq!(ctrl.files()[0].entry.patch.as_deref(), Some(expanded_patch));

    ctrl.apply_diff_snapshot(vec![capped]);
    assert!(!ctrl.files()[0].entry.capped);
    assert_eq!(ctrl.files()[0].entry.byte_len, snapshot_byte_len);
    assert_eq!(ctrl.files()[0].entry.patch.as_deref(), Some(expanded_patch));
    assert!(ctrl.files()[0].reused_from_previous);
}

#[tokio::test]
async fn stage_hunk_reverts_toggle_and_surfaces_offline_notice_on_failure() {
    let offline_env = EnvironmentId::from("remote-down");
    let offline_clone = offline_env.clone();
    let daemon = FakeDiffDaemon::start(move |cmd, _| match cmd {
        RpcCommand::StageDiffHunk { .. } => RpcResponse::Error(RpcError::EnvironmentOffline {
            environment_id: offline_clone.clone(),
        }),
        _ => RpcResponse::Error(RpcError::Internal("unexpected".into())),
    })
    .await;
    let client = LocalDaemonClient::connect(daemon.socket_path.clone())
        .await
        .expect("connect fake daemon");
    let thread_ref = GlobalThreadRef::new(offline_env.clone(), ThreadId::from("th-stage"));
    let mut ctrl = InspectorController::new(client, thread_ref);
    let patch = "@@ -1,1 +1,2 @@\n a\n+b\n";
    ctrl.apply_diff_snapshot(vec![sample_entry("src/lib.rs", 1, 0, Some(patch))]);

    let err = ctrl
        .stage_hunk("src/lib.rs", "@@ -1,1 +1,2 @@", true)
        .await
        .expect_err("offline host must reject hunk staging");
    assert_eq!(
        err,
        RpcError::EnvironmentOffline {
            environment_id: offline_env.clone()
        }
    );
    assert!(!ctrl.is_hunk_staged("src/lib.rs", "@@ -1,1 +1,2 @@"));
    let notice = ctrl.notice().expect("notice must be recorded");
    assert_eq!(notice.severity, NoticeSeverity::Error);
    assert_eq!(notice.offline_environment, Some(offline_env));
}
