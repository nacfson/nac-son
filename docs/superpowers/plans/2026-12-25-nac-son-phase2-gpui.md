# nac-son Phase 2 (`nacson-gpui` Desktop Client · `OpenCode Mono` + `IBM Plex`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the native `nacson` (`crates/nacson-gpui`) desktop application on standalone Apache-2.0 `gpui`, `longbridge/gpui-component`, and `alacritty_terminal`, rendering the `OpenCode Mono` + `IBM Plex` design system exclusively over local `~/.local/state/nacson/nacsond.sock`.

**Architecture:** `nacson-gpui` is a thin GPU-accelerated view layer with zero direct SSH, Git, or LLM sockets. It loads one pre-built `postcard` catalog snapshot from local `nacsond.sock` to paint the multi-server sidebar in a single frame, fetches per-thread `TimelinePage` snapshots with `Etag` caching, subscribes to live `SeqCursor` deltas and credit-paced PTY bytes, and renders seamless `1px`-hairline three-pane and pop-out `gpui::Window` views.

**Tech Stack:** Rust 2024 edition (`PATH="$HOME/.cargo/bin:$PATH"`), standalone `gpui` (Apache-2.0), `gpui-component`, `alacritty_terminal`, `tokio` (Unix socket IPC), `postcard`, `nacson-proto`.

**Spec:** `docs/superpowers/specs/2026-12-25-nac-son-ade-design.md`

## Global Constraints

- Permissive MIT and Apache-2.0 crates only (`gpui`, `gpui-component`, `alacritty_terminal`); zero GPL-3.0 `zed` crates, zero Electron, zero Chromium, zero TypeScript.

- `nacson-gpui` connects exclusively to `~/.local/state/nacson/nacsond.sock`; never dials SSH or remote TCP ports directly.

- Design system pins `OpenCode Mono` (`opencode.ai/DESIGN.md`): light paper polarity (`#fdfcfc` canvas, `#f8f7f7` sidebar, `#f1eeee` cards, `#e7e3e3` active row, `rgba(15,0,0,0.14)` and `#646262` `1px` hairlines, `#201d1d` ink/primary) and dark terminal polarity (`#161414` canvas, `#201d1d` sidebar, `#282424` cards, `#302c2c` active row, `rgba(253,252,252,0.12)` hairlines, `#fdfcfc` ink), `4px` radius, zero drop shadows, zero gradients.

- Typography pins host-installed `IBM Plex` Series: `IBM Plex Mono` (`IBM Plex Sans KR` fallback) for chrome, sidebar, buttons, badges, tabular counters, diffs, and `alacritty_terminal` PTY cells at a `12px` minimum floor; `IBM Plex Sans` (`IBM Plex Sans KR` fallback) for Markdown narrative prose; `IBM Plex Serif` for blockquote callouts; runtime toggle for 100% `IBM Plex Mono`.

- Offline SSH environments display cached summaries and cached transcript pages read-only, surfacing `RpcError::EnvironmentOffline` immediately on write clicks without local outbox queuing.

## Review Focus

- Daemon restart or Unix socket drop while `nacson-gpui` is open must trigger bounded reconnect and `SeqCursor` catch-up without duplicating timeline items or killing open pop-out windows (pinned in Task 2).

- Write clicks (`Send`, `Approve`, `Commit`, `DriverKind` switch) on a thread whose SSH tunnel is offline must immediately render the fail-fast offline notice strip and revert optimistic UI changes (pinned in Task 4).

- Missing optional font weights on minimal Linux hosts must fall back cleanly through `IBM Plex Mono` -> `IBM Plex Sans KR` -> system monospace without panicking and must clamp font sizes to `>= 12.0` px (pinned in Task 1).

- Closing a secondary pop-out `gpui::Window` must drop only that window's view listener without closing the shared `LocalDaemonClient` stream or active PTY session (pinned in Task 6).

- High-rate `5 MiB` PTY compiler output must coalesce UI redraws at frame boundaries and stay bounded to the `1 MiB` terminal scrollback grid without stalling input (pinned in Task 5).

## File Structure

- `DESIGN.md`: Repository-root `OpenCode Mono` + `IBM Plex` Series design token specification driving `crates/nacson-gpui/src/theme.rs`.

- `crates/nacson-gpui/src/{lib.rs,theme.rs}`: Compiled `OpenCodePlexTheme` (`Polarity::Paper` / `Polarity::Charcoal`, `FontMode::PlexSeries` / `FontMode::PurePlexMono`), `1px` hairline helpers, `4px` radii, and `>= 12px` font clamp.

- `crates/nacson-gpui/src/client.rs`: `LocalDaemonClient` over `nacsond.sock` (`postcard` RPC, client-side `Etag` page cache, reconnecting `SeqCursor` delta multiplexer, per-window subscription handles).

- `crates/nacson-gpui/src/sidebar.rs`: Multi-server environment filter pills, `Pinned` bots/rooms, **Needs You** inbox counter, collapsed **Working** shelf, and project-grouped worktree list.

- `crates/nacson-gpui/src/timeline.rs`: Unified `Thread` header, mid-thread `DriverKind` selector, Commit/Push/PR bar, `handoff_at_tokens` indicator, typed event/gate/mail cards, fail-fast offline notice strip, and `@thread`/`@bot` composer autocomplete.

- `crates/nacson-gpui/src/inspector.rs`: Unified and side-by-side `gitoxide` diff view (`256 KiB` cap expansion, hunk stage toggle) plus `alacritty_terminal` PTY dock with credit-paced byte feed.

- `crates/nacson-gpui/src/{workspace.rs,main.rs}`: Seamless three-pane default split, two-pane focused toggle, `Ctrl+K` command palette, and pop-out `gpui::Window` manager (`nacson` binary).

## Upstream `t3code` Client-Runtime -> `nacson-gpui` Migration Parity Matrix

| Upstream `pingdotgg/t3code` module | Target `nacson-gpui` module | UI & behavioral verification gate |
|---|---|---|
| `packages/client-runtime/src/environmentsMap.ts` & `connection/` | `crates/nacson-gpui/src/{client.rs,sidebar.rs}` | `staleWhileRevalidate` multi-server sidebar renders local `nacsond.sock` catalog snapshot in frame 1 before remote SSH round-trips; disconnected SSH hosts transition cleanly to `Read-Only Cache` and reject writes via `RpcError::EnvironmentOffline`. |
| Beta thread shelves & `packages/client-runtime/src/sideThread.ts` | `crates/nacson-gpui/src/{sidebar.rs,workspace.rs}` | Deterministic `Pinned`, **Needs You** (`ActiveNeedsAttention`), quiet collapsed-by-default **Working** shelf (auto-promoting only on completion, failure, or gate), `Settled`, and independent pop-out `gpui::Window` instances sharing `Arc<LocalDaemonClient>`. |
| `packages/client-runtime/src/threadReference.ts` & `composerThreadItems.ts` | `crates/nacson-gpui/src/timeline.rs` | `@` composer resolves `@thread` and `@bot` across all environments, emits `{ version: 1, source: { environment_id }, records }` context chips, and prefers linked PR URLs when copying a thread with an active PR. |
| `packages/client-runtime/src/diffFileOrder.ts` & `reviewDiffReuse.ts` | `crates/nacson-gpui/src/inspector.rs` | Deterministic changed-file ordering, side-by-side and unified hunk alignment, per-hunk stage/unstage, and lazy on-click `ExpandFilePatch` fetch for files exceeding `256 KiB`. |

---

### Task 1: Author `DESIGN.md` & `OpenCodePlexTheme` (`OpenCode Mono` + `IBM Plex` Series)

**Files:**

- Create: `DESIGN.md`

- Modify: `Cargo.toml`

- Create: `crates/nacson-gpui/Cargo.toml`

- Create: `crates/nacson-gpui/src/lib.rs`

- Create: `crates/nacson-gpui/src/theme.rs`

**Interfaces:**

- Consumes: Section 5 of `docs/superpowers/specs/2026-12-25-nac-son-ade-design.md`.

- Produces:
  - `ThemePolarity`: `Paper`, `Charcoal`
  - `FontMode`: `PlexSeries`, `PurePlexMono`
  - `OpenCodePlexTheme` (`pub fn new(polarity: ThemePolarity, font_mode: FontMode) -> Self`, `pub fn chrome_font(&self) -> FontStack`, `pub fn prose_font(&self) -> FontStack`, `pub fn callout_font(&self) -> FontStack`, `pub fn clamp_font_px(px: f32) -> f32`)
  - Exact hex constants: `PAPER_CANVAS = 0xfdfcfc`, `PAPER_SURFACE_1 = 0xf8f7f7`, `PAPER_SURFACE_2 = 0xf1eeee`, `PAPER_SURFACE_3 = 0xe7e3e3`, `CHARCOAL_INK = 0x201d1d`, `DARK_CANVAS = 0x161414`, `DARK_SURFACE_1 = 0x201d1d`, `DARK_SURFACE_2 = 0x282424`, `DARK_SURFACE_3 = 0x302c2c`, `RADIUS_PX = 4.0`, `MIN_FONT_PX = 12.0`.

- [ ] **Step 1: Write failing theme token, font-stack fallback, and `12px` floor tests in `crates/nacson-gpui/src/theme.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opencode_plex_theme_enforces_token_hexes_font_modes_and_12px_floor() {
        let series = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
        assert_eq!(series.canvas_rgb, 0xfdfcfc);
        assert_eq!(series.primary_rgb, 0x201d1d);
        assert_eq!(series.radius_px, 4.0);
        assert_eq!(series.chrome_font().primary, "IBM Plex Mono");
        assert_eq!(series.chrome_font().cjk_fallback, "IBM Plex Sans KR");
        assert_eq!(series.prose_font().primary, "IBM Plex Sans");
        assert_eq!(series.callout_font().primary, "IBM Plex Serif");

        let mono_only = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
        assert_eq!(mono_only.canvas_rgb, 0x161414);
        assert_eq!(mono_only.prose_font().primary, "IBM Plex Mono");
        assert_eq!(OpenCodePlexTheme::clamp_font_px(9.5), 12.0);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui theme`

Expected: FAIL.

- [ ] **Step 3: Write `DESIGN.md` and implement `crates/nacson-gpui/src/theme.rs`**

Record the complete `OpenCode Mono` + `IBM Plex` token table in `DESIGN.md` and implement `OpenCodePlexTheme` with `IBM Plex Mono` -> `IBM Plex Sans KR` -> `"monospace"` fallback chains and zero drop-shadow helpers.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui theme`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add DESIGN.md Cargo.toml Cargo.lock crates/nacson-gpui
git commit -m "feat(gpui): add DESIGN.md and OpenCodePlexTheme with IBM Plex font hierarchy"
```

---

### Task 2: `LocalDaemonClient` over `nacsond.sock` with `Etag` Cache & Reconnecting `SeqCursor` Multiplexer

**Files:**

- Create: `crates/nacson-gpui/src/client.rs`

- Modify: `crates/nacson-gpui/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_proto::{Etag, GlobalThreadRef, RpcCommand, RpcError, RpcResponse, SeqCursor, ThreadSummary, TimelineEvent, TimelinePage}`.

- Produces:
  - `LocalDaemonClient::connect(socket_path: PathBuf) -> Result<Arc<Self>, ClientError>`
  - `LocalDaemonClient::fetch_catalog(&self) -> Result<Arc<Vec<ThreadSummary>>, ClientError>`
  - `LocalDaemonClient::fetch_thread_page(&self, thread: &GlobalThreadRef) -> Result<Arc<TimelinePage>, ClientError>`
  - `LocalDaemonClient::send_command(&self, env: &EnvironmentId, cmd: RpcCommand) -> Result<RpcResponse, RpcError>`
  - `LocalDaemonClient::subscribe_window(&self) -> WindowSubscription` (dropping `WindowSubscription` removes only that window's receiver)

- [ ] **Step 1: Write failing reconnect, `SeqCursor` dedup, and `Etag` cache-hit tests in `crates/nacson-gpui/src/client.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn client_serves_cached_page_on_etag_not_modified_and_resumes_after_socket_restart() {
        verify_unix_socket_etag_hit_and_reconnect_without_duplicate_seq().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui client`

Expected: FAIL.

- [ ] **Step 3: Implement `LocalDaemonClient` in `crates/nacson-gpui/src/client.rs`**

Send `if_none_match` on `fetch_catalog` and `fetch_thread_page` to reuse in-RAM `Arc<TimelinePage>` on `NotModified`, track highest applied `SeqCursor` across socket reconnects so replayed deltas with `seq <= last_seen_seq` are dropped, and multiplex live events across multiple `WindowSubscription` receivers.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui client`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gpui
git commit -m "feat(gpui): add LocalDaemonClient with postcard ETag caching and SeqCursor reconnect"
```

---

### Task 3: Multi-Server Left Sidebar, **Needs You** Inbox & Collapsed **Working** Shelf

**Files:**

- Create: `crates/nacson-gpui/src/sidebar.rs`

- Modify: `crates/nacson-gpui/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_proto::{EnvironmentId, GlobalThreadRef, ShelfBucket, ThreadSummary}`, `OpenCodePlexTheme`.

- Produces:
  - `SidebarState { pub host_filter: Option<EnvironmentId>, pub working_expanded: bool, pub selected: Option<GlobalThreadRef> }`
  - `SidebarSections::partition(summaries: &[ThreadSummary], filter: Option<&EnvironmentId>) -> Self` (`pinned`, `needs_you`, `needs_you_total: usize`, `working`, `settled_by_project`)
  - `SidebarView` (`gpui::Render`)

- [ ] **Step 1: Write failing sidebar partitioning and quiet-Working promotion tests in `crates/nacson-gpui/src/sidebar.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidebar_collapses_working_by_default_and_counts_global_needs_you_across_hosts() {
        let state = SidebarState::default();
        assert!(!state.working_expanded);
        let sections = SidebarSections::partition(&sample_multi_host_summaries(), Some(&EnvironmentId::local()));
        assert_eq!(sections.needs_you_total, 2);
        assert_eq!(sections.needs_you.len(), 1);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui sidebar`

Expected: FAIL.

- [ ] **Step 3: Implement `SidebarSections` and GPUI `SidebarView` in `crates/nacson-gpui/src/sidebar.rs`**

Render `1px` hairline-divided sections with `3px` active left charcoal accent bar, `tabular-nums` diff/token counters in `IBM Plex Mono`, collapsed-by-default **Working** shelf toggle, and `+ New` worktree dispatch button.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui sidebar`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gpui
git commit -m "feat(gpui): build multi-server left sidebar with Needs You inbox and quiet Working shelf"
```

---

### Task 4: Unified `Thread` Timeline, Approval Gates, Fail-Fast Offline Guard & `@` Composer

**Files:**

- Create: `crates/nacson-gpui/src/timeline.rs`

- Modify: `crates/nacson-gpui/src/lib.rs`

**Interfaces:**

- Consumes: `LocalDaemonClient`, `OpenCodePlexTheme`, `nacson_proto::{DriverKind, GlobalThreadRef, RpcCommand, RpcError, ThreadKind, TimelineEvent}`.

- Produces:
  - `MentionCandidate` (`resolve_at_query(query: &str, summaries: &[ThreadSummary]) -> Vec<MentionCandidate>`)
  - `TimelineController::submit_action(&mut self, action: UserThreadAction) -> Result<(), UiNotice>`
  - `TimelineView` (`gpui::Render` for `WorktreeAgent`, `BotSession`, and `BotGroupRoom` cards, inline gate Approve/Deny buttons, mid-thread `DriverKind` picker, Commit/Push/Open-PR bar, and `IBM Plex Sans`/`IBM Plex Serif` prose/callout blocks)

- [ ] **Step 1: Write failing tests for `@thread`/`@bot` cross-host autocomplete and fail-fast offline rollback**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn offline_ssh_write_surfaces_immediate_notice_and_reverts_optimistic_driver_change() {
        let mut ctrl = TimelineController::new_with_offline_host("zotDebian", DriverKind::CodexAppServer { binary: "codex".into() });
        let err = ctrl.submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
            binary: "opencode".into(),
            args: vec!["acp".into()],
        })).await.unwrap_err();
        assert!(err.message.contains("zotDebian"));
        assert!(matches!(ctrl.current_driver(), DriverKind::CodexAppServer { .. }));
    }

    #[test]
    fn at_query_resolves_both_bots_and_worktree_threads_across_servers() {
        let hits = resolve_at_query("ssh", &sample_multi_host_summaries());
        assert_eq!(hits[0].handle, "@feat/ssh-launch-lock");
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui timeline`

Expected: FAIL.

- [ ] **Step 3: Implement `TimelineController`, `@` mention resolver, and GPUI `TimelineView` in `crates/nacson-gpui/src/timeline.rs`**

Map `RpcError::EnvironmentOffline` to the `ds-hair-b` fail-fast notice strip with zero queued retries, wire `/approve`, `/deny`, `/stop`, and `/status` composer shortcuts, and jump to child/parent threads when clicking `Provenance` or `WorkerMail` chips.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui timeline`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gpui
git commit -m "feat(gpui): add unified Thread timeline, gate controls, @ mentions, and offline fail-fast UI"
```

---

### Task 5: `gitoxide` Unified/Split Diff Inspector & `alacritty_terminal` PTY Dock

**Files:**

- Create: `crates/nacson-gpui/src/inspector.rs`

- Modify: `crates/nacson-gpui/src/lib.rs`

**Interfaces:**

- Consumes: `LocalDaemonClient`, `OpenCodePlexTheme`, `nacson_proto::DiffFileEntry`, `alacritty_terminal::Term`.

- Produces:
  - `DiffLayoutMode`: `Unified`, `SideBySide`
  - `AlignedDiffRow` (`align_hunk_lines(patch: &str, mode: DiffLayoutMode) -> Vec<AlignedDiffRow>`)
  - `TerminalGridAdapter::new(cols: usize, rows: usize)` (`feed_bytes(&mut self, chunk: &[u8]) -> bool`)
  - `InspectorView` (`gpui::Render` with `Diffs`, `PTY`, and `Hermes` tabs)

- [ ] **Step 1: Write failing side-by-side hunk alignment, `256 KiB` lazy expansion, and `5 MiB` PTY flood coalescing tests**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_by_side_diff_pairs_deletions_and_additions_and_pty_survives_5_mib_flood() {
        let rows = align_hunk_lines("@@ -1,2 +1,2 @@\n-old\n+new\n ctx\n", DiffLayoutMode::SideBySide);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].left_text.as_deref(), Some("old"));
        assert_eq!(rows[0].right_text.as_deref(), Some("new"));

        let mut term = TerminalGridAdapter::new(100, 30);
        let flood = vec![b'x'; 5 * 1024 * 1024];
        for chunk in flood.chunks(64 * 1024) {
            term.feed_bytes(chunk);
        }
        assert!(term.scrollback_bytes_estimate() <= 1024 * 1024);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui inspector`

Expected: FAIL.

- [ ] **Step 3: Implement `align_hunk_lines`, `TerminalGridAdapter` (`alacritty_terminal::vte::ansi::Processor`), and `InspectorView`**

Coalesce PTY byte batches per animation frame before marking GPUI dirty, grant replenish credits to `nacsond` only after rendering a frame, and wire on-click `ExpandFilePatch` RPC for `capped == true` diff entries.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui inspector`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-gpui
git commit -m "feat(gpui): add unified/split diff inspector and credit-paced alacritty_terminal PTY dock"
```

---

### Task 6: Three-Pane Workspace Shell, `Ctrl+K` Command Palette & Pop-out `gpui::Window` Binary

**Files:**

- Create: `crates/nacson-gpui/src/workspace.rs`

- Create: `crates/nacson-gpui/src/main.rs`

- Modify: `crates/nacson-gpui/src/lib.rs`

**Interfaces:**

- Consumes: `LocalDaemonClient`, `OpenCodePlexTheme`, `SidebarView`, `TimelineView`, `InspectorView`.

- Produces:
  - `WorkspaceLayout`: `ThreePaneSplit` (default), `TwoPaneFocused`
  - `CommandPaletteItem` (`filter_palette(query: &str, items: &[CommandPaletteItem]) -> Vec<usize>`)
  - `PopoutWindowRegistry` (`open_thread_window`, `close_thread_window`, ensuring closing a secondary window leaves primary `LocalDaemonClient` stream intact)
  - `nacson` desktop binary (`crates/nacson-gpui/src/main.rs`)

- [ ] **Step 1: Write failing tests for three-pane default layout, `Ctrl+K` filtering, and isolated pop-out window teardown**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn closing_popout_window_keeps_primary_window_subscription_alive() {
        let client = LocalDaemonClient::mock_connected().await;
        let mut reg = PopoutWindowRegistry::new(client.clone());
        let primary_sub = client.subscribe_window();
        let win_id = reg.register_test_popout(sample_thread_ref());
        reg.close_popout(win_id);
        assert!(primary_sub.is_connected());
        assert_eq!(WorkspaceState::default().layout, WorkspaceLayout::ThreePaneSplit);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui workspace`

Expected: FAIL.

- [ ] **Step 3: Implement `workspace.rs` and `crates/nacson-gpui/src/main.rs`**

Open `nacson` in `WorkspaceLayout::ThreePaneSplit` with `ThemePolarity::Paper` and `FontMode::PlexSeries` by default, bind `Ctrl+K` command palette (theme polarity toggle, `IBM Plex` font mode toggle, layout toggle, thread jump), and spawn independent `gpui::Window` instances sharing `Arc<LocalDaemonClient>`.

- [ ] **Step 4: Run full workspace tests and build `nacson` binary**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test --workspace && PATH="$HOME/.cargo/bin:$PATH" cargo build --bin nacson`

Expected: PASS across all crates and produces `target/debug/nacson`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-gpui
git commit -m "feat(gpui): wire three-pane OpenCode Mono workspace, Ctrl+K palette, and pop-out windows"
```

---

### Task 7: Single-Stream UI Event-Tape Oracle Replay & Zero-Direct-Network Dependency Gate

**Files:**

- Create: `tests/oracle_corpus/gpui_event_tapes.json`

- Create: `crates/nacson-gpui/tests/client_runtime_oracle.rs`

- Create: `scripts/verify-gpui-parity.sh`

**Interfaces:**

- Consumes: `nacson_gpui::*`, `nacson_oracle::{DeterministicReplayEnv, fingerprint_structural_diff}`.

- Produces:
  - Frozen `tests/oracle_corpus/gpui_event_tapes.json` replaying multi-server `t3code` client-runtime sequences (`staleWhileRevalidate` initial catalog paint, socket drop + duplicate `SeqCursor` replay, `zotDebian` offline fail-fast write rollback, quiet `Working` -> `Needs You` promotion, `@thread` `{ version: 1, source: { environment_id }, records }` chip serialization, and Hangul/emoji `IBM Plex` width/truncation boundaries).
  - `scripts/verify-gpui-parity.sh` checking `cargo tree -p nacson-gpui --edges normal` (must contain zero `nacson-ssh`, `reqwest`, or `rusqlite` dependencies so `nacson-gpui` talks strictly over `nacsond.sock`), running `--self-test` negative controls, and verifying `oracle-manifest.blake3`.

- [ ] **Step 1: Write failing single-stream UI event-tape replay test in `crates/nacson-gpui/tests/client_runtime_oracle.rs`**

```rust
#[tokio::test]
async fn gpui_state_controllers_match_t3code_client_runtime_oracle_tapes_with_zero_diff_fingerprints() {
    let doc: serde_json::Value = serde_json::from_str(
        include_str!("../../../tests/oracle_corpus/gpui_event_tapes.json")
    ).unwrap();
    for tape in doc["tapes"].as_array().unwrap() {
        let state_json = replay_gpui_controller_tape(tape).await;
        let diffs = nacson_oracle::fingerprint_structural_diff("gpui_tape", &tape["expected_state"], &state_json);
        assert!(diffs.is_empty(), "UI state drift fingerprints: {:?}", diffs);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gpui --test client_runtime_oracle`

Expected: FAIL.

- [ ] **Step 3: Author `gpui_event_tapes.json`, `scripts/verify-gpui-parity.sh`, and seal `oracle-manifest.blake3`**

Include `cargo tree -p nacson-gpui --edges normal` boundary verification rejecting any direct SSH, HTTP client, or SQLite linkage in `nacson-gpui`, and seal `gpui_event_tapes.json` via `scripts/verify-oracle-integrity.sh --seal`.

- [ ] **Step 4: Run negative-control `--self-test`, deterministic tape replay, and dependency boundary check**

Run: `bash scripts/verify-gpui-parity.sh --self-test && bash scripts/verify-gpui-parity.sh`

Expected: `GPUI_BOUNDARY_CLEAN`, `GPUI_DIFF_CLUSTERS=0`, and `ORACLE_MANIFEST_OK`.

- [ ] **Step 5: Commit**

```bash
git add tests/oracle_corpus/gpui_event_tapes.json crates/nacson-gpui/tests/client_runtime_oracle.rs scripts/verify-gpui-parity.sh docs/superpowers/verification
git commit -m "test(gpui): add deterministic UI event-tape oracle replay and zero-network boundary gate"
```
