# nac-son Phase 1 (`nacsond` Core Engine & SSH Multi-Server Runtime) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and verify the headless `nacsond` Rust daemon owning the unified `Thread` state machine, `ArcSwap<PrebuiltPayload>` `ETag` snapshot store, `gitoxide` worktrees and bounded diffs, `portable-pty` plus zero-Node CLI agent drivers (`acp`, `claude` `stream-json`, `codex app-server`), and the `t3code`-ported `linux-x86_64` OpenSSH `-L` and `PeerLinks` multi-server runtime.

**Architecture:** Five permissive Rust crates (`nacson-proto`, `nacson-core`, `nacson-vcs-pty`, `nacson-ssh`, `nacson-daemon`) compile into one `nacsond` binary per machine. Each host's `nacsond` is the sole SQLite WAL writer for its own threads, pre-builds immutable `postcard`, JSON, `zstd`, and `gzip` RAM snapshots tagged with `blake3` `ETag` values on every state commit, serves local clients over `~/.local/state/nacson/nacsond.sock`, and mirrors remote `512`-byte `ThreadSummary` rows over OpenSSH `-L` loopback tunnels and `PeerLinks`.

**Tech Stack:** Rust 2024 edition (`PATH="$HOME/.cargo/bin:$PATH"`), `tokio`, `axum`, `serde`, `postcard`, `serde_json`, `rusqlite` (bundled SQLite WAL), `arc-swap`, `blake3`, `zstd`, `flate2`, `bytes`, `gix` (`gitoxide`), `portable-pty`, `agent-client-protocol`, `proptest`.

**Spec:** `docs/superpowers/specs/2026-12-25-nac-son-ade-design.md`

## Global Constraints

- 100% Rust (stable 2024 edition); zero TypeScript, Node.js, Bun, Electron, Chromium, or Python processes in the runtime.

- Permissive MIT and Apache-2.0 dependencies only; zero GPL-3.0 crates from `zed-industries/zed`.

- Zero external Decision API or free-text LLM router calls; all `ShelfBucket` transitions, `BotGroupRoom` lead-bot fallbacks, and `WorkerMail` promotions are pure deterministic Rust functions.

- Local Unix socket binds at `~/.local/state/nacson/nacsond.sock` (mode `0600` inside a `0700` directory); remote TCP binds strictly to `127.0.0.1:<port>`.

- Read-mostly routes pre-build `Arc<PrebuiltPayload>` off the request path (`ArcSwap`) with `blake3` `ETag`, `If-None-Match` (`304 Not Modified`), `Cache-Control: public, no-cache`, `Vary: Accept-Encoding`, and `zstd`/`gzip`; auth, pairing, and health probes enforce `Cache-Control: no-store`.

- Hard collection caps: `ThreadSummary <= 512 bytes`, historical timeline pages `100` events per page, inline diff patches `256 KiB` per file, PTY scrollback `1 MiB` ring buffer per terminal.

- Phase 1 SSH binary bootstrap targets `linux-x86_64` (`uname -sm` probe, self-uploading `std::env::current_exe()`); offline SSH environments serve cached reads and fail fast on writes (`RpcError::EnvironmentOffline`).

- Anthropic-style migration verification gates apply to every task: frozen oracle scripts and `tests/oracle_corpus/**` are hash-locked in `docs/superpowers/verification/oracle-manifest.blake3` (implementers must never weaken oracle assertions); nondeterministic streams use single-tape replay (`DeterministicReplayEnv`); discrepancies emit privacy-preserving structural `DiffFingerprint` clusters with zero raw secret, hostname, or prompt text logged.

## Review Focus

- Recycled remote PID in `.launch.lock` after reboot or PID wrap must be detected via `(boot_id, /proc/<pid>/stat starttime)` and reclaimed rather than treated as live (pinned in Task 6).

- Shell-metacharacter smuggling in `BotSession` read-only commands (`git log; rm -rf .`, `gh api -X POST`, subshells, redirections) must be rejected before process spawn (pinned in Task 5).

- Binary or `> 256 KiB` generated worktree files (`Cargo.lock`, images) must set `capped: true` and `patch: None` without failing UTF-8 diff parsing (pinned in Task 4).

- Post-suspend zombie OpenSSH `-L` processes whose TCP forward stopped passing traffic must fail the `2s` readiness probe and respawn cleanly (pinned in Task 6).

- Multi-value `If-None-Match` headers on history routes must return `304 Not Modified` with empty body, while `/api/pair` and `/api/health` ignore `If-None-Match` and return `Cache-Control: no-store` (pinned in Task 7).

## File Structure

- `Cargo.toml`: Workspace root pinning Rust 2024 edition, permissive `MIT OR Apache-2.0` license metadata, and shared dependency versions.

- `crates/nacson-proto/src/{lib.rs,ids.rs,thread.rs,wire.rs}`: Branded IDs, `ThreadKind`, `DriverKind`, `ShelfBucket`, `Provenance`, `WorkerMail`, bounded `ThreadSummary`, `TimelinePage`, `DiffFileEntry`, and `RpcCommand`/`RpcResponse`/`RpcError`.

- `crates/nacson-oracle/src/{lib.rs,replay.rs,fingerprint.rs,manifest.rs}` & `docs/superpowers/verification/{oracle-manifest.blake3,regression-rules.md}`: Deterministic single-stream replay clock/ID seeds, privacy-preserving structural `DiffFingerprint` + `cluster_hash` engine, frozen oracle manifest verifier (`scripts/verify-oracle-integrity.sh`), and persistent regression rule ledger.

- `crates/nacson-core/src/{lib.rs,shelf.rs,snapshot.rs,store.rs}`: Deterministic `ShelfBucket` and `BotGroupRoom` reducer rules, `PrebuiltPayload` (`postcard` + JSON + `zstd` + `gzip` + `blake3` `ETag`), and SQLite WAL `StateStore` publishing `ArcSwap` snapshots and `SeqCursor` deltas.

- `crates/nacson-vcs-pty/src/{lib.rs,worktree.rs,pty.rs,guard.rs,drivers.rs}`: `gitoxide` + `git worktree` manager with `256 KiB` patch cap, Commit/Push/PR actions, `1 MiB` ring-buffered `portable-pty` supervisor with credit pacing, `ReadOnlyCommandGuard`, and pure-Rust `AcpStdioDriver`, `ClaudeStreamJsonDriver`, and `CodexAppServerDriver`.

- `crates/nacson-ssh/src/{lib.rs,ssh_config.rs,bootstrap.rs,tunnel.rs,catalog.rs}`: `ssh -G` parser, `.launch.lock` stale-PID/symlink recovery, `linux-x86_64` atomic `current_exe()` uploader, OpenSSH `-L` tunnel supervisor with post-sleep probe, `PeerLinks` handshake, and `staleWhileRevalidate` catalog with fail-fast offline writes.

- `crates/nacson-daemon/src/{lib.rs,http_routes.rs,unix_rpc.rs,main.rs}`: `nacsond` binary wiring `0600` Unix socket `postcard` RPC, `127.0.0.1` `axum` conditional-caching HTTP/WebSocket endpoints, and two-node integration tests.

- `scripts/verify-t3code-parity.sh` & `crates/nacson-ssh/tests/t3code_parity_vectors.rs`: Rerunnable `t3code` migration parity harness replaying upstream `packages/ssh` and `PeerLinks` fixtures, live zero-Node process audits, loopback OpenSSH `-L` suspend/resume probes, and negative-control mutation checks.

## Upstream `t3code` (`commit 1c9f390`) -> Rust Migration Parity Matrix

| Upstream `pingdotgg/t3code` module & test suite | Target Rust module | Exact invariants & constants required for parity |
|---|---|---|
| `packages/ssh/src/config.ts` & `config.test.ts` | `crates/nacson-ssh/src/ssh_config.rs` | OpenSSH `readconf` / `misc.c` `argv_split()` rules: optional `=` after keyword (`Host=equalsbox`), single/double quotes, escapes `\\`, `\"`, `\'`, unquoted `\ `, `#` comments only at token start, `Include` globs (`config.d/*.conf`, `teams/*/*.conf`), `0o000` unreadable directory tolerance, `[host]:port` `known_hosts` parsing, and skipping `\|1\|` hashed entries. |
| `packages/ssh/src/command.ts` & `command.test.ts` | `crates/nacson-ssh/src/ssh_config.rs`, `bootstrap.rs` | Direct `ssh` exec (never shell-tokenized), `ssh -G <alias>` first-key-wins resolution (`parseSshConfigOutput`), `DEFAULT_SSH_COMMAND_TIMEOUT_MS = 60_000`, `MAX_SSH_ERROR_OUTPUT_LENGTH = 4_000` keeping stderr/stdout tail (`keepErrorOutputTail`) where the final failure cause sits. |
| `packages/ssh/src/tunnel.ts` & `tunnel.test.ts` | `crates/nacson-ssh/src/bootstrap.rs`, `tunnel.rs` | `DEFAULT_REMOTE_PORT = 3773`, `REMOTE_PORT_SCAN_WINDOW = 200`, `SSH_READY_TIMEOUT_MS = 20_000`, `SSH_READY_PROBE_TIMEOUT_MS = 1_000`, `SSH_TUNNEL_READY_PROBE_TIMEOUT_MS = 5_000`, `SSH_TUNNEL_FORWARD_PROBE_INTERVAL_MS = 100`, `TUNNEL_SHUTDOWN_TIMEOUT_MS = 2_000`, `TUNNEL_STDERR_TAIL_CHARS = 16_384`, `REMOTE_REUSE_READY_TIMEOUT_MS = 2_000`, `REMOTE_PID_EXIT_WAIT_MS = 2_000`, `.launch.lock` `(pid, boot_id, proc_start_ticks)` + dangling-symlink recovery, `server-runtime.json` reuse across aliases sharing one host, and `-o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -n -N -L`. |
| `apps/server/src/peer/PeerLinks.ts`, `RemoteDelegation.ts`, `linkedSnapshotHash.ts` (`*.test.ts`) | `crates/nacson-ssh/src/catalog.rs` | `probeTimeout` (`3s` loopback `127.0.0.1`/`::1`, `10s` tailnet/remote waking host), `LIST_PROBE_TIMEOUT = 3s`, single-use 256-bit pairing token redemption, `blake3` `ETag` snapshot hash verification (catching divergent history windows even when `SeqCursor` values match, replacing `linkedSnapshotHash.ts`), `RemoteDelegation` direct server-to-server thread execution, and fail-fast `RpcError::EnvironmentOffline` on disconnected SSH writes. |
| `packages/client-runtime/src/acpAgents.ts`, `acpSessions.ts`, `threadReference.ts`, `worktreeSetup.ts` | `crates/nacson-vcs-pty/src/{drivers.rs,worktree.rs}`, `crates/nacson-proto/src/wire.rs` | Native Rust `AcpStdioDriver` (`agy acp`, `opencode acp`, binary `acpRegistry` entries) plus native `ClaudeStreamJsonDriver` and `CodexAppServerDriver` replacing `@zed-industries/*-acp` Node wrappers; `@thread` context clipboard/composer envelope `{ version: 1, source: { environment_id }, records }`. |

---

### Task 1: Workspace Scaffold, `nacson-proto` Wire Model & `nacson-oracle` Verification Foundation

**Files:**

- Create: `Cargo.toml`

- Create: `crates/nacson-proto/Cargo.toml`

- Create: `crates/nacson-proto/src/{lib.rs,ids.rs,thread.rs,wire.rs}`

- Create: `crates/nacson-oracle/Cargo.toml`

- Create: `crates/nacson-oracle/src/{lib.rs,replay.rs,fingerprint.rs,manifest.rs}`

- Create: `scripts/verify-oracle-integrity.sh`

- Create: `docs/superpowers/verification/regression-rules.md`

**Interfaces:**

- Consumes: None (foundation crates).

- Produces:
  - Branded IDs (`Serialize, Deserialize, Clone, PartialEq, Eq, Hash`): `NodeId`, `EnvironmentId` (`EnvironmentId::local()`), `ProjectId`, `ThreadId`, `RunId`, `DispatchId`, `SeqCursor(pub u64)`, `Etag(pub String)`, `GlobalThreadRef { pub environment_id: EnvironmentId, pub thread_id: ThreadId }`.
  - Constants: `MAX_SUMMARY_WIRE_BYTES: usize = 512`, `MAX_EVENTS_PER_PAGE: usize = 100`, `MAX_INLINE_PATCH_BYTES: usize = 256 * 1024`, `PTY_RING_BUFFER_BYTES: usize = 1024 * 1024`, `DEFAULT_HANDOFF_AT_TOKENS: u64 = 120_000`.
  - Wire types: `DriverKind`, `ThreadKind`, `ThreadKindTag`, `ShelfBucket`, `Provenance`, `TriggerSource`, `WorkerMail`, `ThreadSummary` (`pub fn to_bounded_postcard(&self) -> Result<Vec<u8>, ProtoError>`), `TimelineEvent`, `TimelineEventBody`, `TimelinePage`, `DiffFileEntry`, `RpcCommand`, `RpcResponse`, `RpcError`.
  - Oracle verification primitives (`nacson_oracle`):
    - `DeterministicReplayEnv { pub fixed_epoch_ms: i64, pub id_seed: u64 }` (`next_deterministic_id(&mut self, prefix: &str) -> String`)
    - `DiffFingerprint { pub stage: String, pub json_pointer: String, pub expected_type: String, pub actual_type: String, pub expected_byte_len: usize, pub actual_byte_len: usize, pub first_diff_byte_offset: usize, pub cluster_hash: String }`
    - `fingerprint_structural_diff(stage: &str, oracle: &serde_json::Value, candidate: &serde_json::Value) -> Vec<DiffFingerprint>` (redacts all raw string contents while pinpointing exact JSON path and byte offset)
    - `verify_oracle_manifest(manifest_path: &Path, root: &Path) -> Result<(), ManifestError>`

- [ ] **Step 1: Write failing wire-bound, structural-fingerprint privacy, and manifest tamper tests**

```rust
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
            Some(GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("bot-poteto"))),
            Some((128, 34)),
            Etag::from_hash_hex(&"f".repeat(64)),
            SeqCursor(42),
        );
        let bytes = summary.to_bounded_postcard().unwrap();
        assert!(bytes.len() <= MAX_SUMMARY_WIRE_BYTES);
    }

    #[test]
    fn structural_diff_fingerprint_pinpoints_offset_and_never_leaks_secret_values() {
        let oracle = serde_json::json!({"user": {"token": "sk-live-SUPER-SECRET-1234", "ok": true}});
        let cand   = serde_json::json!({"user": {"token": "sk-live-SUPER-WRONG-9999", "ok": true}});
        let diffs = nacson_oracle::fingerprint_structural_diff("auth_parse", &oracle, &cand);
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].json_pointer, "/user/token");
        assert_eq!(diffs[0].first_diff_byte_offset, 14);
        let serialized = serde_json::to_string(&diffs).unwrap();
        assert!(!serialized.contains("SUPER-SECRET"));
        assert!(!serialized.contains("SUPER-WRONG"));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-proto -p nacson-oracle`

Expected: FAIL (workspace and crates do not exist yet).

- [ ] **Step 3: Implement `nacson-proto`, `nacson-oracle`, `scripts/verify-oracle-integrity.sh`, and `regression-rules.md`**

Implement `ThreadSummary::new_bounded`, `fingerprint_structural_diff` (`cluster_hash = blake3(stage + json_pointer + expected_type + actual_type + first_diff_bucket)`), and `scripts/verify-oracle-integrity.sh` (`--seal`, `--check`, and `--self-test` verifying that mutating 1 byte of a frozen corpus vector causes a non-zero exit).

- [ ] **Step 4: Run unit tests and `--self-test` oracle tamper gate**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-proto -p nacson-oracle && bash scripts/verify-oracle-integrity.sh --self-test`

Expected: PASS and `ORACLE_TAMPER_SELF_TEST_OK`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-proto crates/nacson-oracle scripts/verify-oracle-integrity.sh docs/superpowers/verification
git commit -m "feat(proto,oracle): add wire types, structural diff fingerprinter, and frozen oracle manifest gate"
```

---

### Task 2: `PrebuiltPayload` RAM Snapshot & `ETag` Representation Selector

**Files:**

- Create: `crates/nacson-core/Cargo.toml`

- Create: `crates/nacson-core/src/lib.rs`

- Create: `crates/nacson-core/src/snapshot.rs`

**Interfaces:**

- Consumes: `nacson_proto::Etag`.

- Produces:
  - `PrebuiltPayload { pub postcard_bytes: Bytes, pub json_bytes: Bytes, pub zstd_bytes: Bytes, pub gzip_bytes: Bytes, pub etag: Etag }`
  - `PrebuiltPayload::build<T: Serialize>(value: &T) -> Result<Arc<Self>, SnapshotError>`
  - `ContentEncoding`: `IdentityJson`, `ZstdJson`, `GzipJson`, `Postcard`
  - `PayloadSelection`: `NotModified { etag: Etag }`, `Hit { bytes: Bytes, encoding: ContentEncoding, etag: Etag }`
  - `PrebuiltPayload::select(&self, if_none_match: Option<&str>, accept_encoding: Option<&str>, prefer_postcard: bool) -> PayloadSelection`

- [ ] **Step 1: Write failing `ETag`, `zstd`, `gzip`, and multi-tag `304` tests in `crates/nacson-core/src/snapshot.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[derive(Serialize)]
    struct Sample { count: u32, label: &'static str }

    #[test]
    fn prebuilt_payload_matches_multi_value_if_none_match_and_negotiates_zstd() {
        let snap = PrebuiltPayload::build(&Sample { count: 7, label: "sidebar" }).unwrap();
        let header = format!("\"stale\", {}", snap.etag.as_str());
        assert!(matches!(
            snap.select(Some(&header), Some("zstd, gzip"), false),
            PayloadSelection::NotModified { .. }
        ));
        match snap.select(Some("\"other\""), Some("br, zstd;q=1.0, gzip;q=0.8"), false) {
            PayloadSelection::Hit { bytes, encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::ZstdJson);
                let decoded = zstd::decode_all(bytes.as_ref()).unwrap();
                assert_eq!(decoded, snap.json_bytes.as_ref());
            }
            _ => panic!("expected zstd cache hit"),
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-core snapshot`

Expected: FAIL.

- [ ] **Step 3: Implement `PrebuiltPayload` in `crates/nacson-core/src/snapshot.rs`**

Serialize `postcard_bytes` and `json_bytes` once at build time, compress `json_bytes` with `zstd` level `3` and `flate2::write::GzEncoder`, compute `blake3::hash(&json_bytes)` as `"\"blake3:<hex>\""`, and parse comma-separated `If-None-Match` tokens (stripping optional `W/` prefix).

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-core snapshot`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-core
git commit -m "feat(core): add prebuilt postcard/JSON/zstd/gzip snapshot cache with blake3 ETag"
```

---

### Task 3: Unified `Thread` State Machine, Deterministic Routing & SQLite WAL `StateStore`

**Files:**

- Create: `crates/nacson-core/src/shelf.rs`

- Create: `crates/nacson-core/src/store.rs`

- Modify: `crates/nacson-core/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_proto::*`, `nacson_core::snapshot::PrebuiltPayload`.

- Produces:
  - `compute_shelf_bucket(pinned: bool, needs_gate: bool, unread_result: bool, failed: bool, has_active_run: bool, snoozed: bool) -> ShelfBucket`
  - `select_group_responder(participants: &[String], lead_bot: &str, explicit_mentions: &[String], consecutive_bot_turns: u8, max_bot_turns: u8) -> Option<String>`
  - `CoreCommand`: `CreateThread`, `AppendPrompt`, `SetActiveRun`, `RequestGate`, `ResolveGate`, `DeliverWorkerMail`, `RecordTokenUsage`, `SetPinned`, `SnoozeThread`, `SettleThread`
  - `StateStore::open(db_path: &Path, env_id: EnvironmentId) -> Result<Arc<Self>, CoreError>`
  - `StateStore::apply(&self, cmd: CoreCommand) -> Result<SeqCursor, CoreError>`
  - `StateStore::catalog_snapshot(&self) -> Arc<PrebuiltPayload>`
  - `StateStore::history_page_snapshot(&self, thread_id: &ThreadId, before_seq: Option<SeqCursor>) -> Result<Arc<PrebuiltPayload>, CoreError>`
  - `StateStore::subscribe_deltas(&self, since: SeqCursor) -> (Vec<TimelineEvent>, tokio::sync::broadcast::Receiver<TimelineEvent>)`

- [ ] **Step 1: Write failing state-machine tests in `crates/nacson-core/src/store.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn worker_progress_stays_quiet_until_worker_done_and_handoff_rewires_active_children() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let bot_id = ThreadId::from("bot-poteto");
        store.apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@poteto".into(),
            kind: ThreadKind::BotSession {
                profile: "poteto".into(),
                driver: DriverKind::ClaudeStreamJson { binary: "claude".into() },
                tokens_used: 0,
                handoff_at_tokens: 120_000,
            },
            provenance: None,
            pinned: true,
        }).unwrap();

        let child_id = ThreadId::from("wt-1");
        store.apply(CoreCommand::CreateThread {
            thread_id: child_id.clone(),
            title: "feat/lock".into(),
            kind: ThreadKind::WorktreeAgent {
                project_id: ProjectId::from("nac-son"),
                branch: "feat/lock".into(),
                worktree_path: dir.path().join("wt-1"),
                driver: DriverKind::Acp { binary: "agy".into(), args: vec!["acp".into()] },
            },
            provenance: Some(Provenance {
                parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                trigger_source: TriggerSource::EditorSessionBridge,
                root_dispatch_id: DispatchId::from("dp-1"),
            }),
            pinned: false,
        }).unwrap();
        store.apply(CoreCommand::SetActiveRun { thread_id: child_id.clone(), run_id: Some(RunId::from("r1")) }).unwrap();
        assert_eq!(store.thread_bucket(&child_id).unwrap(), ShelfBucket::Working);

        // Rotate @poteto at 125_000 tokens while wt-1 is still Working.
        store.apply(CoreCommand::RecordTokenUsage { thread_id: bot_id.clone(), tokens_used: 125_000 }).unwrap();
        assert_eq!(store.thread_bucket(&bot_id).unwrap(), ShelfBucket::Settled);
        let successor_id = store.active_pinned_bot("poteto").unwrap();
        assert_ne!(successor_id, bot_id);

        // WorkerDone from wt-1 promotes wt-1 to ActiveNeedsAttention and mails successor @poteto.
        store.apply(CoreCommand::DeliverWorkerMail {
            mail: WorkerMail::WorkerDone {
                child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                diff_added: 42,
                diff_removed: 8,
                summary: "tests green".into(),
            },
        }).unwrap();
        assert_eq!(store.thread_bucket(&child_id).unwrap(), ShelfBucket::ActiveNeedsAttention);
        assert_eq!(store.mail_count(&successor_id).unwrap(), 1);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-core`

Expected: FAIL.

- [ ] **Step 3: Implement `shelf.rs` and SQLite WAL `StateStore` in `store.rs`**

Configure `PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;`, paginate `history_page_snapshot` at `MAX_EVENTS_PER_PAGE = 100` (newest tail first), resolve `@thread` and `@bot` mentions against current pre-built summaries, enforce `select_group_responder` loop guard (`None` once `consecutive_bot_turns >= max_bot_turns`), and atomically swap `ArcSwap<PrebuiltPayload>` on every committed mutation.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-core`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-core
git commit -m "feat(core): implement unified Thread state machine, SQLite WAL store, and handoff rotation"
```

---

### Task 4: `gitoxide` Worktree Lifecycle, `256 KiB`-Capped Diffs & `1 MiB` Ring-Buffered PTY

**Files:**

- Create: `crates/nacson-vcs-pty/Cargo.toml`

- Create: `crates/nacson-vcs-pty/src/lib.rs`

- Create: `crates/nacson-vcs-pty/src/worktree.rs`

- Create: `crates/nacson-vcs-pty/src/pty.rs`

**Interfaces:**

- Consumes: `nacson_proto::{DiffFileEntry, MAX_INLINE_PATCH_BYTES, PTY_RING_BUFFER_BYTES}`.

- Produces:
  - `WorktreeManager::create_worktree(repo_root: &Path, worktrees_root: &Path, branch: &str) -> Result<PathBuf, VcsError>`
  - `WorktreeManager::diff_snapshot(worktree_path: &Path) -> Result<Vec<DiffFileEntry>, VcsError>`
  - `WorktreeManager::expand_file_patch(worktree_path: &Path, rel_path: &str) -> Result<String, VcsError>`
  - `WorktreeManager::commit_all(worktree_path: &Path, message: &str) -> Result<String, VcsError>`
  - `PtyRingBuffer::new(capacity: usize)` (`push(&mut self, chunk: &[u8])`, `snapshot(&self) -> Vec<u8>`)
  - `PtySupervisor::spawn_shell(cwd: &Path, cols: u16, rows: u16) -> Result<PtySessionHandle, PtyError>` (`write_input`, `resize`, `grant_credits`, `read_paced_chunk`)

- [ ] **Step 1: Write failing tests for `256 KiB` diff capping, binary file handling, and `1 MiB` PTY ring eviction**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn diff_snapshot_caps_files_over_256_kib_and_handles_binary_blobs() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let wt = WorktreeManager::create_worktree(dir.path(), &dir.path().join(".wt"), "feat/cap").unwrap();
        std::fs::write(wt.join("small.rs"), "pub fn ok() -> u32 { 1 }\n").unwrap();
        std::fs::write(wt.join("Cargo.lock"), "x".repeat(312 * 1024)).unwrap();
        std::fs::write(wt.join("icon.bin"), [0xff, 0x00, 0xfe, 0x80]).unwrap();

        let diffs = WorktreeManager::diff_snapshot(&wt).unwrap();
        let small = diffs.iter().find(|d| d.path == "small.rs").unwrap();
        assert!(!small.capped && small.patch.as_deref().unwrap().contains("+pub fn ok()"));

        let huge = diffs.iter().find(|d| d.path == "Cargo.lock").unwrap();
        assert!(huge.capped && huge.patch.is_none());
        assert_eq!(WorktreeManager::expand_file_patch(&wt, "Cargo.lock").unwrap().is_empty(), false);

        let bin = diffs.iter().find(|d| d.path == "icon.bin").unwrap();
        assert!(bin.capped && bin.patch.is_none());
    }

    #[test]
    fn pty_ring_buffer_never_exceeds_1_mib() {
        let mut ring = PtyRingBuffer::new(PTY_RING_BUFFER_BYTES);
        ring.push(&vec![b'a'; 700 * 1024]);
        ring.push(&vec![b'b'; 700 * 1024]);
        let snap = ring.snapshot();
        assert_eq!(snap.len(), PTY_RING_BUFFER_BYTES);
        assert_eq!(snap[0], b'a');
        assert_eq!(*snap.last().unwrap(), b'b');
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-vcs-pty`

Expected: FAIL.

- [ ] **Step 3: Implement `worktree.rs` (`gix` status/tree diff + `git worktree` lifecycle) and `pty.rs` (`portable-pty` + credit-paced ring)**

Detect NUL bytes or non-UTF8 blobs as binary (`capped: true, patch: None`), cap UTF-8 patches above `MAX_INLINE_PATCH_BYTES`, and gate live PTY chunk emission on an atomic byte-credit counter so background builds cannot flood socket readers.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-vcs-pty`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-vcs-pty
git commit -m "feat(vcs-pty): add gitoxide worktree diff snapshots and 1 MiB credit-paced PTY supervisor"
```

---

### Task 5: Zero-Node CLI Agent Drivers (`acp`, `claude stream-json`, `codex app-server`) & Read-Only Allowlist Guard

**Files:**

- Create: `crates/nacson-vcs-pty/src/guard.rs`

- Create: `crates/nacson-vcs-pty/src/drivers.rs`

- Modify: `crates/nacson-vcs-pty/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_proto::DriverKind`.

- Produces:
  - `ReadOnlyCommandGuard::parse_and_validate(raw_cmd: &str) -> Result<Vec<String>, GuardError>`
  - `DriverEvent`: `TextDelta(String)`, `ToolCallRequested { call_id: String, command_or_tool: String, requires_gate: bool }`, `TurnCompleted { tokens_used: Option<u64> }`, `TurnFailed(String)`
  - `AgentProviderDriver` async trait (`spawn_turn(&self, cwd: &Path, prompt: &str, events_tx: mpsc::Sender<DriverEvent>) -> Result<Box<dyn ActiveDriverTurn>, DriverError>`)
  - `AcpStdioDriver`, `ClaudeStreamJsonDriver`, `CodexAppServerDriver`, `build_driver(kind: &DriverKind) -> Box<dyn AgentProviderDriver>`

- [ ] **Step 1: Write failing tests for `ReadOnlyCommandGuard` smuggling prevention and all three pure-Rust stdio drivers**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_guard_allows_inspection_and_blocks_metacharacters_or_mutations() {
        assert!(ReadOnlyCommandGuard::parse_and_validate("gh pr view 18 --json state").is_ok());
        assert!(ReadOnlyCommandGuard::parse_and_validate("git log -n 5 --oneline").is_ok());
        assert!(ReadOnlyCommandGuard::parse_and_validate("rg -n ThreadId crates").is_ok());

        assert!(ReadOnlyCommandGuard::parse_and_validate("git log; rm -rf .").is_err());
        assert!(ReadOnlyCommandGuard::parse_and_validate("rg \"$(touch pwn)\"").is_err());
        assert!(ReadOnlyCommandGuard::parse_and_validate("gh pr merge 18").is_err());
        assert!(ReadOnlyCommandGuard::parse_and_validate("gh api repos/x/y -X POST").is_err());
        assert!(ReadOnlyCommandGuard::parse_and_validate("git push origin master").is_err());
    }

    #[tokio::test]
    async fn claude_stream_json_and_codex_app_server_and_acp_parse_single_stream_tapes_and_multibyte_splits_without_node() {
        // Replay frozen single-model-output tapes across arbitrary 1..17 byte pipe chunk splits
        // containing 4-byte emoji, 3-byte Korean Hangul, and escaped control chars (\u0000..\u001f).
        verify_single_stream_driver_tape_replay_zero_diff_fingerprints().await;
        verify_proptest_utf8_and_json_escape_chunk_boundaries().await;
        verify_spawned_driver_tree_has_zero_node_or_python_pids().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-vcs-pty`

Expected: FAIL.

- [ ] **Step 3: Implement `guard.rs`, `drivers.rs`, and seal `tests/oracle_corpus/driver_tapes/`**

In `guard.rs`, reject `;`, `|`, `&`, `>`, `<`, `` ` ``, `$(`, and newlines before argument splitting, then allowlist `("git", "status" | "log" | "diff" | "show")`, `("rg", _)`, and `("gh", "pr" | "issue" | "run", "view" | "list" | "status" | "checks")` with zero `-X`/`--method` flags; execute approved commands via `Command::new(&argv[0]).args(&argv[1..])` (never `sh -c`). In `drivers.rs`, buffer incomplete UTF-8 sequences cleanly across pipe `read()` calls, drive `agent-client-protocol` JSON-RPC (`agy acp`, `opencode acp`), `claude --print --verbose --input-format stream-json --output-format stream-json`, and `codex app-server` directly over `tokio::process::Command` stdio pipes, and seal the single-stream fixture tapes with `scripts/verify-oracle-integrity.sh --seal`.

- [ ] **Step 4: Run unit, `proptest` chunk-fuzz, live installed CLI handshake probe, and oracle integrity check**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-vcs-pty && bash scripts/verify-oracle-integrity.sh --check`

Expected: PASS with `0` `DiffFingerprint` mismatches and `0` `node`/`python` child PIDs.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-vcs-pty
git commit -m "feat(vcs-pty): add pure-Rust ACP, Claude stream-json, and Codex app-server drivers plus read-only guard"
```

---

### Task 6: Port `t3code` OpenSSH `-L` Tunnel Supervisor, `.launch.lock` Bootstrap & Fail-Fast Multi-Server Catalog

**Files:**

- Create: `crates/nacson-ssh/Cargo.toml`

- Create: `crates/nacson-ssh/src/lib.rs`

- Create: `crates/nacson-ssh/src/ssh_config.rs`

- Create: `crates/nacson-ssh/src/bootstrap.rs`

- Create: `crates/nacson-ssh/src/tunnel.rs`

- Create: `crates/nacson-ssh/src/catalog.rs`

**Interfaces:**

- Consumes: `nacson_proto::{EnvironmentId, NodeId, RpcCommand, RpcResponse, RpcError, SeqCursor, ThreadSummary}`.

- Produces:
  - `resolve_ssh_host(alias: &str) -> Result<ResolvedSshHost, SshError>` (`ssh -G`)
  - `LaunchLockRecord { pub pid: u32, pub boot_id: String, pub proc_start_ticks: u64, pub port: u16 }`
  - `verify_remote_arch_linux_x86_64(uname_sm: &str) -> Result<(), SshError>`
  - `SshTunnelSupervisor::build_forward_args(local_port: u16, remote_port: u16, host: &str) -> Vec<String>`
  - `SshTunnelSupervisor::mark_unverified_and_probe(&self) -> Result<(), SshError>`
  - `EnvironmentCatalog::dispatch_command(&self, env_id: &EnvironmentId, cmd: RpcCommand) -> Result<RpcResponse, RpcError>`
  - `PeerLinkRegistry::issue_pairing_token(&self) -> String` / `redeem_pairing_token(&self, token: &str, peer: NodeId) -> Result<(), SshError>`

- [ ] **Step 1: Write failing tests for recycled-PID `.launch.lock` recovery, `linux-x86_64` arch guard, post-sleep tunnel respawn, and fail-fast offline writes**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_lock_detects_recycled_pid_when_boot_id_or_start_ticks_differ() {
        let recorded = LaunchLockRecord { pid: 4242, boot_id: "boot-a".into(), proc_start_ticks: 9001, port: 41111 };
        assert!(!recorded.matches_live_process(4242, "boot-b", 9001));
        assert!(!recorded.matches_live_process(4242, "boot-a", 15022));
        assert!(recorded.matches_live_process(4242, "boot-a", 9001));
    }

    #[test]
    fn phase1_bootstrap_accepts_only_linux_x86_64() {
        assert!(verify_remote_arch_linux_x86_64("Linux x86_64\n").is_ok());
        assert!(matches!(
            verify_remote_arch_linux_x86_64("Linux aarch64\n"),
            Err(SshError::UnsupportedRemoteArch(_))
        ));
    }

    #[tokio::test]
    async fn offline_environment_serves_cached_summaries_and_fails_fast_on_writes() {
        let cat = EnvironmentCatalog::new_for_test();
        let zot = EnvironmentId::from("zotDebian");
        cat.seed_cached_summaries(zot.clone(), vec![sample_summary(&zot)]);
        cat.set_tunnel_online(&zot, false);

        assert_eq!(cat.cached_summaries(&zot).len(), 1);
        let err = cat.dispatch_command(&zot, sample_write_command(&zot)).await.unwrap_err();
        assert_eq!(err, RpcError::EnvironmentOffline { environment_id: zot });
    }

    #[tokio::test]
    async fn post_sleep_unverified_tunnel_kills_dead_forward_and_respawns() {
        verify_unverified_tunnel_probe_respawns_dead_listener().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-ssh`

Expected: FAIL.

- [ ] **Step 3: Implement `ssh_config.rs`, `bootstrap.rs`, `tunnel.rs`, and `catalog.rs`**

Port `t3code` `packages/ssh` arguments verbatim (`-o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -n -N -L 127.0.0.1:<local>:127.0.0.1:<remote>`), stage `std::env::current_exe()` into `~/.cache/nacson/.tmp-<uuid>` before `mv -f` to `~/.cache/nacson/nacsond-linux-x86_64-<blake3>`, persist `~/.config/nacson/environments.json` at mode `0600`, implement single-use 256-bit `PeerLinks` tokens, and reject every mutating `RpcCommand` immediately with `RpcError::EnvironmentOffline` when a remote tunnel is down.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-ssh`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-ssh
git commit -m "feat(ssh): port t3code OpenSSH -L supervisor, .launch.lock recovery, and fail-fast offline catalog"
```

---

### Task 7: `nacsond` Binary (`0600` Unix Socket + Conditional-Cached Loopback HTTP + Two-Node Sync Verification)

**Files:**

- Create: `crates/nacson-daemon/Cargo.toml`

- Create: `crates/nacson-daemon/src/lib.rs`

- Create: `crates/nacson-daemon/src/http_routes.rs`

- Create: `crates/nacson-daemon/src/unix_rpc.rs`

- Create: `crates/nacson-daemon/src/main.rs`

- Test: `crates/nacson-daemon/tests/two_node_sync.rs`

**Interfaces:**

- Consumes: `nacson_proto::*`, `nacson_core::StateStore`, `nacson_vcs_pty::*`, `nacson_ssh::EnvironmentCatalog`.

- Produces:
  - `DaemonConfig { pub state_dir: PathBuf, pub socket_path: PathBuf, pub loopback_port: u16, pub environment_id: EnvironmentId }`
  - `DaemonHandle::start(cfg: DaemonConfig) -> Result<Self, DaemonError>`
  - Unix socket framing (`u32` big-endian length + `postcard` `RpcRequest` / `RpcResponse` + streaming `TimelineEvent` delta frames)
  - Loopback HTTP routes (`127.0.0.1:<port>`):
    - `GET /api/catalog` & `GET /api/threads/{id}/history` -> `Cache-Control: public, no-cache`, `Vary: Accept-Encoding`, `ETag`, `304 Not Modified`, `zstd`/`gzip`
    - `GET /api/health` & `POST /api/pair` -> `Cache-Control: no-store`
    - `GET /api/events/ws?since=<seq>` -> WebSocket append-only `SeqCursor` deltas

- [ ] **Step 1: Write failing two-node integration test in `crates/nacson-daemon/tests/two_node_sync.rs`**

```rust
#[tokio::test]
async fn two_nacsond_nodes_sync_summaries_honor_etag_304_and_enforce_0600_socket_and_no_store_probes() {
    use std::os::unix::fs::PermissionsExt;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();

    let remote_b = nacson_daemon::DaemonHandle::start(nacson_daemon::DaemonConfig {
        state_dir: dir_b.path().to_path_buf(),
        socket_path: dir_b.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: nacson_proto::EnvironmentId::from("zotDebian"),
    }).await.unwrap();

    let local_a = nacson_daemon::DaemonHandle::start(nacson_daemon::DaemonConfig {
        state_dir: dir_a.path().to_path_buf(),
        socket_path: dir_a.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: nacson_proto::EnvironmentId::local(),
    }).await.unwrap();

    let sock_mode = std::fs::metadata(dir_a.path().join("nacsond.sock")).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600);

    // Health probe always sets no-store and ignores If-None-Match.
    let health = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{}/api/health", remote_b.loopback_port()))
        .header("If-None-Match", "*")
        .send().await.unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.headers().get("cache-control").unwrap(), "no-store");

    // Pair local_a -> remote_b, create thread on remote_b, verify local_a mirrors summary and 304 ETag hit.
    local_a.attach_loopback_peer("zotDebian", remote_b.loopback_port(), remote_b.issue_pair_token()).await.unwrap();
    remote_b.create_test_thread("wt-remote-1", "feat/ssh-port").await.unwrap();
    local_a.sync_once().await.unwrap();

    let catalog_resp = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{}/api/catalog", local_a.loopback_port()))
        .header("Accept-Encoding", "zstd")
        .send().await.unwrap();
    assert_eq!(catalog_resp.status(), 200);
    assert_eq!(catalog_resp.headers().get("content-encoding").unwrap(), "zstd");
    let etag = catalog_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let hit_304 = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{}/api/catalog", local_a.loopback_port()))
        .header("If-None-Match", format!("\"old\", {etag}"))
        .send().await.unwrap();
    assert_eq!(hit_304.status(), 304);
    assert!(hit_304.bytes().await.unwrap().is_empty());
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-daemon`

Expected: FAIL.

- [ ] **Step 3: Implement `http_routes.rs`, `unix_rpc.rs`, and `nacsond` `main.rs`**

Create parent socket directory with `0700` permissions and `chmod 0600` on `nacsond.sock` before accepting connections, refuse non-loopback `--listen` TCP addresses, serve `ArcSwap<PrebuiltPayload>` bytes directly without re-serializing on the request path, and wire `PeerLinks` + `SeqCursor` catch-up between nodes.

- [ ] **Step 4: Run full Phase 1 workspace tests and binary smoke check**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test --workspace && PATH="$HOME/.cargo/bin:$PATH" cargo build --bin nacsond && bash scripts/verify-oracle-integrity.sh --check`

Expected: PASS across `nacson-proto`, `nacson-oracle`, `nacson-core`, `nacson-vcs-pty`, `nacson-ssh`, and `nacson-daemon`, producing `target/debug/nacsond`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-daemon
git commit -m "feat(daemon): ship nacsond Unix socket RPC, ETag/zstd HTTP serving, and two-node sync"
```

---

### Task 8: `t3code` Reference Oracle Differential Replay, `proptest` OpenSSH Fuzzing & Shadow `~/.ssh/config` Fingerprint Audit

**Files:**

- Create: `tests/oracle_corpus/t3code_ssh_vectors.json`

- Create: `crates/nacson-ssh/tests/t3code_parity_vectors.rs`

- Create: `scripts/verify-t3code-parity.sh`

- Modify: `crates/nacson-daemon/src/main.rs` (add `--shadow-ssh-config-check`)

**Interfaces:**

- Consumes: `nacson_ssh::*`, `nacson_oracle::{DeterministicReplayEnv, DiffFingerprint, fingerprint_structural_diff}`, system `ssh -G` binary as live OpenSSH reference oracle.

- Produces:
  - Frozen `tests/oracle_corpus/t3code_ssh_vectors.json` extracted from `pingdotgg/t3code@1c9f390` (`config.test.ts` `Host=equalsbox` / `Include` globs / `0o000` blocked dir / `[bastion.example.com]:2222` / `|1|` hashed `known_hosts`; `command.test.ts` `4,000`-char stderr tail preservation; `tunnel.test.ts` multi-alias `server-runtime.json` reuse; `PeerLinks.test.ts` `3s` loopback vs `10s` tailnet `probeTimeout` and single-use token replay refusal; `linkedSnapshotHash` divergent-window `blake3` `ETag` catch).
  - `nacsond --shadow-ssh-config-check`: read-only shadow comparison between `nacson_ssh::discover_ssh_hosts` and real `ssh -G <alias>` on the workstation's `~/.ssh/config`, printing only structural `DiffFingerprint` counts and `cluster_hash` IDs with zero hostnames, usernames, or key paths emitted.
  - `scripts/verify-t3code-parity.sh` (`--self-test` seeding 4 known bugs: mutated corpus vector, divergent history window at equal `SeqCursor`, recycled `.launch.lock` PID, and unquoted space in identity path; failing if any seeded bug is missed).

- [ ] **Step 1: Write failing `t3code` corpus differential test and 250-case `proptest` `readconf` fuzzer in `crates/nacson-ssh/tests/t3code_parity_vectors.rs`**

```rust
#[test]
fn t3code_ssh_and_peer_link_oracle_vectors_produce_zero_structural_diff_fingerprints() {
    let vectors: serde_json::Value = serde_json::from_str(
        include_str!("../../../tests/oracle_corpus/t3code_ssh_vectors.json")
    ).unwrap();
    for case in vectors["cases"].as_array().unwrap() {
        let actual = evaluate_nacson_ssh_case(case);
        let diffs = nacson_oracle::fingerprint_structural_diff("t3code_ssh", &case["expected"], &actual);
        assert!(diffs.is_empty(), "divergent cluster hashes: {:?}", diffs);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-ssh --test t3code_parity_vectors`

Expected: FAIL.

- [ ] **Step 3: Populate `t3code_ssh_vectors.json`, implement `--shadow-ssh-config-check` and `scripts/verify-t3code-parity.sh`, and seal manifest**

Seal `tests/oracle_corpus/t3code_ssh_vectors.json` into `docs/superpowers/verification/oracle-manifest.blake3` (`scripts/verify-oracle-integrity.sh --seal`), wire `proptest` quoting/escaping comparisons against `ssh -G -F <temp_config>`, and log any discovered edge cases in `docs/superpowers/verification/regression-rules.md`.

- [ ] **Step 4: Run negative-control `--self-test`, full differential corpus, and live workstation shadow `~/.ssh/config` audit**

Run: `bash scripts/verify-t3code-parity.sh --self-test && bash scripts/verify-t3code-parity.sh`

Expected: `SELF_TEST_CAUGHT_4_OF_4_SEEDED_BUGS`, `SHADOW_SSH_DIFF_CLUSTERS=0`, and `ORACLE_MANIFEST_OK`.

- [ ] **Step 5: Commit**

```bash
git add tests/oracle_corpus/t3code_ssh_vectors.json crates/nacson-ssh/tests/t3code_parity_vectors.rs crates/nacson-daemon/src/main.rs scripts/verify-t3code-parity.sh docs/superpowers/verification
git commit -m "test(ssh): add t3code reference oracle replay, proptest readconf fuzzing, and shadow ssh-config audit"
```
