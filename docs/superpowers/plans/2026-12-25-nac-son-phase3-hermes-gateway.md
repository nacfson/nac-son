# nac-son Phase 3 (Unmodified-Hermes-Compatible Rust Gateway, `EditorSessionBridge` & Bot Coordinator) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `crates/nacson-gateway` inside `nacsond` so `~/.hermes` coordinator bots (`@default`, `@poteto`, `@pr-bot`), unmodified `hermes gateway` wire contracts (`host_rendezvous.py`, `gateway.sock`, `gateway_state.json`, `bot_relay.*`), pure-Rust `zeroclaw` default channels, and `EditorSessionBridge` cross-server session coordination work end to end with zero upstream `hermes-agent` edits.

**Architecture:** `crates/nacson-gateway` reads `~/.hermes` profiles, `SOUL.md`, `SKILL.md`, and read-only imported FTS5 memories, executes `BotSession` turns through `nacson-vcs-pty`'s user-authenticated `AgentProviderDriver` instances with `ReadOnlyCommandGuard`, speaks upstream Hermes's exact OS-user host-rendezvous lock, single-line JSON `gateway.sock` control protocol, and headless `bot_relay` router, activates pure-Rust default messaging connectors from `~/.hermes` credentials, and exposes four loopback MCP tools (`session_spawn_worktree`, `session_send`, `session_inspect`, `session_escalate_gate`) directly to `nacson-core` and `nacson-ssh`.

**Tech Stack:** Rust 2024 edition (`PATH="$HOME/.cargo/bin:$PATH"`), `tokio`, `rusqlite` (bundled with `fts5`), `serde_json`, `serde_yaml`, `sha2`, `libc`/`nix` (`flock`), `reqwest`/`tokio-tungstenite`, `proptest`, permissive `zeroclaw`-ported Rust channel adapters, `nacson-proto`, `nacson-oracle`, `nacson-core`, `nacson-vcs-pty`, `nacson-ssh`, plus unmodified local Python `/home/nacfson/.hermes/hermes-agent` as the external reference oracle.

**Spec:** `docs/superpowers/specs/2026-12-25-nac-son-ade-design.md`

## Global Constraints

- Zero modifications to upstream `/home/nacfson/.hermes/hermes-agent` code; `crates/nacson-gateway` matches upstream file, lock, socket, and JSON wire schemas verbatim.

- Legacy `~/.hermes/**/state.db` is opened strictly `SQLITE_OPEN_READ_ONLY` for incremental import into `~/.local/state/nacson/state.db` FTS5 tables; `nacsond` never dual-writes session rows back into Python's `state.db`, and never logs secret values or raw chat bodies at `INFO+`.

- `gateway.sock` matches `control_socket.py` (`CONTROL_PROTOCOL_VERSION = 1`, mode `0600`, `<= 100`-byte `sun_path` check with `$XDG_RUNTIME_DIR/hermes-gw-<sha256_16>/control.sock` + `gateway.sock.path` fallback, `64 KiB` request cap, one JSON line in, one JSON line out, then close).

- `host_rendezvous` matches `host_rendezvous.py` (`HOST_PROTOCOL_VERSION = 1`, `$XDG_STATE_HOME/hermes/gateway-locks`, `ROLE_GATEWAY`, `/proc/self/stat` `startTime` + `bootEpoch` liveness proof, `/api/host/identity`); if a live unmodified Python `hermes gateway` owns the lock, `nacsond` attaches as a client rather than colliding on external chat sockets.

- `BotSession` turns execute via user-authenticated `AgentProviderDriver` instances (`acp`, `claude stream-json`, `codex app-server`), permitting `ReadOnlyCommandGuard` host inspection while requiring `EditorSessionBridge` worktree spawns for any write or build.

- Built-in pure-Rust default channels (`Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, `HTTP Webhooks`) activate automatically from existing `~/.hermes` tokens with zero connector settings UI, zero `~/.hermes/plugins` loader, and zero Python/Node sidecars.

- Anthropic Python-to-Rust shadow-oracle verification applies to every gateway task: unmodified `/home/nacfson/.hermes/hermes-agent` serves as the live Python reference oracle; nondeterministic LLM turns and clocks run once and replay identically (`DeterministicReplayEnv`) to both Python and Rust; divergences emit privacy-preserving structural `DiffFingerprint` (`cluster_hash`) records with zero raw prompts or secrets; oracle vectors are `blake3`-locked via `scripts/verify-oracle-integrity.sh`; primary cutover requires `0` fingerprint clusters under `nacsond --shadow-hermes-oracle`.

## Review Focus

- Deep `$HERMES_HOME` paths whose `gateway.sock` exceeds `100` UTF-8 bytes must bind `$XDG_RUNTIME_DIR/hermes-gw-<sha256_16>/control.sock` (`0700` dir) and write `gateway.sock.path` rather than failing with `ENAMETOOLONG` (pinned in Task 2).

- Mid-run `/stop`, `/approve`, `/deny`, and `/status` messages arriving while a `BotSession` is blocked on an approval gate must bypass both channel pending queues and runner busy queues to execute inline without deadlock (pinned in Task 4).

- Stream-is-the-message adapters (Slack/Discord drafts) must reject non-prefix draft mutations mid-turn and deliver post-turn footers strictly via `finish(final_text)` or `edit_message` so duplicate final messages never occur (pinned in Task 5).

- Mutual `@bot` mentions in a `BotGroupRoom` must trip `max_consecutive_bot_turns` (default `4`) and pause cleanly when no human intervenes (pinned in Task 6).

- `handoff_at_tokens` (`120,000` default) rotation while child `WorktreeAgent` threads are still running on a remote SSH host must route subsequent `WorkerDone` mail to the newly pinned successor `BotSession` (pinned in Task 6).

## File Structure

- `crates/nacson-gateway/src/{lib.rs,hermes_home.rs}`: `~/.hermes` profile scanner (`default`, `poteto`, `pr-bot`), live `SOUL.md`/`SKILL.md` reader, redacted credential loader, and read-only `state.db` -> `nacsond` FTS5 importer.

- `crates/nacson-gateway/src/{rendezvous.rs,control_sock.rs}`: `host_rendezvous.py` OS-user `flock` + `HostRecord` + `/api/host/identity`, live Python-owner client attach ladder, `gateway_state.json` writer, and `control_socket.py` one-line JSON `gateway.sock` server/client.

- `crates/nacson-gateway/src/bot_relay.rs`: Headless Rust implementation of `bots/relay.py` and Desktop `relay.ts` (`60s` `bot_relay.roster.sync` inside `ROSTER_FRESH_SECONDS = 600`, `250ms`-debounced `bot_relay.outbox.pending`, `outbox.drain`, `deliver`, `reply`) across all SSH-connected servers.

- `crates/nacson-gateway/src/{bridge.rs,bot_runner.rs}`: Internal loopback MCP `EditorSessionBridge` (`session_spawn_worktree`, `session_send`, `session_inspect`, `session_escalate_gate`), `BotSession` turn runner with `ReadOnlyCommandGuard`, and two-guard inline `/stop`/`/approve`/`/deny`/`/status` bypass.

- `crates/nacson-gateway/src/{streaming.rs,channels.rs}`: Four-invariant `DraftStreamTracker` and pure-Rust default channel adapters (`Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, `HTTP Webhooks`) auto-wired from `~/.hermes`.

- `crates/nacson-daemon/src/lib.rs` & `crates/nacson-gpui/src/inspector.rs`: Wire `GatewayRuntime` and `--shadow-hermes-oracle` into `nacsond` startup and surface live `host_rendezvous`, `gateway.sock`, `bot_relay`, and active channel status in `nacson-gpui`.

- `crates/nacson-gateway/src/shadow_oracle.rs` & `scripts/verify-hermes-shadow-oracle.py`: Bidirectional Python-oracle vs Rust differential verifier, 1,000-stream `proptest` streaming fuzzer, privacy-preserving `DiffFingerprint` aggregator, and `--self-test` negative-control suite.

## Upstream `hermes-agent` (Python) -> Rust Migration Parity Matrix

| Upstream `/home/nacfson/.hermes/hermes-agent` module & test oracle | Target Rust module | Exact wire schema, timing budgets & differential oracle gate |
|---|---|---|
| `gateway/control_socket.py`, `gateway/control_resolve.py`, `apps/shared/src/node/control-socket.vectors.json` (`test_control_socket_vectors.py`, `test_control_socket_peer_security.py`) | `crates/nacson-gateway/src/control_sock.rs` | `CONTROL_PROTOCOL_VERSION = 1`, `_MAX_UNIX_PATH = 100`, `_MAX_REQUEST_BYTES = 64 * 1024`, `_MAX_RESPONSE_BYTES = 512 * 1024`, `_DEFAULT_CLIENT_TIMEOUT = 2.0s`, `_home_hash = sha256(normcase(resolve(home)))[..16]`, `$XDG_RUNTIME_DIR/hermes-gw-<hash>/control.sock` (`0700`) + `gateway.sock.path` fallback, `SO_PEERCRED` same-UID check, `.hermes-update-in-progress` grace fence, single-`\n`-terminated JSON reply, and 100% pass across all `ticket:*`, `envelope:*`, `resolve:*`, and `legacy:*` JSON vectors. |
| `gateway/host_rendezvous.py` & `gateway/status.py` (`test_host_rendezvous.py`) | `crates/nacson-gateway/src/rendezvous.rs` | `HOST_PROTOCOL_VERSION = 1`, `HOST_IDENTITY_PATH = "/api/host/identity"`, `PROBE_TIMEOUT_S = 2.0s`, `$HERMES_GATEWAY_LOCK_DIR` else `$XDG_STATE_HOME/hermes/gateway-locks`, `ROLE_GATEWAY = "gateway"`, exact `HostRecord` camelCase keys (`role`, `home`, `pid`, `createTime`, `startTime`, `bootEpoch`, `host`, `port`, `protocolVersion`, `tokenFingerprint`, `profiles`, `updatedAt`), and `gateway_state.json` fields (`pid`, `kind: "hermes-gateway"`, `start_time`, `hermes_home`, `gateway_state`, `platforms`, `session_store`, `updated_at`, `code_sha`, `code_version`, `parked_profiles`, `served_profiles`). |
| `bots/relay.py` & `apps/desktop/src/plugins/hermes-bots/relay.ts` (`test_bot_relay.py`, `relay.test.ts`) | `crates/nacson-gateway/src/bot_relay.rs` | `<root>/bot_relay/{roster.json, outbox/, claimed/, replies/, locks/}`, handle regex `^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`, `ROSTER_FRESH_SECONDS = 600` (`runtime_offline` fail-fast), `RELAY_ROSTER_INTERVAL_MS = 60_000`, `RELAY_DRAIN_INTERVAL_MS = 30_000`, `RELAY_PUSH_DEBOUNCE_MS = 250`, `RELAY_FOLLOW_UP_MIN_MS = 2_000`..`10_000`, `DEFAULT_ENVELOPE_TTL_SECONDS = 900` (`queued_expired`), `TURN_WAIT_SECONDS_FALLBACK = 120`, `TURN_ATTEMPT_TIMEOUT_SECONDS = 600`, `TURN_MAX_ATTEMPTS = 2`, `DESKTOP_DELIVER_SETTLEMENT_MARGIN_SECONDS = 180`, `STALE_AFTER_SECONDS = 21_600`, `drainRerun` monotone burst flag, and preserving prior peer rosters across transient poll failures. |
| `gateway/run_busy.py`, `gateway/platforms/base.py`, `gateway/session_identity.py` (`test_session_busy_controls.py`) | `crates/nacson-gateway/src/bot_runner.rs` | First-seam `RoutingIdentity` canonicalization (dropping unserved multiplexed profile routes with one `WARNING`, never routing to `agent:main`), plus two-guard inline bypass for `/stop`, `/new`, `/queue`, `/status`, `/approve`, `/deny` bypassing both adapter `_pending_messages` and runner busy queues. |
| `gateway/stream_consumer.py` (`test_stream_final_contract.py`) | `crates/nacson-gateway/src/streaming.rs` | Prefix-stable cumulative draft frames (`frame[n]` is strict string prefix of `frame[n+1]`), consumer-declared `finish(final_text)` carrying post-stream footers (`delivered_final_matches(final_text) == true`), `_interim_send = true` bypassing seal-interception at both egress doors, `edit_message` reconciliation over duplicate `send()`, and `HX017` `INFO+` log PII/secret redaction. |

---

### Task 1: `~/.hermes` Profile Loader (`SOUL.md`, `SKILL.md`) & Read-Only FTS5 `state.db` Importer

**Files:**

- Modify: `Cargo.toml`

- Create: `crates/nacson-gateway/Cargo.toml`

- Create: `crates/nacson-gateway/src/lib.rs`

- Create: `crates/nacson-gateway/src/hermes_home.rs`

**Interfaces:**

- Consumes: `nacson_core::StateStore`.

- Produces:
  - `HermesProfile { pub name: String, pub home_dir: PathBuf, pub soul_markdown: String, pub skill_paths: Vec<PathBuf>, pub handoff_at_tokens: u64 }`
  - `HermesHomeScanner::discover(root: &Path) -> Result<Vec<HermesProfile>, GatewayError>`
  - `import_legacy_hermes_fts5_readonly(legacy_db: &Path, target_store: &StateStore) -> Result<ImportStats, GatewayError>`
  - `ChannelTokenPresence` (boolean presence flags + opaque `SecretString` handles that redact `Debug`/`Display` so secrets never print in logs)

- [ ] **Step 1: Write failing tests for live `SOUL.md`/`SKILL.md` discovery, `SQLITE_OPEN_READ_ONLY` FTS5 import, and zero writes to legacy `state.db`**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn importer_populates_fts5_search_and_never_mutates_legacy_hermes_state_db() {
        let dir = tempdir().unwrap();
        let legacy_db = create_fixture_hermes_state_db(dir.path());
        let before_bytes = std::fs::read(&legacy_db).unwrap();

        let store = nacson_core::StateStore::open(&dir.path().join("nacson.db"), nacson_proto::EnvironmentId::local()).unwrap();
        let stats = import_legacy_hermes_fts5_readonly(&legacy_db, &store).unwrap();
        assert_eq!(stats.imported_memories, 2);
        assert_eq!(store.search_fts5_memories("OpenSSH tunnel").unwrap().len(), 1);
        assert_eq!(std::fs::read(&legacy_db).unwrap(), before_bytes);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway hermes_home`

Expected: FAIL.

- [ ] **Step 3: Implement `HermesHomeScanner` and `import_legacy_hermes_fts5_readonly` in `crates/nacson-gateway/src/hermes_home.rs`**

Open `legacy_db` with `OpenFlags::SQLITE_OPEN_READ_ONLY`, index imported session/memory rows by deterministic source row key for idempotent re-imports, read `SOUL.md` and `skills/**/SKILL.md` live from disk, and wrap `.env`/credential tokens in a `RedactedSecret` newtype.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway hermes_home`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-gateway
git commit -m "feat(gateway): add ~/.hermes profile loader and read-only FTS5 state.db importer"
```

---

### Task 2: Unmodified Hermes `host_rendezvous` Lock & `gateway.sock` Control Protocol

**Files:**

- Create: `crates/nacson-gateway/src/rendezvous.rs`

- Create: `crates/nacson-gateway/src/control_sock.rs`

- Modify: `crates/nacson-gateway/src/lib.rs`

**Interfaces:**

- Consumes: `HermesProfile`.

- Produces:
  - `HostRecord` (exact JSON camelCase keys matching `host_rendezvous.py`: `role`, `home`, `pid`, `createTime`, `startTime`, `bootEpoch`, `host`, `port`, `protocolVersion: 1`, `tokenFingerprint`, `profiles`, `updatedAt`)
  - `RendezvousOutcome`: `ClaimedPrimary(PrimaryLockGuard)`, `AttachedExistingOwner(HostRecord)`
  - `acquire_or_attach_host_gateway(lock_dir: &Path, home: &Path, port: u16) -> Result<RendezvousOutcome, GatewayError>`
  - `ControlSocketServer::bind_compatible(home: &Path, runtime_dir: Option<&Path>) -> Result<Self, GatewayError>` (`identify`, `status`, `resolve-profile`, `session-ticket`)

- [ ] **Step 1: Write failing tests for `> 100`-byte `sun_path` pointer fallback, one-line JSON close contract, and live-owner attach detection**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn long_hermes_home_writes_gateway_sock_path_pointer_and_closes_after_one_json_line() {
        let base = tempdir().unwrap();
        let deep_home = base.path().join("a".repeat(95));
        let xdg_run = base.path().join("run");
        std::fs::create_dir_all(&deep_home).unwrap();
        std::fs::create_dir_all(&xdg_run).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&xdg_run, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        let srv = ControlSocketServer::bind_compatible(&deep_home, Some(&xdg_run)).await.unwrap();
        let ptr = std::fs::read_to_string(deep_home.join("gateway.sock.path")).unwrap();
        assert!(ptr.trim().ends_with("control.sock"));

        let resp = query_control_verb(&deep_home, serde_json::json!({"verb": "identify", "version": 1})).await.unwrap();
        assert_eq!(resp["ok"], true);
        assert_eq!(resp["protocolVersion"], 1);
        srv.shutdown().await;
    }

    #[tokio::test]
    async fn control_socket_replays_100_percent_of_upstream_hermes_json_vectors_with_zero_diff_fingerprints() {
        // Loads frozen copy of apps/shared/src/node/control-socket.vectors.json (ticket:*, envelope:*, resolve:*, legacy:*)
        // and verifies single-newline framing, wildcard tokens ($TICKET, $INSTALL_SHA, $VERBS), SO_PEERCRED UID guard,
        // and 0 structural DiffFingerprints against live Python GatewayControlServer oracle.
        verify_all_upstream_control_socket_vectors_against_python_oracle().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway control_sock`

Expected: FAIL.

- [ ] **Step 3: Implement `rendezvous.rs` and `control_sock.rs`**

Match `_home_hash` (`sha256(normcase(resolve(home)))[..16]`), `100`-byte `sun_path` limit, `64 KiB` request / `512 KiB` response caps, one-request-per-connection shutdown, `flock` on `$XDG_STATE_HOME/hermes/gateway-locks`, and `/api/host/identity` probe (`2.0s` timeout) so an already-running Python `hermes gateway` returns `AttachedExistingOwner` with zero socket collision.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gateway
git commit -m "feat(gateway): match Hermes host_rendezvous lock and gateway.sock control protocol"
```

---

### Task 3: Headless Cross-Server `bot_relay` Router (`roster.sync`, `outbox.drain`, `deliver`, `reply`)

**Files:**

- Create: `crates/nacson-gateway/src/bot_relay.rs`

- Modify: `crates/nacson-gateway/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_ssh::EnvironmentCatalog`, `HostRecord`.

- Produces:
  - `RELAY_ROSTER_INTERVAL: Duration = Duration::from_secs(60)` (inside `ROSTER_FRESH_SECONDS = 600`)
  - `RELAY_PUSH_DEBOUNCE: Duration = Duration::from_millis(250)`
  - `BotRelayEnvelope` (`bot_relay/outbox/`, `claimed/`, `replies/`, `roster.json` atomic writers matching `bots/relay.py`)
  - `HeadlessBotRelayRouter::sync_and_drain_once(&self) -> Result<RelayStats, GatewayError>`

- [ ] **Step 1: Write failing cross-node `bot_relay` test proving bot DMs deliver across two hosts with zero GUI window open**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn headless_bot_relay_matches_python_relay_oracle_across_ttl_stale_roster_and_drain_rerun() {
        // Replays deterministic clock tapes through Python bots.relay and Rust HeadlessBotRelayRouter:
        // 1. Fresh roster (< 600s) cross-host delivery + reply wakeup with 0 GUI windows.
        // 2. Stale roster (> 600s) -> runtime_offline fail-fast refusal.
        // 3. Expired envelope (> 900s) -> queued_expired refusal.
        // 4. Mid-drain bot_relay.outbox.pending signal -> drainRerun immediate second pass.
        // 5. Transient peer fetch error never wipes cached peer roster (relay.test.ts invariant).
        verify_bot_relay_oracle_tapes_zero_diff_fingerprints().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway bot_relay`

Expected: FAIL.

- [ ] **Step 3: Implement `bot_relay.rs`**

Port the two Desktop relay loops (`bot_relay.roster.sync` every `60s` excluding each gateway's own local handles, plus `250ms`-debounced `bot_relay.outbox.pending` drain -> `bot_relay.deliver` -> `bot_relay.reply`) into `nacsond` so both Rust `nacsond` hosts and unmodified remote Python `hermes gateway` hosts exchange `message_agent` DMs 24/7 while `nacson-gpui` is closed.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway bot_relay`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gateway
git commit -m "feat(gateway): add headless cross-server bot_relay roster and outbox router"
```

---

### Task 4: `EditorSessionBridge` Loopback MCP Tools, `BotSession` Runner & Two-Guard Inline Control Bypass

**Files:**

- Create: `crates/nacson-gateway/src/bridge.rs`

- Create: `crates/nacson-gateway/src/bot_runner.rs`

- Modify: `crates/nacson-gateway/src/lib.rs`

**Interfaces:**

- Consumes: `nacson_core::StateStore`, `nacson_vcs_pty::{AgentProviderDriver, ReadOnlyCommandGuard, WorktreeManager}`, `nacson_ssh::EnvironmentCatalog`.

- Produces:
  - `EditorSessionBridge` exposing four internal MCP tools:
    - `session_spawn_worktree(environment_id, project_id, branch, agent_driver, prompt) -> Result<GlobalThreadRef, BridgeError>`
    - `session_send(thread_ref, message) -> Result<SeqCursor, BridgeError>`
    - `session_inspect(thread_ref) -> Result<BoundedThreadDigest, BridgeError>` (`<= 4 KiB` status + diff stats, zero raw log dumps)
    - `session_escalate_gate(thread_ref, question) -> Result<(), BridgeError>`
  - `InboundControlClassification`: `InlineBypass(ControlVerb)` (`/stop`, `/approve`, `/deny`, `/status`), `QueueOrRunPrompt`
  - `BotTurnRunner::handle_inbound(&self, thread_id: &ThreadId, text: &str) -> Result<InboundReceipt, GatewayError>`

- [ ] **Step 1: Write failing tests for `/approve` and `/stop` inline bypass during a blocked `BotSession` gate and `session_spawn_worktree` provenance wiring**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slash_approve_bypasses_both_busy_guards_while_bot_turn_waits_on_gate() {
        let runner = BotTurnRunner::new_with_blocked_gate_fixture().await;
        let receipt = runner.handle_inbound(&nacson_proto::ThreadId::from("bot-poteto"), "/approve").await.unwrap();
        assert_eq!(receipt, InboundReceipt::ExecutedInlineBypass(ControlVerb::Approve));
        assert!(!runner.is_gate_blocked("bot-poteto"));
    }

    #[tokio::test]
    async fn session_spawn_worktree_attaches_parent_provenance_and_bounded_inspect_digest() {
        verify_bridge_spawn_and_bounded_4kib_inspect().await;
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway bot_runner`

Expected: FAIL.

- [ ] **Step 3: Implement `bridge.rs` and `bot_runner.rs`**

Intercept `/stop`, `/approve`, `/deny`, and `/status` before both the adapter `_pending_messages` queue and the active-turn runner lock (matching `gateway/AGENTS.md` two-guard invariant), enforce `ReadOnlyCommandGuard` on direct `BotSession` shell calls, and wire the four `EditorSessionBridge` MCP tools over in-process/loopback JSON-RPC passed via `--mcp-config` to `AgentProviderDriver`.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gateway
git commit -m "feat(gateway): add EditorSessionBridge MCP tools and two-guard inline control bypass"
```

---

### Task 5: Prefix-Stable Streaming Contract & Pure-Rust Default Channels (`zeroclaw` Port)

**Files:**

- Create: `crates/nacson-gateway/src/streaming.rs`

- Create: `crates/nacson-gateway/src/channels.rs`

- Modify: `crates/nacson-gateway/src/lib.rs`

**Interfaces:**

- Consumes: `ChannelTokenPresence`, `BotTurnRunner`.

- Produces:
  - `DraftStreamTracker` enforcing the 4 Hermes streaming invariants:
    1. `push_draft(&mut self, next: &str) -> Result<Option<&str>, StreamContractError>` (rejects non-prefix frames without mutating code fences or appending cursors)
    2. `finish(&mut self, declared_final: String) -> FinalDeliveryPlan` (`EditExisting { message_id, text }` or `SendFresh { text }`)
    3. `InterimSendFlag` (`is_interim: true` bypasses seal interception)
    4. Reconciles beside sealed stream via `EditExisting`, never duplicate `SendFresh`
  - `DefaultChannelSupervisor::start_detected(tokens: &ChannelTokenPresence, runner: Arc<BotTurnRunner>) -> Result<Self, GatewayError>` (`Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, `HttpWebhooks`)

- [ ] **Step 1: Write failing mutation-checked tests for all four prefix-stable streaming invariants and zero-config token auto-activation**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draft_stream_tracker_rejects_non_prefix_ticks_keeps_interim_unsealed_and_reconciles_by_edit() {
        let mut tracker = DraftStreamTracker::new_stream_is_message(Some("msg-99".into()));
        assert!(tracker.push_draft("Hello").is_ok());
        assert!(tracker.push_draft("Hello```").is_ok());
        // Fence-closing rewrite that breaks prefix of next chunk must be rejected if non-prefix:
        assert!(tracker.push_draft("Helx").is_err());

        tracker.record_egress("progress note", true);
        assert!(!tracker.is_sealed());

        let plan = tracker.finish("Hello```rust\nfn main() {}\n```\nDone.".into());
        assert_eq!(plan, FinalDeliveryPlan::EditExisting {
            message_id: "msg-99".into(),
            text: "Hello```rust\nfn main() {}\n```\nDone.".into(),
        });
    }

    #[test]
    fn proptest_1000_single_stream_tapes_match_python_gateway_stream_consumer_and_redact_hx017_logs() {
        // Feeds 1,000 generated token tapes (multi-byte emoji/Hangul splits, code fences, interim commentary,
        // verifier footers, queued follow-ups, and canary secret tokens) identically into Python
        // GatewayStreamConsumer and Rust DraftStreamTracker; asserts 0 DiffFingerprints and 0 canary bytes in INFO+ logs.
        verify_1000_stream_tapes_against_python_stream_consumer_oracle();
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway streaming`

Expected: FAIL.

- [ ] **Step 3: Implement `streaming.rs` and `channels.rs`**

Implement `DraftStreamTracker`, redact all user chat content and identifiers from `INFO+` logs (`len(text)` and `sha256` chat-id prefix only, matching Hermes `HX017`), and activate pure-Rust `Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, and `HTTP Webhook` adapters automatically whenever their standard `~/.hermes` environment keys are present.

- [ ] **Step 4: Run test to verify it passes**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-gateway
git commit -m "feat(gateway): add prefix-stable DraftStreamTracker and pure-Rust default channel adapters"
```

---

### Task 6: Wire `nacson-gateway` into `nacsond` & `nacson-gpui` (`BotGroupRoom` Loop Guard + Remote `handoff_at_tokens` End-to-End)

**Files:**

- Modify: `crates/nacson-daemon/Cargo.toml`

- Modify: `crates/nacson-daemon/src/lib.rs`

- Modify: `crates/nacson-gpui/src/inspector.rs`

- Test: `crates/nacson-daemon/tests/hermes_bot_coordination.rs`

**Interfaces:**

- Consumes: `nacson_gateway::*`, `nacson_daemon::DaemonHandle`, `nacson_gpui::inspector::InspectorView`.

- Produces:
  - `GatewayStatusSnapshot { pub rendezvous_mode: String, pub control_socket_path: PathBuf, pub active_channels: Vec<String>, pub relayed_peers: usize }`
  - End-to-end `nacsond` startup mounting `nacson-gateway` (`~/.hermes` auto-discovery, `gateway.sock`, `/api/host/identity`, headless `bot_relay`, `EditorSessionBridge`, `BotGroupRoom` `max_consecutive_bot_turns = 4` loop guard, and cross-server `handoff_at_tokens` child-mail forwarding)

- [ ] **Step 1: Write failing end-to-end multi-node bot coordination test in `crates/nacson-daemon/tests/hermes_bot_coordination.rs`**

```rust
#[tokio::test]
async fn coordinator_bot_spawns_remote_worktree_survives_token_handoff_and_halts_group_room_ping_pong() {
    // 1. Boot zotDebian nacsond with fixture ~/.hermes (@poteto, @pr-bot) and debian-0 nacsond.
    // 2. @poteto calls session_spawn_worktree targeting debian-0; verify child enters Working quietly.
    // 3. Push @poteto past 120_000 tokens; verify @poteto #1 settles, @poteto #2 pins, and remote child WorkerDone delivers to @poteto #2.
    // 4. Post unmentioned prompt in #release-triage (routes deterministically to lead @poteto), then trigger mutual @poteto <-> @pr-bot mentions and assert loop guard halts at turn 4.
    verify_end_to_end_multi_server_hermes_orchestration().await;
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-daemon --test hermes_bot_coordination`

Expected: FAIL.

- [ ] **Step 3: Wire `GatewayRuntime` into `nacson-daemon` and `GatewayStatusSnapshot` into `nacson-gpui`**

Mount `/api/host/identity` (`Cache-Control: no-store`) and `bot_relay.*` RPCs on `nacsond`'s loopback router, expose `GatewayStatusSnapshot` in the pre-built catalog envelope for `nacson-gpui`'s `Hermes` inspector tab, and implement the end-to-end orchestration harness.

- [ ] **Step 4: Run entire workspace test suite and build both production binaries**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test --workspace && PATH="$HOME/.cargo/bin:$PATH" cargo build --bins`

Expected: PASS across all 8 crates (`nacson-proto`, `nacson-oracle`, `nacson-core`, `nacson-vcs-pty`, `nacson-ssh`, `nacson-gateway`, `nacson-daemon`, `nacson-gpui`), producing `nacsond` and `nacson` with zero warnings.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/nacson-daemon crates/nacson-gpui crates/nacson-gateway
git commit -m "feat(nac-son): integrate unmodified-Hermes gateway and cross-server Orca bot coordination"
```

---

### Task 7: Three-Loop Python-to-Rust Shadow-Oracle Verifier (`nacsond --shadow-hermes-oracle` & `scripts/verify-hermes-shadow-oracle.py`)

**Files:**

- Create: `crates/nacson-gateway/src/shadow_oracle.rs`

- Create: `scripts/verify-hermes-shadow-oracle.py`

- Modify: `crates/nacson-daemon/src/main.rs` (add `--shadow-hermes-oracle` and `--shadow-report`)

- Modify: `docs/superpowers/verification/regression-rules.md`

**Interfaces:**

- Consumes: `nacson_gateway::*`, `nacson_oracle::{DeterministicReplayEnv, DiffFingerprint, fingerprint_structural_diff}`, unmodified Python `/home/nacfson/.hermes/hermes-agent` (`gateway.control_socket`, `gateway.host_rendezvous`, `gateway.stream_consumer`, `gateway.session_identity`, `bots.relay`).

- Produces:
  - **Inner Sandbox Oracle Loop (`scripts/verify-hermes-shadow-oracle.py`)**: Bidirectional cross-language test harness in isolated temp `HERMES_HOME` and `HERMES_GATEWAY_LOCK_DIR` directories:
    1. Python `hermes_cli.gateway_client.private_control_query` + `HostRecord.from_json` against live Rust `nacsond`.
    2. Rust `nacson-gateway` client attaching (`AttachedExistingOwner`) to a live Python `GatewayControlServer`, then assuming primary ownership after Python exits.
    3. Cross-language `bot_relay` outbox -> Rust router -> Python reply waiter round-trip.
    4. Single-stream replay of synthetic + fuzzed turn tapes (Unicode/emoji/Hangul splits, JSON control-char escapes, `/approve` inline bypass) reporting only clustered `DiffFingerprint` hashes.
  - **Outer Live Shadow-Oracle Loop (`nacsond --shadow-hermes-oracle --shadow-report <jsonl>`)**: Read-only pre-cutover shadow tap running alongside live unmodified Python `hermes gateway`, replaying single-captured inputs and token streams in an isolated scratch sandbox with zero outbound channel sends, and gating primary cutover on `0` divergent `cluster_hash` records.
  - **Anti-Shortcut & Memory Loop Gate**: `--self-test` seeding 5 known bugs (tampered `oracle-manifest.blake3`, `protocolVersion` mismatch, non-prefix draft mutation, multi-byte UTF-8 boundary split corruption, and `601s` stale `roster.json`), asserting all 5 produce distinct `cluster_hash` failures, and verifying `git -C /home/nacfson/.hermes/hermes-agent status --porcelain` is clean.

- [ ] **Step 1: Write failing shadow-oracle single-stream replay and privacy-redaction tests in `crates/nacson-gateway/src/shadow_oracle.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shadow_oracle_replays_single_model_tape_against_python_hermes_with_zero_fingerprints_and_zero_raw_leaks() {
        let report = ShadowOracleRunner::run_isolated_corpus_against_python_hermes(
            std::path::Path::new("/home/nacfson/.hermes/hermes-agent"),
        ).await.unwrap();
        assert_eq!(report.total_divergent_clusters, 0, "clusters: {:?}", report.clusters);
        assert!(!report.serialized_log().contains("CANARY_PRIVATE_PROMPT"));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PATH="$HOME/.cargo/bin:$PATH" cargo test -p nacson-gateway shadow_oracle`

Expected: FAIL.

- [ ] **Step 3: Implement `shadow_oracle.rs`, `--shadow-hermes-oracle` CLI mode, and `scripts/verify-hermes-shadow-oracle.py`**

Isolate all Python oracle invocations via `HERMES_HOME=<tempdir>` and `HERMES_GATEWAY_LOCK_DIR=<tempdir>` so live `~/.hermes` state is never mutated, emit `DiffFingerprint` JSONL entries with zero raw user text, and seal frozen vectors with `scripts/verify-oracle-integrity.sh --seal`.

- [ ] **Step 4: Run 5-bug negative-control `--self-test`, full bidirectional Python-Rust oracle suite, and upstream cleanliness audit**

Run: `python3 scripts/verify-hermes-shadow-oracle.py --self-test && python3 scripts/verify-hermes-shadow-oracle.py && bash scripts/verify-oracle-integrity.sh --check && test -z "$(git -C /home/nacfson/.hermes/hermes-agent status --porcelain)"`

Expected: `SELF_TEST_CAUGHT_5_OF_5_SEEDED_BUGS`, `HERMES_SHADOW_DIFF_CLUSTERS=0`, `ORACLE_MANIFEST_OK`, and exit code `0` (upstream `hermes-agent` completely unmodified).

- [ ] **Step 5: Commit**

```bash
git add crates/nacson-gateway/src/shadow_oracle.rs crates/nacson-daemon/src/main.rs scripts/verify-hermes-shadow-oracle.py docs/superpowers/verification
git commit -m "test(gateway): add Anthropic-style three-loop Python shadow-oracle and structural fingerprint verifier"
```
