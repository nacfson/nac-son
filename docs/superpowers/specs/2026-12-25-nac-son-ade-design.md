# nac-son Rust GPUI agentic development environment and bot coordination gateway design

## Intent and why

Daily agentic engineering currently splits across TypeScript and Electron tools (`t3code`, `orca`, Paseo, and Hermes Desktop) alongside a 149,918-line Python Hermes gateway. Electron wrappers consume high memory, cold-load screens slowly, and rely on TypeScript glue layers such as `paseo-hermes` that bridge separate thread and bot state machines. Meanwhile, upstream Hermes Desktop routes cross-server bot messages through an open Electron renderer window, so closing the desktop window severs cross-server bot coordination.

`nac-son` replaces those separate applications with one standalone, 100% Rust and GPUI system that you own end to end. Instead of inventing subsystems from zero, `nac-son` ports proven MIT and Apache-2.0 designs and pulls existing Rust crates:

- From `pingdotgg/t3code` (MIT), `nac-son` ports local CLI coding-agent execution, per-thread Git worktrees, turn-by-turn diff review, PTY terminals, one-click commit and pull-request actions, the beta thread shelf and window model, the OpenSSH `-L` remote environment manager (`packages/ssh`), server-to-server `PeerLinks` (`RemoteDelegation`), and the `staleWhileRevalidate` multi-server left sidebar, while omitting `T3 Connect`.

- From `stablyai/orca` (MIT), `nac-son` ports coordinator-bot fleet orchestration, parent provenance tracking, structured worker mail (`worker_done`, errors, and human decision gates), and token-threshold session rotation (`handoff_at_tokens`), merged directly into `t3code`'s thread model so bot sessions and coding threads are one unified domain object.

- From `NousResearch/hermes-agent` (MIT) and `zeroclaw-labs/zeroclaw` (MIT and Apache-2.0), `nac-son` embeds a Rust Hermes-compatible gateway inside its headless daemon. Both coding threads and coordinator bots execute through `t3code`'s Agent Client Protocol (`acp`) and `ProviderRegistry` architecture so you authenticate every agent credential directly through your own CLI providers without `nacsond` managing LLM API keys or OAuth token-refresh flows. Existing default gateway connectors remain built in with zero extra plugins, zero custom platform adapters, and zero detailed connector configuration UI, while one native internal editor connection layer lets bots coordinate `nac-son` threads across every SSH-connected server.

## Goals, non-goals, and anti-goals

### Goals

- Ship a standalone Rust workspace producing two primary binaries: the headless unified node daemon (`nacsond`) and the native GPU-rendered desktop client (`nacson-gpui`) built on standalone Apache-2.0 `gpui`.

- Unify `t3code` coding threads, `orca` coordinator-bot sessions, and multi-bot group rooms into one `Thread` state machine with shared project folders, a collapsed **Working** shelf that promotes finished or blocked threads, `@thread` and `@bot` cross-context references, and pop-out GPUI windows.

- Port `t3code`'s OpenSSH `-L` tunnel manager (`packages/ssh`), `.launch.lock` atomic remote binary bootstrap, `PeerLinks` server-to-server delegation, and `staleWhileRevalidate` connection catalog into local `nacsond` so `nacson-gpui` talks only to local `nacsond` over a local Unix socket while seeing every SSH server's threads and bots in one left sidebar.

- Embed a zero-config Rust Hermes-compatible gateway in `nacsond` that reads `~/.hermes` profiles (`default`, `poteto`, `pr-bot`), `SOUL.md`, `SKILL.md`, and SQLite FTS5 memory, keeps the default gateway connectors enabled without custom adapter plugins, and exposes a native editor session-coordination connection layer so bots spawn, inspect, and steer threads on any server connected to `nac-son`.

- Guarantee fast screen loads and bounded network traffic by pre-building immutable RAM snapshots with strong `blake3` `ETag` identifiers, separating cached historical windows from append-only live event deltas, and bounding every timeline and PTY collection.

- Route every closed-set classification, binary escalation check, speaker choice, and priority score through a pure probability-distribution `decision` engine without free-text LLM generation.

### Non-goals

- Building or bundling `T3 Connect` or any external cloud relay service. All remote links run over your own OpenSSH connections and direct `PeerLinks`.

- Building a full manual text-editing IDE with Language Server Protocol autocomplete, refactoring engines, or multi-user collaborative cursors. Manual edits happen through agents, quick diff hunk actions, embedded PTY editors, or external editors pointed at the thread's Git worktree.

- Embedding Chromium or Orca's browser Design Mode inside `nacson-gpui`.

- Building a detailed gateway connector configuration UI, third-party gateway plugin loader, or custom per-platform adapter framework inside `nac-son`.

- Managing LLM provider API keys, billing, or OAuth token-refresh state machines inside `nacsond`. Both `WorktreeAgent` threads and `BotSession` coordinator bots run over `t3code`'s ACP and `ProviderInstance` architecture where users authenticate their own CLI and ACP agent binaries directly on each host.

- `[Builder call]` Built-in cron routine schedulers, Kanban board watchers, and arbitrary host-shell tool execution inside coordinator `BotSession` turns in version 1. Coordinator bots focus strictly on chat, FTS5 memory, and delegating code or shell work to isolated `WorktreeAgent` threads.

- Shipping iOS, Android, or web-browser frontends in this project. `nacson-gpui` targets native desktop (Linux Wayland and X11 first, portable to macOS and Windows through `gpui`).

### Anti-goals

- Any TypeScript, Node.js, Bun, Electron, Chromium, or Python daemon process in `nac-son`'s runtime architecture.

- Linking GPL-3.0 crates from the `zed-industries/zed` editor monorepo (such as Zed's `crates/remote`), which would force GPL-3.0 copyleft onto `nac-son`. Only permissive Apache-2.0 and MIT crates (such as standalone `gpui`, `gpui-component`, `alacritty_terminal`, `gitoxide`, `portable-pty`, `agent-client-protocol`, and `zeroclaw` channel components) and clean Rust ports of MIT upstream logic are permitted.

- Splitting bot sessions and coding threads into separate state stores that require a two-way synchronization bridge.

- Auto-approving destructive tool executions or human decision gates without an explicit operator click.

- Using free-text chat LLM prompts or ad-hoc JSON prose parsing to make closed-set routing, speaker-selection, binary escalation, or priority-scoring decisions.

## Constraints

- **Language and UI runtime.** 100% Rust (stable 2024 edition) using standalone `gpui` (Apache-2.0) and `longbridge/gpui-component` (`gpui-kit`) for UI widgets, `alacritty_terminal` plus `portable-pty` for terminal emulation, `gitoxide` (`gix`) plus `git worktree` CLI fallback for worktree lifecycle and diff generation, and `agent-client-protocol` (`acp`) plus PTY drivers for local CLI coding agents (`Claude Code`, `Codex`, `Antigravity`, `OpenCode`, `Pi`).

- **Single local client socket.** `nacson-gpui` never dials SSH or remote hosts directly. It connects exclusively to the workstation's local `nacsond` over `~/.local/state/nacson/nacsond.sock` (mode `0600` inside a `0700` directory).

- **Zero open remote firewall ports for SSH hosts.** Remote `nacsond` binds strictly to `127.0.0.1:<port>` and its local Unix socket `~/.local/state/nacson/nacsond.sock`. Local `nacsond` reaches remote `nacsond` through OpenSSH `-L` loopback forwarding using existing `~/.ssh/config` identities and host keys.

- **Zero-config `~/.hermes` compatibility.** On any host where `~/.hermes` exists, `nacsond` loads bot profiles, `SOUL.md` personas, `SKILL.md` catalogs, `memories/*.md`, SQLite FTS5 session and memory stores, and default connector credentials without manual migration or extra adapter setup. `[Builder call]` `nacsond` treats legacy `~/.hermes/**/state.db` tables as a read-only import source into `nacsond`'s own canonical SQLite WAL (`~/.local/state/nacson/state.db`) while reading human-edited `SOUL.md` and `SKILL.md` files live from `~/.hermes`, never dual-writing session rows back into Python Hermes's `state.db`.

- **Probability-based structured decisions.** Closed-set judgments (`KindNoul` yes-or-no checks, `KindChoice` fixed option sets of 2 to 255 choices, and `KindScore` ordered 2 to 255 level scales) execute exclusively through `crates/nacson-decision`, porting `github.com/nacfson/decision` (`JevClient`, `LlmBackend`, `Cascade`, `MockBackend`) with validated `0.0..=1.0` `Probabilities` distributions summing to `1.0`, `ScoreKind` isolation, and zero generative prose calls when an action needs no drafted text.

- **Network-bounded serving and RAM snapshots.** Read-mostly payloads (`ConnectionCatalog`, sidebar `ThreadSummary` lists, settled diff snapshots, and historical transcript pages) are pre-built off the request path on state commits into immutable `Arc<PrebuiltPayload>` buffers (raw bytes, pre-compressed `zstd` and `gzip` bytes, and a `blake3` `ETag`) published via `ArcSwap`. Loopback and SSH-tunneled read routes support `If-None-Match` (`304 Not Modified`), `Cache-Control: public, no-cache`, and `Vary: Accept-Encoding`, while auth, pairing, and health probes enforce `Cache-Control: no-store`. Every public or wire collection enforces hard pagination or ring-buffer caps.

## Approaches considered

We evaluated three Rust architectures for placing the boundary between the Hermes-compatible bot gateway, the ADE thread and worktree engine, and the GPUI desktop window. We dropped forking the full GPL-3.0 `zed-industries/zed` editor monorepo early because `nac-son` targets `t3code` and `orca` agent-and-bot orchestration rather than a full LSP code editor, and avoiding GPL-3.0 keeps `nac-son` permissive.

### 1. Unified node daemon (`nacsond`) plus thin GPUI client via local daemon, selected

Every machine (your workstation `debian-0` and each SSH server such as `zotDebian`) runs one self-contained `nacsond` binary owning the unified `Thread` engine, Git worktrees, PTYs, CLI coding-agent runners, the `~/.hermes` bot gateway with its default connectors, and the native editor session-coordination layer. `nacson-gpui` connects only to local `nacsond` over a Unix socket; local `nacsond` injects and supervises remote `nacsond` instances over OpenSSH `-L` tunnels (`packages/ssh` port) while always-on servers can also hold direct `PeerLinks`.

- **Tradeoffs.** Requires defining one clean typed RPC and event-delta protocol between `nacsond` and `nacson-gpui` upfront. In return, bot sessions and coding threads share one in-memory state machine with zero sync bridge, `nacson-gpui` paints warm cached state from local `nacsond` RAM in milliseconds on launch, and closing the GPUI window leaves all local and remote coding agents, PTYs, and 24/7 bots running uninterrupted.

### 2. Independent gateway daemon and ADE daemon plus GPUI client

Splits the backend into two separate processes per machine: `nacson-gateway` for `~/.hermes` bots and outside connectors, and `nacson-ade` for `t3code` threads, worktrees, and PTYs, with `nacson-gpui` subscribing to both.

- **Tradeoffs.** Allows deploying a bot-only host without Git or PTY code and restarting one daemon independently. However, merging `t3code` **Working** shelf transitions, `@thread` references, human approval gates, and Orca `worker_done` mail across two independent processes forces a two-state synchronization bridge that recreates the complexity and race conditions of `paseo-hermes`.

### 3. Single-process GPUI monolith with thin remote SSH shims

Embeds GPUI, the `Thread` engine, and the bot gateway inside one desktop GUI process on the workstation, dialing thin stateless SSH command shims on remote servers for remote Git and PTY execution.

- **Tradeoffs.** Avoids local Unix-socket IPC on the primary desktop. However, the GUI process owns every bot connector and remote SSH socket, repeating the upstream Hermes Desktop limitation where closing or restarting the desktop window kills live bots, halts coordinator loops, and drops cross-server access.

## Architecture and decided design

```mermaid
flowchart LR
    subgraph Workstation["debian-0 workstation"]
        GPUI["nacson-gpui (GPUI + gpui-component + alacritty_terminal)"]
        LocalD["Local nacsond (Unified Thread + Bot Coordinator + Gateway + Cache)"]
        GPUI <-->|"Unix socket: RAM ETag snapshots + seq deltas"| LocalD
    end

    subgraph RemoteA["zotDebian (24/7 SSH server)"]
        RemoteDA["Injected nacsond (127.0.0.1 loopback + Unix socket)"]
        HermesA["~/.hermes profiles, SOUL.md, skills, default connectors"]
        HermesA --- RemoteDA
    end

    subgraph RemoteB["Build SSH server"]
        RemoteDB["Injected nacsond (Worktrees + ACP agents + PTYs)"]
    end

    LocalD <-->|"OpenSSH -L tunnel (ported from t3code packages/ssh)"| RemoteDA
    LocalD <-->|"OpenSSH -L tunnel"| RemoteDB
    RemoteDA <-->|"Direct PeerLinks delegation when workstation sleeps"| RemoteDB
```

### 1. Cargo workspace structure

The repository uses one Cargo workspace under `/home/nacfson/Projects/nac-son`:

- `crates/nacson-proto`: Wire types, `NodeId`, `EnvironmentId`, `ThreadId`, `RunId`, HTTP and WebSocket routes, `blake3` `ETag` envelopes, and append-only `SeqCursor` delta frames (`serde` plus `postcard` for local Unix-socket framing and JSON for loopback HTTP compatibility).

- `crates/nacson-decision`: Pure Rust port of `github.com/nacfson/decision` (`Backend`, `JevClient`, `LlmBackend`, `Cascade`, `MockBackend`, `KindNoul`, `KindChoice`, `KindScore`, `ScoreKind`, `ValidateClosedSet`, `ranked`, `above`, `margin`, `percent`, `confidence_percent`).

- `crates/nacson-core`: Unified `Thread` state machine merging `t3code` threads and `orca` bot coordination (shelf transitions, project grouping, `@thread` and `@bot` graph links, parent provenance, `WorkerMail` inbox, decision gates, `handoff_at_tokens` session rotation, and `ArcSwap<PrebuiltPayload>` snapshot builders).

- `crates/nacson-vcs-pty`: Git worktree lifecycle and turn-by-turn diff snapshots via `gitoxide` (`gix`) and `git`, Commit, Push, and pull-request execution (`gh` CLI and GitHub REST), `portable-pty` process supervisor with fixed-size ring buffers, and `t3code`-ported `ProviderRegistry` plus `agent-client-protocol` (`acp`) runner driving user-authenticated CLI and ACP Registry agents (`Claude Code`, `Codex`, `Antigravity`, `OpenCode`, `Pi`, and standard `acpRegistry` binaries). `[Builder call]` Start version 1 with the official `agent-client-protocol` Rust transport plus native stream adapters for `Claude Code` and `Codex` behind one `AgentProviderDriver` trait shared by both `WorktreeAgent` threads and `BotSession` coordinator turns.

- `crates/nacson-ssh`: Rust port of `pingdotgg/t3code`'s `packages/ssh` (`ssh -G` config parser, `.launch.lock` crash-safe remote bootstrapper, `ssh -L` tunnel supervisor, single-use pairing tokens, and post-sleep tunnel health probes) plus `PeerLinks` and `RemoteDelegation`. `[Builder call]` Before uploading a remote daemon binary, `nacson-ssh` probes `uname -sm` over SSH; when the remote host matches the local static `musl` target (`linux-x86_64`), it uploads `std::env::current_exe()` directly via atomic temp-file rename into `~/.cache/nacson/nacsond-<target>-<blake3>`, and for heterogeneous hosts (such as `linux-aarch64` ARM64 servers or `macos-aarch64`) it resolves pre-staged binaries from `~/.local/share/nacson/bin/` or an optional `NACSON_RELEASE_BASE_URL`.

- `crates/nacson-gateway`: Rust Hermes-compatible bot coordinator and messaging gateway. Loads `~/.hermes` profiles, `SOUL.md`, `SKILL.md`, and SQLite FTS5 memories (`rusqlite` bundled with FTS5), and executes `BotSession` turns through `nacson-vcs-pty`'s user-authenticated ACP `ProviderRegistry` rather than embedding direct LLM API or OAuth clients. Preserves Hermes's two-guard mid-run control path (`/stop`, `/approve`, `/deny`, `/status` inline bypass) and four prefix-stable streaming invariants. `[Builder call]` Bundles the pure-Rust default channel set from `zeroclaw-labs/zeroclaw` (`Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, and `HTTP Webhooks` for GitHub and Linear) activated automatically from existing `~/.hermes` channel tokens with zero connector settings UI, zero `~/.hermes/plugins` loader, and zero Node.js or Python sidecar processes, retiring external glue plugins such as `orca-executor`, `orca-status`, and `zed-work-inbox` in favor of the built-in `EditorSessionBridge` loopback MCP toolset.

- `crates/nacson-daemon` (`nacsond` binary): `tokio` and `axum` daemon wiring local Unix socket, `127.0.0.1` loopback listener, SQLite WAL event persistence, `staleWhileRevalidate` multi-server connection catalog, and background snapshot pre-computation.

- `crates/nacson-gpui` (`nacson` desktop binary): Pure `gpui` desktop application with left multi-server thread-and-bot sidebar, **Needs You** approval inbox, **Working** shelf, messenger and agent timeline pane, `gitoxide` side-by-side and unified diff viewer, `alacritty_terminal` PTY dock, one-click Commit, Push, and pull-request toolbar, and pop-out per-thread GPUI windows.

### 2. Unified `Thread` and bot-session coordination model

Instead of keeping bot chats in one subsystem and coding worktrees in another, every conversational or execution unit in `nacson-core` is a `Thread` scoped to `(EnvironmentId, ThreadId)`:

- **`ThreadKind` variants.**

  - `WorktreeAgent` binds to a repository `ProjectId`, an isolated Git worktree branch, an active `AgentProviderDriver` (switchable mid-thread), a PTY session pool, and turn-by-turn diff snapshots.

  - `BotSession` binds to a `~/.hermes` bot profile (`default`, `poteto`, `pr-bot`, or a custom profile) running over a user-authenticated ACP `ProviderInstance` as a persistent teammate and Orca-style session coordinator.

  - `BotGroupRoom` hosts a multi-bot discussion room with `@mention` speaker attribution, room approvals, and loop guards. When no explicit `@mention` selects the next responder, speaker turn selection uses `nacson-decision` (`KindChoice` over room participants) rather than a free-text router prompt.

- **Shared `t3code` beta shelf lifecycle.** Every `Thread` computes a deterministic `ShelfBucket`:

  - `Pinned` anchors threads at the top of the left sidebar for primary coordinator bots and user-pinned worktrees.

  - `ActiveNeedsAttention` holds threads awaiting human input, tool or plan approval, an `ask_question` answer, a failed run, or a newly completed result. Any thread entering this bucket rises immediately above collapsed shelves and increments the **Needs You** counter when blocked on a gate.

  - `Working` is a collapsed **Working** shelf holding threads with an active agent turn, running background command, or watched CI check.

  - `Snoozed` and `Settled` hold deferred, merged, or archived threads out of active view with zero live polling cost.

- **Merged `orca` session coordination and provenance.**

  - Every `Thread` carries optional `Provenance { parent_thread: GlobalThreadRef, trigger_source: TriggerSource, root_dispatch_id: DispatchId }`.

  - Bots coordinate sessions across any connected server through four built-in internal tools exposed by `EditorSessionBridge` over loopback MCP (no external plugin or adapter install needed): `session_spawn_worktree(environment_id, project_id, branch, agent_driver, prompt)`, `session_send(thread_ref, message)`, `session_inspect(thread_ref)` returning a bounded diff summary and latest status without raw log dumps, and `session_escalate_gate(thread_ref, question)`.

  - Child worker threads emit structured `WorkerMail` envelopes (`WorkerDone`, `WorkerFailed`, `DecisionGateRequested`) back to `Provenance.parent_thread`. Intermediate tool calls and streaming chunks inside a child worker update the **Working** shelf summary without waking the parent coordinator bot, avoiding Orca's coordinator context-bloat problem. Before waking a human from background bot mail when no explicit hard permission gate was raised, `nacson-decision` runs a `KindNoul` escalation check (`should_notify_operator`) and a `KindScore` urgency check without generating prose.

  - When a coordinator `BotSession` crosses `handoff_at_tokens` (`[Builder call]` default 120,000 tokens, configurable in `~/.hermes/config.yaml` or `nacson.toml`), `nacson-core` seals the old thread into `Settled`, creates a linked successor `BotSession` pre-seeded with structured active-child provenance and memory pointers, and re-pins the successor seamlessly.

- **Cross-thread `@` linking and pop-out GPUI windows.** Typing `@` in the composer resolves both coding threads (`@thread`) and bots (`@bot`) across every connected `EnvironmentId`. Selecting a linked thread attaches its current pre-built summary and diff digest. Any `Thread` row or header button opens a standalone `gpui::Window` bound to the same local `nacsond` subscription stream with its own diff and `alacritty_terminal` panes.

### 3. SSH multi-server catalog and zero-config Hermes gateway layer

- **Ported `t3code` OpenSSH `-L` supervision.** Local `nacsond` owns the encrypted connection catalog (`~/.config/nacson/environments.json`, mode `0600`). Adding an SSH server resolves `~/.ssh/config` via `ssh -G`, acquires the remote `.launch.lock` with stale-PID and dangling-symlink recovery, uploads a matching static `musl` `nacsond-<target>-<blake3>` binary to `~/.cache/nacson/` only when missing, pairs with a single-use 256-bit token, and supervises `ssh -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -n -N -L 127.0.0.1:<ephemeral>:127.0.0.1:<remote_port>`. System resume events mark tunnels unverified and probe readiness before replacing dead forwards.

- **Server-to-server `PeerLinks`.** Any two `nacsond` hosts (such as `zotDebian` and a remote build server) can pair directly using `t3code`'s `PeerLinks` token handshake over SSH or Tailscale (`127.0.0.1` tunnel or private tailnet IP). When `debian-0` is powered off, a 24/7 bot on `zotDebian` delegates and follows remote `WorktreeAgent` threads directly over that `PeerLink`. When `debian-0` reconnects, local `nacsond` catches up from each server's monotonic `SeqCursor`.

- **Hermes gateway compatibility without extra plugins or settings.** `nacson-gateway` sits directly inside `nacsond`. It reads `~/.hermes` directory layouts directly, preserves default connectors out of the box whenever their existing tokens are present in `~/.hermes`, and wires `EditorSessionBridge` internally to `nacson-core`. You never install a Hermes plugin, configure an editor webhook, or maintain bridge scripts. `[Builder call]` If an unmodified legacy Python `hermes gateway` already holds the host rendezvous lock (`gateway/host_rendezvous.py`) on a server during gradual rollout, `nacsond` detects the live owner PID and attaches to its local loopback RPC in client-bridge mode rather than fighting over external chat sockets. Once the legacy Python service stops, `nacsond` assumes primary gateway ownership seamlessly.

### 4. Network-bounded snapshot and delta protocol

To keep screen opens instantaneous and network egress minimal across local sockets and SSH tunnels:

1. **Pre-built immutable RAM snapshots.** Every state mutation in `nacsond` updates SQLite WAL and atomically publishes a new `Arc<PrebuiltPayload>` via `ArcSwap` containing pre-serialized `postcard` and JSON bytes, pre-compressed `zstd` (level 3) and `gzip` buffers, and a strong `blake3` `ETag`. HTTP and socket readers serve those immutable bytes in `O(1)` without locking the actor or running `serde_json::to_vec` on the read path.

2. **Summary-eager, body-lazy replication.** Local `nacsond` maintains a `staleWhileRevalidate` mirror of `ThreadSummary` rows (`<= 512 bytes` per thread, carrying title, `EnvironmentId`, `ProjectId`, `ShelfBucket`, unread and gate flags, provenance handle, and `history_etag`) for every connected server. Opening `nacson-gpui` reads one pre-built local catalog snapshot and renders the full multi-server left sidebar in a single frame before any remote round-trip.

3. **Split history and live delta cursor.** Opening or focusing a thread fetches its historical page once with `If-None-Match: "<history_etag>"` (`304 Not Modified` on cache hit) and subscribes to live append-only delta events (`seq > last_seen_seq`) plus credit-paced PTY chunks. Unchanged historical turns are never re-transmitted.

4. **Hard collection bounds.** Historical timeline responses paginate at `100` events per page (newest tail first). Diff file lists cap inline patch bodies at `256 KiB` per file with explicit on-click expansion for generated files. Background PTY scrollback uses a `1 MiB` ring buffer per terminal so noisy builds cannot spike daemon RSS or tunnel bandwidth.

## Project sizing and phased execution order

This design is a multi-crate software project best executed as three sequential sub-projects where each phase ends in a runnable, verifiable binary:

1. **Phase 1: Core `nacsond` engine, `nacson-decision`, and `t3code`-ported SSH multi-server runtime.** Build the Cargo workspace, unified `Thread` and `ShelfBucket` state machine, SQLite WAL and `ArcSwap<PrebuiltPayload>` snapshot store, `gitoxide` worktree and diff manager, `portable-pty` and `acp` CLI agent runner, and the Rust port of `t3code`'s `packages/ssh`, `PeerLinks`, and `staleWhileRevalidate` multi-environment catalog verified with integration tests across two loopback and SSH nodes.

2. **Phase 2: Native `nacson-gpui` desktop client.** Build the GPU desktop UI on `gpui`, `longbridge/gpui-component`, and `alacritty_terminal` connected strictly to local `nacsond`'s Unix socket, covering the multi-server project-grouped left sidebar, **Needs You** inbox, collapsed **Working** shelf, streaming timeline and approval cards, diff viewer, PTY dock, Commit, Push, and pull-request actions, `@thread` composer mentions, and pop-out thread windows.

3. **Phase 3: Embedded Rust Hermes gateway, `EditorSessionBridge`, and Orca bot coordinator.** Build `nacson-gateway` reading `~/.hermes` profiles, `SOUL.md`, `SKILL.md`, and FTS5 memory, driving `BotSession` turns over user-authenticated ACP `ProviderRegistry` instances, wiring the pure-Rust default connectors and legacy-owner attach guard, exposing `EditorSessionBridge` coordination tools (`session_spawn_worktree`, `session_send`, `session_inspect`, `session_escalate_gate`), and enabling `WorkerMail`, provenance badges, multi-bot group rooms, and `handoff_at_tokens` rotation end to end inside `nacson-gpui`.

## Left to the builder

- Exact `postcard` and HTTP route schemas inside `crates/nacson-proto`, provided they enforce the `ETag`, `304 Not Modified`, `zstd`/`gzip`, and pagination invariants above.

- Exact choice of permissive HTTP, WebSocket, and SQLite helper crates (`axum`, `tokio-tungstenite`, `rusqlite`, `arc-swap`, `zstd`, `flate2`, `blake3`) and internal actor channel topologies inside `nacsond`.

- Exact GPUI theme tokens, keyboard shortcut bindings (defaulting close to `t3code` and Zed conventions), and virtual-list row heights inside `nacson-gpui`.

- Incremental ordering of default outside-connector ports inside `crates/nacson-gateway` during Phase 3 (reusing `zeroclaw`'s permissive Rust channel implementations while keeping `~/.hermes` credential names unchanged).
