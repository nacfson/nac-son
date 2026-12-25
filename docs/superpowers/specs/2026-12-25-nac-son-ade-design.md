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

- Execute every shelf promotion, multi-bot turn assignment, and human escalation gate through deterministic Rust state-machine rules with zero LLM classifier calls and zero API keys.

### Non-goals

- Building or bundling `T3 Connect` or any external cloud relay service. All remote links run over your own OpenSSH connections and direct `PeerLinks`.

- Building a full manual text-editing IDE with Language Server Protocol autocomplete, refactoring engines, or multi-user collaborative cursors. Manual edits happen through agents, quick diff hunk actions, embedded PTY editors, or external editors pointed at the thread's Git worktree.

- Embedding Chromium or Orca's browser Design Mode inside `nacson-gpui`.

- Building a detailed gateway connector configuration UI, third-party gateway plugin loader, or custom per-platform adapter framework inside `nac-son`.

- Managing LLM provider API keys, billing, or OAuth token-refresh state machines inside `nacsond`. Both `WorktreeAgent` threads and `BotSession` coordinator bots run over `t3code`'s ACP and `ProviderInstance` architecture where users authenticate their own CLI and ACP agent binaries directly on each host.

- Built-in cron routine schedulers, Kanban board watchers, and mutating host-shell commands inside coordinator `BotSession` turns in version 1. Coordinator bots run an explicit allowlist of read-only host and repository inspection commands such as `gh`, `git log`, `git status`, `git diff`, and `rg`, while delegating every file edit, build, and mutating command to isolated `WorktreeAgent` threads.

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

- **Unmodified `~/.hermes` and `hermes gateway` wire compatibility.** `nac-son` requires zero edits to upstream `hermes-agent` source code. On any host where `~/.hermes` exists, `nacsond` reads bot profiles, `SOUL.md` personas, `SKILL.md` catalogs, `memories/*.md`, and default connector credentials directly, and imports legacy `~/.hermes/**/state.db` tables read-only into `~/.local/state/nacson/state.db` without dual-writing session rows back into Python's `state.db`. `crates/nacson-gateway` implements upstream Hermes's host-rendezvous lock and `HostRecord` under `$XDG_STATE_HOME/hermes/gateway-locks`, the version 1 single-line JSON control socket at `$HERMES_HOME/gateway.sock`, `gateway_state.json`, and the `bot_relay` cross-connection envelope contract so `nacsond` both interoperates with live unmodified `hermes gateway` processes and replaces Python `hermes gateway` on a host as a drop-in protocol match.

- **Deterministic zero-classifier routing.** Every closed-set transition in `nacson-core`, including `ShelfBucket` promotion, `BotGroupRoom` speaker selection (`@bot` mention first, room lead bot fallback), and `WorkerMail` operator alerts, executes as a pure deterministic Rust function with zero external decision API keys and zero free-text LLM router prompts.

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

- `crates/nacson-core`: Unified `Thread` state machine merging `t3code` threads and `orca` bot coordination (shelf transitions, project grouping, `@thread` and `@bot` graph links, parent provenance, `WorkerMail` inbox, decision gates, `handoff_at_tokens` session rotation, and `ArcSwap<PrebuiltPayload>` snapshot builders).

- `crates/nacson-vcs-pty`: Git worktree lifecycle and turn-by-turn diff snapshots via `gitoxide` (`gix`) and `git`, Commit, Push, and pull-request execution (`gh` CLI and GitHub REST), `portable-pty` process supervisor with fixed-size ring buffers, and `t3code`-ported `ProviderRegistry` behind one `AgentProviderDriver` trait shared by `WorktreeAgent` threads and `BotSession` coordinator turns. Version 1 ships three pure-Rust stdio drivers so zero Node.js wrapper processes ever run: the official `agent-client-protocol` (`acp`) stdio transport for `agy acp`, `opencode acp`, and binary ACP Registry agents, a native `claude` `stream-json` NDJSON stdio driver, and a native `codex app-server` JSON-RPC stdio driver.

- `crates/nacson-ssh`: Rust port of `pingdotgg/t3code`'s `packages/ssh` (`ssh -G` config parser, `.launch.lock` crash-safe remote bootstrapper, `ssh -L` tunnel supervisor, single-use pairing tokens, and post-sleep tunnel health probes) plus `PeerLinks` and `RemoteDelegation`. Phase 1 scopes remote SSH binary bootstrap to `linux-x86_64`, probing `uname -sm` over SSH and atomically self-uploading the static `musl` `std::env::current_exe()` binary via temp-file rename into `~/.cache/nacson/nacsond-linux-x86_64-<blake3>`.

- `crates/nacson-gateway`: Rust Hermes-compatible bot coordinator and messaging gateway. Loads `~/.hermes` profiles, `SOUL.md`, `SKILL.md`, and SQLite FTS5 memories (`rusqlite` bundled with FTS5), and executes `BotSession` turns through `nacson-vcs-pty`'s user-authenticated `AgentProviderDriver` instances rather than embedding direct LLM API or OAuth clients. Implements upstream Hermes's exact `host_rendezvous.py` lock and `HostRecord` under `$XDG_STATE_HOME/hermes/gateway-locks`, `control_socket.py` version 1 single-line JSON verbs over `$HERMES_HOME/gateway.sock`, `gateway_state.json`, headless cross-connection `bot_relay` envelope routing, two-guard mid-run control bypass (`/stop`, `/approve`, `/deny`, `/status`), and four prefix-stable streaming invariants without modifying upstream `hermes-agent` code. Bundles the pure-Rust default channel set from `zeroclaw-labs/zeroclaw` (`Discord`, `Telegram`, `Slack`, `Matrix`, `Email`, and `HTTP Webhooks` for GitHub and Linear) activated automatically from existing `~/.hermes` channel tokens with zero connector settings UI, zero `~/.hermes/plugins` loader, and zero Node.js or Python sidecar processes, retiring external glue plugins in favor of the built-in `EditorSessionBridge` loopback MCP toolset.

- `crates/nacson-daemon` (`nacsond` binary): `tokio` and `axum` daemon wiring local Unix socket, `127.0.0.1` loopback listener, SQLite WAL event persistence, `staleWhileRevalidate` multi-server connection catalog, fail-fast offline SSH write guards, and background snapshot pre-computation.

- `crates/nacson-gpui` (`nacson` desktop binary): Pure `gpui` desktop application styled with the `OpenCode Mono` (`opencode.ai/DESIGN.md`) design system and host-installed `IBM Plex` typeface series (`IBM Plex Mono`, `IBM Plex Sans`, `IBM Plex Sans KR`, and `IBM Plex Serif`), rendering the multi-server thread-and-bot sidebar, **Needs You** approval inbox, collapsed **Working** shelf, messenger and agent timeline pane, `gitoxide` side-by-side and unified diff viewer, `alacritty_terminal` PTY dock, one-click Commit, Push, and pull-request toolbar, `Ctrl+K` command palette, and pop-out per-thread GPUI windows.

- `crates/nacson-oracle`: Test-only differential verification crate implementing deterministic single-stream replay clocks, privacy-preserving structural diff fingerprinting, frozen oracle manifest checks, and `proptest` stream generators across `t3code` and `hermes-agent` parity suites.

### 2. Unified `Thread` and bot-session coordination model

Instead of keeping bot chats in one subsystem and coding worktrees in another, every conversational or execution unit in `nacson-core` is a `Thread` scoped to `(EnvironmentId, ThreadId)`:

- **`ThreadKind` variants.**

  - `WorktreeAgent` binds to a repository `ProjectId`, an isolated Git worktree branch, an active `AgentProviderDriver` (switchable mid-thread), a PTY session pool, and turn-by-turn diff snapshots.

  - `BotSession` binds to a `~/.hermes` bot profile (`default`, `poteto`, `pr-bot`, or a custom profile) running over a user-authenticated `AgentProviderDriver` instance as a persistent teammate and Orca-style session coordinator. Coordinator turns permit an explicit allowlist of read-only host and repository inspection commands (`gh`, `git log`, `git status`, `git diff`, `rg`) while requiring `EditorSessionBridge` worktree delegation for any file edit, build, or mutating command.

  - `BotGroupRoom` hosts a multi-bot discussion room with `@mention` speaker attribution, room approvals, and loop guards. When no explicit `@mention` selects the next responder, speaker turn selection routes deterministically to the room's designated lead bot with zero LLM router calls.

- **Shared `t3code` beta shelf lifecycle.** Every `Thread` computes a deterministic `ShelfBucket`:

  - `Pinned` anchors threads at the top of the left sidebar for primary coordinator bots and user-pinned worktrees.

  - `ActiveNeedsAttention` holds threads awaiting human input, tool or plan approval, an `ask_question` answer, a failed run, or a newly completed result. Any thread entering this bucket rises immediately above collapsed shelves and increments the **Needs You** counter when blocked on a gate.

  - `Working` is a collapsed **Working** shelf holding threads with an active agent turn, running background command, or watched CI check.

  - `Snoozed` and `Settled` hold deferred, merged, or archived threads out of active view with zero live polling cost.

- **Merged `orca` session coordination and provenance.**

  - Every `Thread` carries optional `Provenance { parent_thread: GlobalThreadRef, trigger_source: TriggerSource, root_dispatch_id: DispatchId }`.

  - Bots coordinate sessions across any connected server through four built-in internal tools exposed by `EditorSessionBridge` over loopback MCP (no external plugin or adapter install needed): `session_spawn_worktree(environment_id, project_id, branch, agent_driver, prompt)`, `session_send(thread_ref, message)`, `session_inspect(thread_ref)` returning a bounded diff summary and latest status without raw log dumps, and `session_escalate_gate(thread_ref, question)`.

  - Child worker threads emit structured `WorkerMail` envelopes (`WorkerDone`, `WorkerFailed`, `DecisionGateRequested`) back to `Provenance.parent_thread`. Intermediate tool calls and streaming chunks inside a child worker update the **Working** shelf summary without waking the parent coordinator bot, avoiding Orca's coordinator context-bloat problem. Explicit `DecisionGateRequested`, `WorkerFailed`, and root `WorkerDone` envelopes promote deterministically to `ActiveNeedsAttention` with zero classifier model calls, while intermediate child updates stay quietly inside the **Working** shelf.

  - When a coordinator `BotSession` crosses `handoff_at_tokens` (`[Builder call]` default 120,000 tokens, configurable in `~/.hermes/config.yaml` or `nacson.toml`), `nacson-core` seals the old thread into `Settled`, creates a linked successor `BotSession` pre-seeded with structured active-child provenance and memory pointers, and re-pins the successor seamlessly.

- **Cross-thread `@` linking and pop-out GPUI windows.** Typing `@` in the composer resolves both coding threads (`@thread`) and bots (`@bot`) across every connected `EnvironmentId`. Selecting a linked thread attaches its current pre-built summary and diff digest. Any `Thread` row or header button opens a standalone `gpui::Window` bound to the same local `nacsond` subscription stream with its own diff and `alacritty_terminal` panes.

### 3. SSH multi-server catalog and zero-config Hermes gateway layer

- **Ported `t3code` OpenSSH `-L` supervision and fail-fast offline reads.** Local `nacsond` owns the encrypted connection catalog (`~/.config/nacson/environments.json`, mode `0600`). Adding a `linux-x86_64` SSH server in Phase 1 resolves `~/.ssh/config` via `ssh -G`, acquires the remote `.launch.lock` with stale-PID and dangling-symlink recovery, uploads `std::env::current_exe()` as a static `musl` `nacsond-linux-x86_64-<blake3>` binary to `~/.cache/nacson/` only when missing, pairs with a single-use 256-bit token, and supervises `ssh -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -n -N -L 127.0.0.1:<ephemeral>:127.0.0.1:<remote_port>`. System resume events mark tunnels unverified and probe readiness before replacing dead forwards. Each host's `nacsond` remains the sole SQLite writer for its own threads. While a remote SSH tunnel is disconnected, local `nacsond` serves cached `ThreadSummary` rows and `ETag`-cached transcript pages read-only in `nacson-gpui` and fails fast on write actions without queuing an offline outbox.

- **Server-to-server `PeerLinks`.** Any two `nacsond` hosts (such as `zotDebian` and a remote build server) can pair directly using `t3code`'s `PeerLinks` token handshake over SSH or Tailscale (`127.0.0.1` tunnel or private tailnet IP). When `debian-0` is powered off, a 24/7 bot on `zotDebian` delegates and follows remote `WorktreeAgent` threads directly over that `PeerLink`. When `debian-0` reconnects, local `nacsond` catches up from each server's monotonic `SeqCursor`.

- **Unmodified Hermes gateway protocol match without extra plugins or settings.** `nacson-gateway` sits directly inside `nacsond`, reads `~/.hermes` directory layouts directly, activates built-in pure-Rust connectors whenever their existing tokens are present in `~/.hermes`, and wires `EditorSessionBridge` internally to `nacson-core`. You never modify upstream `hermes-agent` source code, install a Hermes plugin, configure an editor webhook, or maintain bridge scripts. By matching `gateway/host_rendezvous.py` (`$XDG_STATE_HOME/hermes/gateway-locks` and `/api/host/identity`), `gateway/control_socket.py` (`$HERMES_HOME/gateway.sock` single-line JSON verbs `identify`, `status`, `resolve-profile`, `session-ticket`), `gateway_state.json`, and `bots/relay.py` (`bot_relay.roster.sync`, `bot_relay.outbox.drain`, `bot_relay.deliver`, `bot_relay.reply`), `nacsond` attaches natively when an unmodified Python `hermes gateway` already holds the host lock and serves that identical wire contract in Rust when `nacsond` owns the host.

### 4. Network-bounded snapshot and delta protocol

To keep screen opens instantaneous and network egress minimal across local sockets and SSH tunnels:

1. **Pre-built immutable RAM snapshots.** Every state mutation in `nacsond` updates SQLite WAL and atomically publishes a new `Arc<PrebuiltPayload>` via `ArcSwap` containing pre-serialized `postcard` and JSON bytes, pre-compressed `zstd` (level 3) and `gzip` buffers, and a strong `blake3` `ETag`. HTTP and socket readers serve those immutable bytes in `O(1)` without locking the actor or running `serde_json::to_vec` on the read path.

2. **Summary-eager, body-lazy replication.** Local `nacsond` maintains a `staleWhileRevalidate` mirror of `ThreadSummary` rows (`<= 512 bytes` per thread, carrying title, `EnvironmentId`, `ProjectId`, `ShelfBucket`, unread and gate flags, provenance handle, and `history_etag`) for every connected server. Opening `nacson-gpui` reads one pre-built local catalog snapshot and renders the full multi-server left sidebar in a single frame before any remote round-trip.

3. **Split history and live delta cursor.** Opening or focusing a thread fetches its historical page once with `If-None-Match: "<history_etag>"` (`304 Not Modified` on cache hit) and subscribes to live append-only delta events (`seq > last_seen_seq`) plus credit-paced PTY chunks. Unchanged historical turns are never re-transmitted.

4. **Hard collection bounds.** Historical timeline responses paginate at `100` events per page (newest tail first). Diff file lists cap inline patch bodies at `256 KiB` per file with explicit on-click expansion for generated files. Background PTY scrollback uses a `1 MiB` ring buffer per terminal so noisy builds cannot spike daemon RSS or tunnel bandwidth.

### 5. Desktop UI design system (`OpenCode Mono` and `IBM Plex` series)

`crates/nacson-gpui` implements a compiled `gpui::Theme` grounded in the `opencode.ai/DESIGN.md` specification from `VoltAgent/awesome-design-md` paired with the host-installed `IBM Plex` typeface series:

- **Surface ladders and hairline geometry.** The default light paper polarity steps from `#fdfcfc` canvas through `#f8f7f7` sidebar, `#f1eeee` cards, and `#e7e3e3` active rows, framed by `1px` hairlines in `rgba(15, 0, 0, 0.14)` and `#646262` strong focus borders with `#201d1d` charcoal ink and `#201d1d` primary actions. The companion dark terminal polarity derives from `opencode.ai/DESIGN.md` `surface-dark` tokens using `#161414` canvas, `#201d1d` sidebar, `#282424` cards, `#302c2c` active rows, `rgba(253, 252, 252, 0.12)` hairlines, and `#fdfcfc` ink. Pane and card boundaries use `1px` hairlines, `4px` industrial corner radii, zero drop shadows, zero atmospheric gradients, and restrained semantic accents with `#007aff` info, `#188634` and `#30d158` success, `#b86e00` and `#ff9f0a` warning, and `#d70015` and `#ff453a` danger.

- **`IBM Plex` typeface hierarchy.** Every UI chrome label, sidebar row, badge, button, tabular metric (`tabular-nums`), `gitoxide` diff line, and `alacritty_terminal` PTY grid cell renders in `IBM Plex Mono` with `IBM Plex Sans KR` CJK fallback at a `12px` minimum floor. Rendered Markdown narrative prose in timeline cards uses `IBM Plex Sans` with `IBM Plex Sans KR` fallback, while specification and `SOUL.md` blockquote callouts use `IBM Plex Serif`, alongside a one-click preference to lock 100% of surfaces to `IBM Plex Mono`.

- **Workspace chrome.** `[Builder call]` The main window opens in a seamless edge-to-edge three-pane split containing the multi-server sidebar, the active `Thread` timeline and `@` composer, and the tabbed `gitoxide` diff, `alacritty_terminal` PTY, and Hermes status inspector, toggleable to a two-pane focused view alongside a `Ctrl+K` command palette and per-thread pop-out `gpui::Window` instances.

### 6. Migration verification architecture

Porting `t3code` TypeScript subsystems and `hermes-agent` Python gateway subsystems into Rust relies on five verification controls adapted from Anthropic's Python-to-Rust Messages API migration so passing unit tests never hide production behavioral drift:

- **Frozen upstream reference oracles.** Unmodified local Python `hermes-agent` modules under `/home/nacfson/.hermes/hermes-agent` and pinned `pingdotgg/t3code` commit `1c9f390` vectors act as external reference oracles. Oracle harnesses and corpus vectors are hash-pinned in `docs/superpowers/verification/oracle-manifest.blake3` and checked before and after every implementation task so coding agents cannot weaken assertions to pass checks.

- **Single-stream deterministic replay.** Because live LLM turns, wall clocks, PIDs, and sockets are nondeterministic, differential harnesses capture one input and model-output event tape under deterministic `Clock` and `IdSeed` traits and replay that identical byte stream simultaneously through the upstream oracle and the Rust candidate.

- **Privacy-preserving structural diff fingerprinting.** Diff harnesses never write raw user prompts, chat messages, `~/.ssh` host details, or `~/.hermes/.env` secrets to disk or stdout. Divergences emit only structural `DiffFingerprint` records carrying stage name, JSON pointer path, value types, UTF-8 byte lengths, first divergent byte offset, and a `blake3` `cluster_hash` grouping failures by root cause.

- **Shadow-oracle pre-cutover execution.** `nacsond` provides read-only `--shadow-ssh-config-check` and `--shadow-hermes-oracle` verification modes that replay local `~/.ssh/config` discovery, `~/.hermes/state.db` queries, `gateway.sock` control frames, `StreamConsumer` draft ticks, and `bot_relay` envelopes against the legacy oracle in an isolated scratch directory with zero outbound sends, gating primary cutover on zero divergent `cluster_hash` entries.

- **Adversarial fuzzing and persistent regression ledger.** `proptest` suites fuzz multi-byte UTF-8, emoji, and Korean Hangul chunk boundaries, JSON control-character escapes, and OpenSSH quoting edge cases absent from static fixtures. Every discovered `cluster_hash` adds a permanent synthetic vector to `tests/oracle_corpus/` and an entry in `docs/superpowers/verification/regression-rules.md`, while reviewers reject input-specific workarounds.

## Project sizing and phased execution order

This design is a multi-crate software project best executed as three sequential sub-projects where each phase ends in a runnable, verifiable binary:

1. **Phase 1: Core `nacsond` engine, zero-Node CLI drivers, and `linux-x86_64` SSH multi-server runtime.** Build the Cargo workspace, unified `Thread` and deterministic `ShelfBucket` state machine, SQLite WAL and `ArcSwap<PrebuiltPayload>` snapshot store, `gitoxide` worktree and diff manager, `portable-pty` plus pure-Rust `acp`, `claude` `stream-json`, and `codex app-server` drivers, and the Rust port of `t3code`'s `packages/ssh` (`linux-x86_64` self-upload), fail-fast offline reads, `PeerLinks`, and `staleWhileRevalidate` multi-environment catalog verified across two loopback and SSH nodes.

2. **Phase 2: Native `nacson-gpui` desktop client (`OpenCode Mono` + `IBM Plex`).** Build the GPU desktop UI on `gpui`, `longbridge/gpui-component`, and `alacritty_terminal` using the `OpenCode Mono` token ladder and `IBM Plex` typeface series over local `nacsond.sock`, covering the multi-server project-grouped left sidebar, **Needs You** inbox, collapsed **Working** shelf, streaming timeline and approval gates, unified and side-by-side diff viewer, PTY dock, Commit, Push, and pull-request actions, `@thread` and `@bot` composer mentions, `Ctrl+K` palette, and pop-out thread windows.

3. **Phase 3: Unmodified-Hermes-compatible Rust gateway, `EditorSessionBridge`, and Orca bot coordinator.** Build `nacson-gateway` matching `host_rendezvous.py`, `gateway.sock` single-line JSON control verbs, `gateway_state.json`, and headless `bot_relay` routing while loading `~/.hermes` profiles, `SOUL.md`, `SKILL.md`, and read-only imported FTS5 memory, driving `BotSession` turns with allowlisted read-only host inspection over user-authenticated `AgentProviderDriver` instances, wiring pure-Rust `zeroclaw` default channels, exposing `EditorSessionBridge` coordination tools (`session_spawn_worktree`, `session_send`, `session_inspect`, `session_escalate_gate`), and enabling `WorkerMail`, provenance badges, `BotGroupRoom`, and `handoff_at_tokens` rotation end to end inside `nacson-gpui`.

## Left to the builder

- Exact `postcard` and HTTP route schemas inside `crates/nacson-proto`, provided they enforce the `ETag`, `304 Not Modified`, `zstd` and `gzip`, and pagination invariants above.

- Exact choice of permissive HTTP, WebSocket, and SQLite helper crates (`axum`, `tokio-tungstenite`, `rusqlite`, `arc-swap`, `zstd`, `flate2`, `blake3`) and internal actor channel topologies inside `nacsond`.

- Exact keyboard shortcut bindings (defaulting close to `t3code` and Zed conventions with `Ctrl+K` command palette) and virtual-list row heights inside `nacson-gpui` within the locked `OpenCode Mono` and `IBM Plex` design tokens above.

- Incremental ordering of default outside-connector ports inside `crates/nacson-gateway` during Phase 3 (reusing `zeroclaw`'s permissive Rust channel implementations while keeping `~/.hermes` credential names unchanged).
