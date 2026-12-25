# nac-son

`nac-son` is a standalone Rust and GPUI agentic development environment for Linux. It supervises local and remote SSH `nacsond` daemons and renders unified coding worktrees and bot coordination threads in an `OpenCode Mono` and `IBM Plex` desktop interface without Node.js, Electron, TypeScript, or Python runtime daemons.

## Install on Debian or Ubuntu

Download `nacson_0.1.0_amd64.deb` from GitHub Releases and install the package with `apt`:

```bash
	curl -fLO https://github.com/nacfson/nac-son/releases/download/v0.1.0-alpha.1/nacson_0.1.0_amd64.deb
	sudo apt install ./nacson_0.1.0_amd64.deb
	sudo apt install -y fonts-ibm-plex
```

Open a Git repository and start the desktop client:

```bash
	cd /path/to/your/repo
	nacson
```

`nacson` starts `/usr/bin/nacsond` automatically on `~/.local/state/nacson/nacsond.sock` when the socket is not yet active. To keep `nacsond` active in the background after all desktop windows close, enable the user service:

```bash
	systemctl --user enable --now nacsond.service
```

## Build from source

Build the workspace with Cargo on Rust 2024 edition:

```bash
	cargo test --workspace
	cargo build --release -p nacson-daemon --bin nacsond
	cargo build --release -p nacson-gpui --bin nacson --features wayland,x11
```

To build a portable Debian `.deb` archive with a `GLIBC_2.31` symbol cap on `nacson` and a static `x86_64-unknown-linux-musl` `nacsond` binary, run `scripts/build-deb.sh`:

```bash
	bash scripts/build-deb.sh
```

`scripts/build-deb.sh` writes `dist/nacson_0.1.0_amd64.deb` and verifies the archive contents, ELF linkage, and symbol versions.

## Workspace crates

The Cargo workspace contains seven crates:

- `crates/nacson-proto` defines `postcard` and JSON wire types, `GlobalThreadRef` identifiers, `ShelfBucket` tags, and bounded `512`-byte `ThreadSummary` rows.

- `crates/nacson-oracle` implements `DeterministicReplayEnv`, privacy-preserving `DiffFingerprint` structural comparisons, and the append-only `blake3` oracle manifest checker.

- `crates/nacson-core` manages SQLite WAL persistence, deterministic shelf transitions, `handoff_at_tokens` thread rotation, and `ArcSwap<PrebuiltPayload>` pre-compressed snapshots.

- `crates/nacson-vcs-pty` provides `gitoxide` worktree inspection, pure-hunk `git apply --cached` staging, `1 MiB` credit-paced `portable-pty` ring buffers, and pure-Rust stdio drivers for `acp`, `claude`, and `codex app-server`.

- `crates/nacson-ssh` supervises OpenSSH port forwards, static `musl` daemon self-upload, single-use 256-bit `PeerLinks` pairing tokens, and fail-fast offline cache reads.

- `crates/nacson-daemon` serves local `nacsond.sock` Unix RPC streams, `ETag` conditional HTTP routes, and `--shadow-ssh-config-check` parity audits.

- `crates/nacson-gpui` renders the three-pane `OpenCode Mono` and `IBM Plex` desktop client, unified and side-by-side diffs, `alacritty_terminal` PTY dock, `@thread` and `@bot` mentions, `Ctrl+K` command palette, and pop-out thread windows.

## Run verification gates

Run the frozen oracle integrity check, the OpenSSH and `t3code` parity suite, and the GPUI event-tape and dependency-boundary suite:

```bash
	bash scripts/verify-oracle-integrity.sh --check
	bash scripts/verify-t3code-parity.sh --self-test
	bash scripts/verify-t3code-parity.sh
	bash scripts/verify-gpui-parity.sh --self-test
	bash scripts/verify-gpui-parity.sh
```

## License

Licensed under either MIT or Apache-2.0, at your option.
