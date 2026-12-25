# nac-son Phase 1 SSH and `readconf` Regression Rules Addendum

Companion addendum to `docs/superpowers/verification/regression-rules.md` (left unmodified to preserve its sealed entry in `oracle-manifest.blake3`).

## OpenSSH `10.0p2` Differential Rules

- **Single-quoted backslash unescaping (`cluster_hash: ae823f1f79729695ecf97c1b71ef24b81691f72e5d435a6b7182d1db785505cc`):** OpenSSH `readconf` unescapes `\\`, `\"`, and `\'` inside single-quoted tokens identically to double-quoted tokens (for example, `IdentityFile '/tmp/0\\sub dir/a_key'` resolves to `/tmp/0\sub dir/a_key`). `split_ssh_config_tokens` treats `"` and `'` identically for escape sequences.

- **Case-sensitive `Host` pattern and negation matching (`cluster_hash: 9e5c095bd4fadf377b77f809472778f33f07f26b86510eafb5d6b6c73a7ba532`):** OpenSSH matches `Host` positive and `!negated` patterns case-sensitively (`Host skipcase` and `!SKIPCASE` do not cross-match across case), while lowercasing the resolved `hostname` output in `ssh -G`. `matches_host_list` passes `case_insensitive = false` to `wildcard_match`.

- **Relative `Include` base directory under `ssh -F`:** OpenSSH resolves relative `Include` globs against `~/.ssh/` even when `-F <temp_config>` is passed. Synthetic differential tests targeting `ssh -F` must use absolute `Include` paths, while `discover_ssh_hosts(&ssh_dir)` resolves relative globs against `ssh_dir`.

- **Tilde preservation and unquoted spaces in `IdentityFile`:** OpenSSH `ssh -G` emits literal `~/...` without expanding `$HOME`, and rejects unquoted spaces in `IdentityFile` with `keyword identityfile extra arguments at end of line` (exit `255`).

- **Single-argument directive trailing tokens (`readconf.c`):** OpenSSH rejects trailing unquoted arguments (`args.len() != 1`) on `HostName`, `User`, `Port`, and `IdentityFile` unconditionally during parsing, including inside ignored `Match` blocks or after an earlier duplicate directive in the same stanza. `parse_config_file` in `crates/nacson-ssh/src/ssh_config.rs` returns `Err(SshError::InvalidConfig(...))` without echoing raw config values.

- **Shadow `~/.ssh/config` redaction invariant:** `nacsond --shadow-ssh-config-check` must emit only `SHADOW_SSH_HOSTS_CHECKED=<n>`, `SHADOW_SSH_DIFF_CLUSTERS=<k>`, and fixed-schema `DiffFingerprint` metadata (`hash`, `stage`, `pointer`, `expected`, `actual`). Aliases, hostnames, usernames, IPs, ports, key paths, and `ssh` stderr must never appear in stdout, stderr, or JSON pointer keys.

- **Frozen vector enforcement:** Both `readconf` cluster hashes above are encoded permanently in `tests/oracle_corpus/t3code_ssh_vectors.json` under `config_readconf_single_quote_and_case_sensitivity`.

## Whole-Branch Hardening Rules

- **`.gitattributes` `filter.*` and global git config neutralization:** `ReadOnlyCommandGuard::run_read_only` clears `GIT_*`, sets `GIT_CONFIG_GLOBAL=/dev/null` and `GIT_ATTR_NOSYSTEM=1`, discovers configured `[filter "<name>"]` subsections in pure Rust via `gix::discover` (rejecting empty, non-UTF-8, or `\0`/`\n`/`\r`/`=` names), and prepends `-c filter.<name>.clean= -c filter.<name>.smudge= -c filter.<name>.process= -c filter.<name>.required=false` before the `git` subcommand so `git status` and `git diff` never execute repository-local filter commands.

- **`TimelinePage.history_etag` alignment:** `PrebuiltPayload::build_with_etag` binds a `TimelinePage` payload's `etag` directly to `page.history_etag` in both `nacson-core` and `nacson-daemon`'s remote history cache so `page.history_etag == payload.etag == summary.history_etag == HTTP ETag` and `If-None-Match: <page.history_etag>` returns HTTP `304 Not Modified`.

- **`subscribe_deltas` 1,000-event truncation signaling:** `sql::load_events_after` queries `limit + 1` rows descending and returns `(events, truncated)` with the newest `limit` events in ascending order. When `truncated` is `true`, `/api/events/ws` closes immediately with code `1013` and reason `replay_truncated:resync_required`, and Unix RPC `SubscribeDeltas` returns `RpcError::InvalidRequest` requiring resync instead of silently skipping missed events.

- **Non-ELF `codex.js` wrapper refusal:** `find_executable_in_path` skips empty and relative `PATH` entries, and `CodexAppServerDriver::spawn_turn` validates via `resolve_native_codex_binary_strict` that the resolved executable is a native ELF binary, rejecting non-ELF script wrappers such as `codex.js` with `ErrorKind::InvalidData` instead of spawning Node.js.
