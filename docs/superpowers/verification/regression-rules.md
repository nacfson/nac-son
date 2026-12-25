# nac-son Verification Regression Rules

This ledger records permanent invariants protecting `nac-son` parity and wire contracts against behavioral drift.

## Frozen Oracle Manifest Discipline

- All sealed corpus vectors under `tests/oracle_corpus/` and this ledger are hash-pinned in `docs/superpowers/verification/oracle-manifest.blake3` using `blake3` digests.

- `bash scripts/verify-oracle-integrity.sh --seal` is append-only. It verifies every previously recorded entry still matches disk before appending newly discovered files.

- `bash scripts/verify-oracle-integrity.sh --check` fails non-zero on any modified, deleted, symlinked, or path-escaping manifest entry.

- `bash scripts/verify-oracle-integrity.sh --self-test` verifies in an isolated temporary directory that a 1-byte corpus mutation and a file deletion are rejected by both `--check` and `--seal`.

## Structural Diff Privacy Rules

- Differential checks emit `DiffFingerprint` records containing only `stage`, RFC 6901 `json_pointer`, type names, UTF-8 byte lengths, `first_diff_byte_offset`, and a `blake3` `cluster_hash`.

- Raw prompt contents, secrets, hostnames, usernames, and key paths must never appear in `DiffFingerprint` output or stdout.

## Wire and State Rules

- `ThreadSummary::new_bounded` clamps titles on valid UTF-8 char boundaries so `postcard` serialization fits within `MAX_SUMMARY_WIRE_BYTES` (`512` bytes) whenever non-title fields leave room.

- `ThreadSummary::to_bounded_postcard` rejects any summary whose encoded size exceeds `512` bytes rather than truncating silently on serialization.

- `Etag::from_hash_hex` normalizes values to `"blake3:<hex>"` without duplicating quotes or prefixes.

- `RpcError::EnvironmentOffline` fails fast on mutating writes to disconnected SSH environments instead of queuing hidden outboxes.

## Adding New Regression Entries

When a differential harness surfaces a new `cluster_hash`, add a permanent synthetic vector under `tests/oracle_corpus/`, run `bash scripts/verify-oracle-integrity.sh --seal`, and record the rule in a companion addendum or an explicitly reviewed manifest update.
