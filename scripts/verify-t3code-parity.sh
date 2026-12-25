#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${REPO_ROOT}/Cargo.toml"

usage() {
    echo "usage: $0 [--self-test]" >&2
    exit 2
}

if [[ $# -gt 1 ]]; then
    usage
fi

if [[ $# -eq 1 ]]; then
    if [[ "$1" != "--self-test" ]]; then
        usage
    fi
    bash "${REPO_ROOT}/scripts/verify-oracle-integrity.sh" --self-test
    cargo test --manifest-path "${MANIFEST}" -p nacson-ssh --test t3code_parity_vectors \
        seeded_negative_controls -- --exact --nocapture
    echo "SELF_TEST_CAUGHT_4_OF_4_SEEDED_BUGS"
    exit 0
fi

bash "${REPO_ROOT}/scripts/verify-oracle-integrity.sh" --check
cargo test --manifest-path "${MANIFEST}" -p nacson-ssh --test t3code_parity_vectors
cargo run --quiet --manifest-path "${MANIFEST}" -p nacson-daemon --bin nacsond -- --shadow-ssh-config-check
cargo zigbuild --manifest-path "${MANIFEST}" -p nacson-daemon --bin nacsond --target x86_64-unknown-linux-musl

MUSL_BIN="${REPO_ROOT}/target/x86_64-unknown-linux-musl/debug/nacsond"
FILE_INFO="$(file "${MUSL_BIN}")"
echo "${FILE_INFO}"
if [[ "${FILE_INFO}" != *"ELF 64-bit"* ]] || [[ "${FILE_INFO}" != *"x86-64"* ]] \
    || { [[ "${FILE_INFO}" != *"statically linked"* ]] && [[ "${FILE_INFO}" != *"static-pie linked"* ]]; }; then
    echo "expected static ELF 64-bit x86-64 musl binary, got: ${FILE_INFO}" >&2
    exit 1
fi
"${MUSL_BIN}" --help >/dev/null
"${MUSL_BIN}" --shadow-ssh-config-check
