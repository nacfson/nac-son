#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${REPO_ROOT}/docs/superpowers/verification/oracle-manifest.blake3"

usage() {
    echo "usage: $0 <--seal|--check|--self-test>" >&2
    exit 2
}

if [[ $# -ne 1 ]]; then
    usage
fi

case "$1" in
    --seal)
        exec cargo run --quiet --manifest-path "${REPO_ROOT}/Cargo.toml" \
            -p nacson-oracle --bin nacson-oracle-manifest -- \
            seal --manifest "${MANIFEST}" --root "${REPO_ROOT}" \
            docs/superpowers/verification/regression-rules.md docs/superpowers/verification/regression-rules-phase1.md tests/oracle_corpus
        ;;
    --check)
        exec cargo run --quiet --manifest-path "${REPO_ROOT}/Cargo.toml" \
            -p nacson-oracle --bin nacson-oracle-manifest -- \
            check --manifest "${MANIFEST}" --root "${REPO_ROOT}"
        ;;
    --self-test)
        exec cargo run --quiet --manifest-path "${REPO_ROOT}/Cargo.toml" \
            -p nacson-oracle --bin nacson-oracle-manifest -- \
            self-test
        ;;
    *)
        usage
        ;;
esac
