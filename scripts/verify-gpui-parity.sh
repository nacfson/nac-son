#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${REPO_ROOT}/Cargo.toml"
FORBIDDEN_PATTERN='^(nacson[-_]ssh|nacson[-_]core|nacson[-_]daemon|nacson[-_]oracle|reqwest|rusqlite)([[:space:]]|$)'
FORBIDDEN_CRATES=(
    nacson-ssh
    nacson-core
    nacson-daemon
    nacson-oracle
    reqwest
    rusqlite
)

usage() {
    echo "usage: $0 [--self-test]" >&2
    exit 2
}

check_gpui_dependency_tree() {
    local tree_output
    tree_output="$(cat)"
    if [[ -z "${tree_output}" ]]; then
        echo "error: empty cargo tree output for nacson-gpui" >&2
        return 1
    fi

    local sanitized matched
    sanitized="$(printf '%s\n' "${tree_output}" \
        | sed -E $'s/\x1b\\[[0-9;]*[a-zA-Z]//g' \
        | sed -E 's/^([[:space:]│├└─|]+)//')"
    if matched="$(grep -Em1 "${FORBIDDEN_PATTERN}" <<< "${sanitized}")"; then
        echo "error: forbidden normal dependency detected in nacson-gpui: ${matched}" >&2
        return 1
    fi
    return 0
}

run_dependency_boundary_self_test() {
    local clean_tree=$'nacson-gpui v0.1.0\n├── gpui v0.3.0\n└── nacson-proto v0.1.0\nmy-nacson-ssh v0.1.0\nhelper v0.1.0 (/path/to/nacson-ssh-notes/helper)'
    if ! printf '%s\n' "${clean_tree}" | check_gpui_dependency_tree; then
        echo "self-test failed: clean synthetic tree with lookalike/path was rejected" >&2
        exit 1
    fi

    local crate synthetic_tree
    for crate in "${FORBIDDEN_CRATES[@]}"; do
        synthetic_tree=$'nacson-gpui v0.1.0\n└── '"${crate}"' v0.1.0'
        if printf '%s\n' "${synthetic_tree}" | check_gpui_dependency_tree 2>/dev/null; then
            echo "self-test failed: forbidden crate ${crate} escaped boundary check" >&2
            exit 1
        fi
    done

    local hardened_cases=(
        $'nacson-gpui v0.1.0\n\x1b[32mnacson-ssh v0.1.0\x1b[0m'
        $'nacson-gpui v0.1.0\nnacson_core v0.1.0'
        $'nacson-gpui v0.1.0\n│   ├── reqwest v0.12.0'
    )
    for synthetic_tree in "${hardened_cases[@]}"; do
        if printf '%s\n' "${synthetic_tree}" | check_gpui_dependency_tree 2>/dev/null; then
            echo "self-test failed: obfuscated forbidden dependency escaped boundary check" >&2
            exit 1
        fi
    done

    if printf '' | check_gpui_dependency_tree 2>/dev/null; then
        echo "self-test failed: empty dependency tree escaped boundary check" >&2
        exit 1
    fi
}

if [[ $# -gt 1 ]]; then
    usage
fi

if [[ $# -eq 1 ]]; then
    if [[ "$1" != "--self-test" ]]; then
        usage
    fi
    bash "${REPO_ROOT}/scripts/verify-oracle-integrity.sh" --self-test
    run_dependency_boundary_self_test
    cargo test --manifest-path "${MANIFEST}" -p nacson-gpui --test client_runtime_oracle \
        seeded_negative_controls -- --exact --nocapture
    echo "SELF_TEST_CAUGHT_GPUI_SEEDED_BUGS"
    exit 0
fi

TREE_OUTPUT="$(cargo tree --manifest-path "${MANIFEST}" -p nacson-gpui --edges normal --target all --all-features --color never --prefix none --format '{p}')"
printf '%s\n' "${TREE_OUTPUT}" | check_gpui_dependency_tree
echo "GPUI_BOUNDARY_CLEAN"

cargo test --manifest-path "${MANIFEST}" -p nacson-gpui --test client_runtime_oracle
echo "GPUI_DIFF_CLUSTERS=0"

bash "${REPO_ROOT}/scripts/verify-oracle-integrity.sh" --check
