#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${REPO_ROOT}/Cargo.toml"
VERSION="0.1.0"
ARCH="amd64"
GLIBC_TARGET="x86_64-unknown-linux-gnu.2.31"
MUSL_TARGET="x86_64-unknown-linux-musl"
OUT_DIR="${REPO_ROOT}/dist"

usage() {
    echo "usage: $0 [--out-dir <DIR>] | [--verify <DEB_PATH>]" >&2
    exit 2
}

verify_deb() {
    local deb_path="$1"
    if [[ ! -f "${deb_path}" ]]; then
        echo "missing deb file: ${deb_path}" >&2
        exit 1
    fi
    dpkg-deb --info "${deb_path}"
    dpkg-deb --contents "${deb_path}"

    local extract_dir
    extract_dir="$(mktemp -d)"
    trap "rm -rf '${extract_dir}'" RETURN
    dpkg-deb -x "${deb_path}" "${extract_dir}"

    local daemon_info
    daemon_info="$(file "${extract_dir}/usr/bin/nacsond")"
    if [[ "${daemon_info}" != *"ELF 64-bit"* ]] || { [[ "${daemon_info}" != *"statically linked"* ]] && [[ "${daemon_info}" != *"static-pie linked"* ]]; }; then
        echo "expected static x86_64 ELF nacsond, got: ${daemon_info}" >&2
        exit 1
    fi

    local max_glibc
    max_glibc="$(objdump -T "${extract_dir}/usr/bin/nacson" | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -n 1)"
    local highest_allowed
    highest_allowed="$(printf '%s\nGLIBC_2.31\n' "${max_glibc}" | sort -V | tail -n 1)"
    if [[ "${highest_allowed}" != "GLIBC_2.31" ]]; then
        echo "nacson exceeds GLIBC_2.31 portability cap: max symbol ${max_glibc}" >&2
        exit 1
    fi

    "${extract_dir}/usr/bin/nacson" --version
    "${extract_dir}/usr/bin/nacsond" --version
    echo "DEB_VERIFY_OK path=${deb_path} max_glibc=${max_glibc}"
}

if [[ $# -eq 2 && "$1" == "--verify" ]]; then
    verify_deb "$2"
    exit 0
elif [[ $# -eq 2 && "$1" == "--out-dir" ]]; then
    OUT_DIR="$2"
elif [[ $# -ne 0 ]]; then
    usage
fi

WORK_TMP="$(mktemp -d)"
cleanup() {
    rm -rf "${WORK_TMP}"
}
trap cleanup EXIT

SYSLIBS="${WORK_TMP}/syslibs"
mkdir -p "${SYSLIBS}"
for so in \
    /usr/lib/x86_64-linux-gnu/libxcb*.so.[0-9]* \
    /usr/lib/x86_64-linux-gnu/libxkbcommon*.so.[0-9]* \
    /usr/lib/x86_64-linux-gnu/libXau.so.[0-9]* \
    /usr/lib/x86_64-linux-gnu/libXdmcp.so.[0-9]*; do
    if [[ -e "${so}" ]]; then
        base="$(basename "${so}")"
        stem="${base%%.so.*}.so"
        ln -sf "${so}" "${SYSLIBS}/${stem}"
    fi
done

RUST_FONTCONFIG_DLOPEN=on RUSTFLAGS="-L native=${SYSLIBS}" \
    cargo zigbuild --release --manifest-path "${MANIFEST}" \
    -p nacson-gpui --bin nacson --features wayland,x11 --target "${GLIBC_TARGET}"

cargo zigbuild --release --manifest-path "${MANIFEST}" \
    -p nacson-daemon --bin nacsond --target "${MUSL_TARGET}"

STAGE="${WORK_TMP}/nacson_${VERSION}_${ARCH}"
mkdir -p \
    "${STAGE}/DEBIAN" \
    "${STAGE}/usr/bin" \
    "${STAGE}/usr/lib/systemd/user" \
    "${STAGE}/usr/share/applications" \
    "${STAGE}/usr/share/icons/hicolor/scalable/apps" \
    "${STAGE}/usr/share/doc/nacson"

install -m 0755 "${REPO_ROOT}/target/x86_64-unknown-linux-gnu/release/nacson" "${STAGE}/usr/bin/nacson"
install -m 0755 "${REPO_ROOT}/target/x86_64-unknown-linux-musl/release/nacsond" "${STAGE}/usr/bin/nacsond"
strip --strip-unneeded "${STAGE}/usr/bin/nacson" "${STAGE}/usr/bin/nacsond"

install -m 0644 "${REPO_ROOT}/packaging/deb/nacsond.service" "${STAGE}/usr/lib/systemd/user/nacsond.service"
install -m 0644 "${REPO_ROOT}/packaging/deb/nacson.desktop" "${STAGE}/usr/share/applications/nacson.desktop"
install -m 0644 "${REPO_ROOT}/packaging/deb/nacson.svg" "${STAGE}/usr/share/icons/hicolor/scalable/apps/nacson.svg"
install -m 0644 "${REPO_ROOT}/packaging/deb/copyright" "${STAGE}/usr/share/doc/nacson/copyright"

INSTALLED_KIB="$(du -sk "${STAGE}/usr" | awk '{print $1}')"

cat > "${STAGE}/DEBIAN/control" <<EOF
Package: nacson
Version: ${VERSION}
Section: devel
Priority: optional
Architecture: ${ARCH}
Maintainer: nacfson <nacfson@localhost>
Installed-Size: ${INSTALLED_KIB}
Depends: libc6 (>= 2.31), libxcb1, libxcb-xkb1, libxkbcommon0, libxkbcommon-x11-0, libfontconfig1
Recommends: fonts-ibm-plex, libvulkan1, mesa-vulkan-drivers, libwayland-client0, libwayland-cursor0, openssh-client, git
Description: Standalone Rust and GPUI agentic development environment
 nac-son unites multi-server SSH coding worktrees and Hermes-compatible
 bot coordination in a native GPU-accelerated OpenCode Mono and IBM Plex
 desktop client backed by a portable static musl nacsond daemon.
EOF
chmod 0644 "${STAGE}/DEBIAN/control"

(
    cd "${STAGE}"
    find usr -type f -print0 | sort -z | xargs -0 md5sum > DEBIAN/md5sums
)
chmod 0644 "${STAGE}/DEBIAN/md5sums"

mkdir -p "${OUT_DIR}"
DEB_OUT="${OUT_DIR}/nacson_${VERSION}_${ARCH}.deb"
dpkg-deb --root-owner-group --build "${STAGE}" "${DEB_OUT}"

verify_deb "${DEB_OUT}"
sha256sum "${DEB_OUT}"
