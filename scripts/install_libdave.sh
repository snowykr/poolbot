#!/bin/sh
set -eu

# Idempotently provision the native libdave package required by
# github.com/disgoorg/godave/libdave's `#cgo pkg-config: dave` binding.
#
# Fast path: install a checksum-pinned prebuilt Linux x86_64/ARM64 release asset.
# Fallback: run a checksum-pinned upstream godave installer, which builds a
# pinned libdave commit into $HOME/.local. Set FORCE_BUILD=1 to bypass the
# prebuilt asset and audit against the immutable source commit.

GODAVE_INSTALLER_COMMIT="${GODAVE_INSTALLER_COMMIT:-511eb1ead91982515227cf7a848610ea72312168}"
GODAVE_INSTALLER_SHA256="${GODAVE_INSTALLER_SHA256:-5f6e3021612a3e769d5118875e5d4b5bf6d5e26e10e5e69dfe53ccbb87e987bb}"
LIBDAVE_COMMIT="${LIBDAVE_COMMIT:-d6874165b9a7c8d2cc59712c7aceaa8dffb189b4}"
LIBDAVE_RELEASE_TAG="${LIBDAVE_RELEASE_TAG:-v1.1.0/cpp}"
LIBDAVE_LINUX_X64_BORINGSSL_SHA256="${LIBDAVE_LINUX_X64_BORINGSSL_SHA256:-33157b8cbadcdd3c6cb4df3be18e8bbe7b86e3c65d57d0f1bc9dadc62a768d6a}"
LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256="${LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256:-fc119512aefac9cb7652634c16ecb0833a3c4bf91d87b9ec8d6acda03d454349}"
LOCAL_PREFIX="${LOCAL_PREFIX:-$HOME/.local}"
LIBDAVE_REPO="https://github.com/discord/libdave"
DOWNLOAD_RETRIES="${DOWNLOAD_RETRIES:-5}"
DOWNLOAD_RETRY_DELAY="${DOWNLOAD_RETRY_DELAY:-2}"

export PKG_CONFIG_PATH="$LOCAL_PREFIX/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
export LD_LIBRARY_PATH="$LOCAL_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export DYLD_LIBRARY_PATH="$LOCAL_PREFIX/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"

log() { printf '%s\n' "-> $*"; }
fatal() { printf 'Error: %s\n' "$*" >&2; exit 1; }

download_file() {
    url="$1"
    output="$2"
    label="$3"
    attempt=1

    while :; do
        if curl -fsSL -o "$output" "$url"; then
            return 0
        fi
        if [ "$attempt" -ge "$DOWNLOAD_RETRIES" ]; then
            return 1
        fi
        log "Download failed for $label; retrying ($attempt/$DOWNLOAD_RETRIES)"
        attempt=$((attempt + 1))
        sleep "$DOWNLOAD_RETRY_DELAY"
    done
}

zip_path=""
installer_path=""
source_home=""

cleanup() {
    if [ -n "${zip_path:-}" ]; then
        rm -f "$zip_path"
    fi
    if [ -n "${installer_path:-}" ]; then
        rm -f "$installer_path"
    fi
    if [ -n "${source_home:-}" ]; then
        rm -rf "$source_home"
    fi
}
cleanup_on_exit() { cleanup; }
cleanup_on_int() { cleanup; trap - EXIT INT TERM; exit 130; }
cleanup_on_term() { cleanup; trap - EXIT INT TERM; exit 143; }
trap cleanup_on_exit EXIT
trap cleanup_on_int INT
trap cleanup_on_term TERM

for cmd in curl chmod mktemp; do
    command -v "$cmd" >/dev/null 2>&1 || fatal "Missing dependency: $cmd"
done
if command -v sha256sum >/dev/null 2>&1; then
    verify_sha256() { printf '%s  %s\n' "$1" "$2" | sha256sum -c - >/dev/null; }
elif command -v shasum >/dev/null 2>&1; then
    verify_sha256() { printf '%s  %s\n' "$1" "$2" | shasum -a 256 -c - >/dev/null; }
else
    fatal "Missing dependency: sha256sum or shasum"
fi

generate_pkg_config() {
    pc_dir="$LOCAL_PREFIX/lib/pkgconfig"
    mkdir -p "$pc_dir"
    cat > "$pc_dir/dave.pc" <<EOF_PC
prefix=$LOCAL_PREFIX
exec_prefix=\${prefix}
libdir=\${exec_prefix}/lib
includedir=\${prefix}/include

Name: dave
Description: Discord Audio & Video End-to-End Encryption (DAVE) Protocol
Version: $LIBDAVE_RELEASE_TAG
URL: $LIBDAVE_REPO
Libs: -L\${libdir} -ldave -Wl,-rpath,\${libdir}
Cflags: -I\${includedir}
EOF_PC
}

library_present_in() {
    [ -f "$1/libdave.so" ] || [ -f "$1/libdave.dylib" ]
}

require_installed_library() {
    library_present_in "$LOCAL_PREFIX/lib" || fatal "libdave library is missing from $LOCAL_PREFIX/lib after install"
}

pinned_libdave_installed() {
    pkg-config --exists dave || return 1
    [ "$(pkg-config --modversion dave 2>/dev/null)" = "$LIBDAVE_RELEASE_TAG" ] || return 1
    library_present_in "$(pkg-config --variable=libdir dave 2>/dev/null)"
}

if command -v pkg-config >/dev/null 2>&1 && [ -z "${FORCE_BUILD:-}" ] && pinned_libdave_installed; then
    log "libdave already available via pkg-config ($LIBDAVE_RELEASE_TAG)"
    exit 0
fi

download_prebuilt_asset() {
    [ -z "${FORCE_BUILD:-}" ] || return 1
    os="$(uname -s)"
    arch="$(uname -m)"
    case "$os:$arch" in
        Linux:x86_64) asset="libdave-Linux-X64-boringssl.zip"; checksum="$LIBDAVE_LINUX_X64_BORINGSSL_SHA256" ;;
        Linux:aarch64|Linux:arm64) asset="libdave-Linux-ARM64-boringssl.zip"; checksum="$LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256" ;;
        *) log "No pinned prebuilt libdave asset configured for $os/$arch; falling back to source build"; return 1 ;;
    esac
    command -v unzip >/dev/null 2>&1 || fatal "Missing dependency: unzip"

    asset_url="$LIBDAVE_REPO/releases/download/$LIBDAVE_RELEASE_TAG/$asset"
    zip_path="$(mktemp "${TMPDIR:-/tmp}/libdave_prebuilt.XXXXXX.zip")"

    log "Downloading checksum-pinned prebuilt libdave asset from $asset_url"
    if ! download_file "$asset_url" "$zip_path" "prebuilt libdave asset"; then
        log "Prebuilt libdave asset download failed; falling back to source build"
        return 1
    fi
    verify_sha256 "$checksum" "$zip_path" || fatal "Prebuilt libdave asset checksum mismatch"
}

extract_prebuilt_member() {
    unzip -j -o "$zip_path" "$1" -d "$2" >/dev/null || fatal "Failed to extract $1 from the prebuilt libdave asset"
}

install_prebuilt_asset() {
    mkdir -p "$LOCAL_PREFIX/lib" "$LOCAL_PREFIX/include" "$LOCAL_PREFIX/lib/pkgconfig"
    extract_prebuilt_member "include/dave/dave.h" "$LOCAL_PREFIX/include"
    extract_prebuilt_member "lib/libdave.so" "$LOCAL_PREFIX/lib"
    require_installed_library
    generate_pkg_config
    pkg-config --exists dave || fatal "prebuilt libdave installed but pkg-config cannot find dave"
    log "libdave prebuilt asset installed at $LOCAL_PREFIX"
}

if download_prebuilt_asset; then
    install_prebuilt_asset
    exit 0
fi

installer_url="https://raw.githubusercontent.com/disgoorg/godave/${GODAVE_INSTALLER_COMMIT}/scripts/libdave_install.sh"
installer_path="$(mktemp "${TMPDIR:-/tmp}/libdave_install.XXXXXX")"

log "Downloading pinned libdave installer from $installer_url"
download_file "$installer_url" "$installer_path" "pinned libdave installer" || fatal "Pinned libdave installer download failed"
verify_sha256 "$GODAVE_INSTALLER_SHA256" "$installer_path" || fatal "Pinned libdave installer checksum mismatch"
chmod +x "$installer_path"

source_home="$(mktemp -d "${TMPDIR:-/tmp}/libdave_home.XXXXXX")"

mkdir -p "$LOCAL_PREFIX"
ln -s "$LOCAL_PREFIX" "$source_home/.local"

log "Installing libdave commit $LIBDAVE_COMMIT into $LOCAL_PREFIX"
FORCE_BUILD="${FORCE_BUILD:-1}" \
HOME="$source_home" \
SHELL="${SHELL:-/bin/sh}" \
NON_INTERACTIVE=1 \
    "$installer_path" "$LIBDAVE_COMMIT"

require_installed_library
generate_pkg_config
pkg-config --exists dave || fatal "libdave installer completed but pkg-config cannot find dave"
log "libdave pkg-config metadata is available at $LOCAL_PREFIX/lib/pkgconfig/dave.pc"
