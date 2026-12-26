#!/bin/bash

set -euo pipefail

RESOURCES=$(dirname $0)/../src/main/resources/aircompressor

download_linux()
{
    echo "Download $3 ..."
    OUT="$RESOURCES/$3"
    if [ -f "$OUT" ]; then
        echo "=> skipped"
        return
    fi

    TEMP=$(mktemp)
    case "$1" in
        *.rpm)
            curl -sSL "$1" | tar -xO ".$2" > "$TEMP"
            ;;
        *)
            curl -sSL "$1" | tar -xO data.tar.xz | tar -xO ".$2" > "$TEMP"
            ;;
    esac
    mv -f "$TEMP" "$OUT"
    chmod 644 "$OUT"
    echo "=> downloaded"
}

download_macos()
{
    echo "Download $5 ..."
    OUT="$RESOURCES/$5"
    if [ -f "$OUT" ]; then
        echo "=> skipped"
        return
    fi

    DIGEST=$(curl -sS -L \
        -H 'Authorization: Bearer QQ==' \
        -H 'Accept: application/vnd.oci.image.index.v1+json' \
        "https://ghcr.io/v2/homebrew/core/$1/manifests/$2"  \
        | jq -r "
            .manifests |
            sort_by(.platform[\"os.version\"]) |
            .[] |
            select(.platform.os == \"darwin\") |
            select(.platform.architecture == \"$4\") |
            .annotations[\"sh.brew.bottle.digest\"]" \
        | head -n1)

    TEMP=$(mktemp)
    curl -sS -L \
        -H 'Authorization: Bearer QQ==' \
        "https://ghcr.io/v2/homebrew/core/$1/blobs/sha256:$DIGEST" | \
        tar -xO "$1/$2/lib/$3" > "$TEMP"
    mv -f "$TEMP" "$OUT"
    chmod 644 "$OUT"
    echo "=> downloaded"
}

build_linux_from_source()
{
    LIB_NAME="$1"
    TARBALL_URL="$2"
    SRC_DIR="$3"
    MAKE_SUBDIR="$4"
    ARTIFACT_PATH="$5"
    shift 5

    MISSING=()
    for TARGET in linux-amd64 linux-aarch64; do
        echo "Build $TARGET/$LIB_NAME ..."
        if [ -f "$RESOURCES/$TARGET/$LIB_NAME" ]; then
            echo "=> skipped"
        else
            MISSING+=("$TARGET")
        fi
    done

    if [ ${#MISSING[@]} -eq 0 ]; then
        return
    fi

    TEMP_DIR=$(mktemp -d)
    curl -sSL "$TARBALL_URL" | tar -xz -C "$TEMP_DIR"
    docker run --rm \
        -v "$TEMP_DIR:/work" \
        debian:bookworm-slim bash -euo pipefail -c '
            LIB_NAME="$1"
            SRC_DIR="$2"
            MAKE_SUBDIR="$3"
            ARTIFACT_PATH="$4"
            TARGETS="$5"
            shift 5
            HOST_ARCH=$(uname -m)
            PKGS=(make gcc libc6-dev binutils)
            [ "$HOST_ARCH" != "x86_64" ] && PKGS+=(gcc-x86-64-linux-gnu libc6-dev-amd64-cross binutils-x86-64-linux-gnu)
            [ "$HOST_ARCH" != "aarch64" ] && PKGS+=(gcc-aarch64-linux-gnu libc6-dev-arm64-cross binutils-aarch64-linux-gnu)
            apt-get update -qq
            DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "${PKGS[@]}" >/dev/null
            for TARGET in $TARGETS; do
                case "$TARGET" in
                    linux-aarch64)
                        if [ "$HOST_ARCH" = "aarch64" ]; then CC=gcc; STRIP=strip; else CC=aarch64-linux-gnu-gcc; STRIP=aarch64-linux-gnu-strip; fi ;;
                    linux-amd64)
                        if [ "$HOST_ARCH" = "x86_64" ]; then CC=gcc; STRIP=strip; else CC=x86_64-linux-gnu-gcc; STRIP=x86_64-linux-gnu-strip; fi ;;
                esac
                rm -rf "/tmp/build-$TARGET"
                cp -a "/work/${SRC_DIR}" "/tmp/build-$TARGET"
                make -C "/tmp/build-$TARGET/${MAKE_SUBDIR}" CC="$CC" "$@"
                "$STRIP" --strip-unneeded "/tmp/build-$TARGET/${ARTIFACT_PATH}"
                cp "/tmp/build-$TARGET/${ARTIFACT_PATH}" "/work/${TARGET}-${LIB_NAME}"
            done
        ' _ "$LIB_NAME" "$SRC_DIR" "$MAKE_SUBDIR" "$ARTIFACT_PATH" "${MISSING[*]}" "$@"

    for TARGET in "${MISSING[@]}"; do
        TMP_OUT=$(mktemp "$RESOURCES/$TARGET/.${LIB_NAME}.XXXXXX")
        if ! cp "$TEMP_DIR/${TARGET}-${LIB_NAME}" "$TMP_OUT" || ! chmod 644 "$TMP_OUT" || ! mv -f "$TMP_OUT" "$RESOURCES/$TARGET/$LIB_NAME"; then
            rm -f "$TMP_OUT"
            rm -rf "$TEMP_DIR"
            return 1
        fi
        echo "=> built $TARGET/$LIB_NAME"
    done
    rm -rf "$TEMP_DIR"
}

build_lz4_linux()
{
    VERSION="$1"
    build_linux_from_source \
        liblz4.so \
        "https://github.com/lz4/lz4/archive/refs/tags/v${VERSION}.tar.gz" \
        "lz4-${VERSION}" \
        lib \
        "lib/liblz4.so.${VERSION}" \
        lib-release BUILD_STATIC=no MULTITHREAD=0 CFLAGS="-O3"
}

build_lz4_macos()
{
    VERSION="$1"
    OUT="$RESOURCES/$2"
    echo "Build $2 ..."
    if [ -f "$OUT" ]; then
        echo "=> skipped"
        return
    fi

    TEMP_DIR=$(mktemp -d)
    curl -sSL "https://github.com/lz4/lz4/archive/refs/tags/v${VERSION}.tar.gz" | tar -xz -C "$TEMP_DIR"
    make -C "$TEMP_DIR/lz4-${VERSION}/lib" lib-release BUILD_STATIC=no MULTITHREAD=0 \
        CFLAGS="-O3 -arch arm64 -mmacosx-version-min=15.0" \
        LDFLAGS="-arch arm64 -mmacosx-version-min=15.0"
    strip -x "$TEMP_DIR/lz4-${VERSION}/lib/liblz4.${VERSION}.dylib"
    codesign -f -s - "$TEMP_DIR/lz4-${VERSION}/lib/liblz4.${VERSION}.dylib"
    mv -f "$TEMP_DIR/lz4-${VERSION}/lib/liblz4.${VERSION}.dylib" "$OUT"
    chmod 644 "$OUT"
    rm -rf "$TEMP_DIR"
    echo "=> built"
}

build_xxhash_linux()
{
    VERSION="$1"
    # xxHash's Makefile defaults to -O3 and appends -fPIC and warning flags, so leave CFLAGS unset
    # (passing CFLAGS="-O3" on the command line would override those).
    build_linux_from_source \
        libxxhash.so \
        "https://github.com/Cyan4973/xxHash/archive/refs/tags/v${VERSION}.tar.gz" \
        "xxHash-${VERSION}" \
        . \
        "libxxhash.so.${VERSION}" \
        libxxhash
}

# Snappy
download_linux \
  "https://deb.debian.org/debian/pool/main/s/snappy/libsnappy1v5_1.3.1-4_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/libsnappy.so.1.3.1" \
  "linux-amd64/libsnappy.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/s/snappy/libsnappy1v5_1.3.1-4_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/libsnappy.so.1.3.1" \
  "linux-aarch64/libsnappy.so"

download_macos \
  snappy 1.3.1 libsnappy.1.3.1.dylib arm64 macos-aarch64/libsnappy.dylib

# Zstandard
download_linux \
  "https://deb.debian.org/debian/pool/main/libz/libzstd/libzstd1_1.6.0+dfsg-1_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/libzstd.so.1.6.0" \
  "linux-amd64/libzstd.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/libz/libzstd/libzstd1_1.6.0+dfsg-1_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/libzstd.so.1.6.0" \
  "linux-aarch64/libzstd.so"

download_macos \
  zstd 1.6.0 libzstd.1.6.0.dylib arm64 macos-aarch64/libzstd.dylib

# LZ4 (built from upstream source)
build_lz4_linux 1.12.0
build_lz4_macos 1.12.0 macos-aarch64/liblz4.dylib

# bzip2
download_linux \
  "https://deb.debian.org/debian/pool/main/b/bzip2/libbz2-1.0_1.0.8-6_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/libbz2.so.1.0.4" \
  "linux-amd64/libbz2.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/b/bzip2/libbz2-1.0_1.0.8-6_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/libbz2.so.1.0.4" \
  "linux-aarch64/libbz2.so"

# XXHash (Linux built from upstream source; Fedora's build adds aarch64 PAC and frame-pointer code and requires glibc 2.36)
build_xxhash_linux 0.8.4

download_macos \
  xxhash 0.8.4 libxxhash.0.8.4.dylib arm64 macos-aarch64/libxxhash.dylib

# libdeflate
download_linux \
  "https://kojipkgs.fedoraproject.org/packages/libdeflate/1.27/1.el9/x86_64/libdeflate-1.27-1.el9.x86_64.rpm" \
  "/usr/lib64/libdeflate.so.0" \
  "linux-amd64/libdeflate.so"

download_linux \
  "https://kojipkgs.fedoraproject.org/packages/libdeflate/1.27/1.el9/aarch64/libdeflate-1.27-1.el9.aarch64.rpm" \
  "/usr/lib64/libdeflate.so.0" \
  "linux-aarch64/libdeflate.so"

download_macos \
  libdeflate 1.27 libdeflate.0.dylib arm64 macos-aarch64/libdeflate.dylib
