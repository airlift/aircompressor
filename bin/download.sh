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

# LZ4
download_linux \
  "https://deb.debian.org/debian/pool/main/l/lz4/liblz4-1_1.10.0-10_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/liblz4.so.1.10.0" \
  "linux-amd64/liblz4.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/l/lz4/liblz4-1_1.10.0-10_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/liblz4.so.1.10.0" \
  "linux-aarch64/liblz4.so"

download_macos \
  lz4 1.11.0 liblz4.1.11.0.dylib arm64 macos-aarch64/liblz4.dylib

# bzip2
download_linux \
  "https://deb.debian.org/debian/pool/main/b/bzip2/libbz2-1.0_1.0.8-6_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/libbz2.so.1.0.4" \
  "linux-amd64/libbz2.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/b/bzip2/libbz2-1.0_1.0.8-6_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/libbz2.so.1.0.4" \
  "linux-aarch64/libbz2.so"

# XXHash
download_linux \
  "https://kojipkgs.fedoraproject.org/packages/xxhash/0.8.4/2.fc43/x86_64/xxhash-libs-0.8.4-2.fc43.x86_64.rpm" \
  "/usr/lib64/libxxhash.so.0.8.4" \
  "linux-amd64/libxxhash.so"

download_linux \
  "https://kojipkgs.fedoraproject.org/packages/xxhash/0.8.4/2.fc43/aarch64/xxhash-libs-0.8.4-2.fc43.aarch64.rpm" \
  "/usr/lib64/libxxhash.so.0.8.4" \
  "linux-aarch64/libxxhash.so"

download_macos \
  xxhash 0.8.4 libxxhash.0.8.4.dylib arm64 macos-aarch64/libxxhash.dylib

# libdeflate
download_linux \
  "https://deb.debian.org/debian/pool/main/libd/libdeflate/libdeflate0_1.25-1_amd64.deb" \
  "/usr/lib/x86_64-linux-gnu/libdeflate.so.0" \
  "linux-amd64/libdeflate.so"

download_linux \
  "https://deb.debian.org/debian/pool/main/libd/libdeflate/libdeflate0_1.25-1_arm64.deb" \
  "/usr/lib/aarch64-linux-gnu/libdeflate.so.0" \
  "linux-aarch64/libdeflate.so"

download_macos \
  libdeflate 1.26 libdeflate.0.dylib arm64 macos-aarch64/libdeflate.dylib
