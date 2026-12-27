#!/bin/bash
# Keep the C compiler cache separate from Nim's generated sources and test binaries.
set -euo pipefail
version=4.14.4
case "$RUNNER_OS-$RUNNER_ARCH" in
  macOS-ARM64)
    platform=darwin
    checksum=de1429cbcd37d761c5b01153aa99f6f7df7b9a6796d0bd6661bea72782954c72
    compiler=clang ;;
  Linux-X64)
    platform=linux-x86_64-glibc
    checksum=239cfd2344a3de92629c7a517fea55f6d81f72bfcfae16075e6415628a57202a
    compiler=gcc ;;
  *) exit 0 ;;
esac
name="ccache-$version-$platform"
bin="$RUNNER_TEMP/$name"
cd "$RUNNER_TEMP"
if ! curl --proto '=https' --proto-redir '=https' -fsSL --retry 2 --max-time 30 \
  "https://github.com/ccache/ccache/releases/download/v$version/$name.tar.gz" -o "$name.tar.gz"; then
  echo '::notice::ccache unavailable. Using the compiler directly.'
  exit 0
fi
echo "$checksum  $name.tar.gz" | shasum -a 256 -c -
tar -xzf "$name.tar.gz" "$name/ccache"
"$bin/ccache" --version
ln -s ccache "$bin/$compiler"
ln -s ccache "$bin/cc"
echo "$bin" >> "$GITHUB_PATH"
{
  echo "CCACHE_DIR=$RUNNER_TEMP/cps-ccache"
  echo "CCACHE_COMPILERCHECK=content"
  echo "CCACHE_MAXSIZE=96M"
} >> "$GITHUB_ENV"
id=$("$compiler" --version | shasum -a 256 | cut -c1-16)
echo "id=$version-$id" >> "$GITHUB_OUTPUT"
