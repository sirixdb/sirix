#!/usr/bin/env bash
# Packs a native executable for a release (spec: OPS-101, OPS-102).
#
#   package-native.sh BUILD_DIR BINARY VERSION OUTPUT_DIR
#
# BUILD_DIR is where `nativeCompile` left the executable and the libraries it loads from beside it.
# Writes BINARY-VERSION-linux-x64.tar.gz and its .sha256 to OUTPUT_DIR and prints the archive's path.
set -euo pipefail

[[ $# -eq 4 ]] || { echo 'Usage: package-native.sh BUILD_DIR BINARY VERSION OUTPUT_DIR' >&2; exit 2; }
build=$1 binary=$2 version=$3 output=$4
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# The newest glibc a binary may need; the platform table of OPS-101 promises it.
glibc_limit=2.34

case "$binary" in sirix-cli | sirix-rest-api) ;; *) echo "Unknown binary: $binary" >&2; exit 2 ;; esac
[[ "$version" =~ ^[0-9A-Za-z][0-9A-Za-z.-]*$ ]] || { echo "Invalid version: $version" >&2; exit 2; }
[[ -x "$build/$binary" ]] || { echo "No executable $build/$binary" >&2; exit 1; }

name=$binary-$version-linux-x64
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir "$stage/$name"
cp "$build/$binary" "$stage/$name/"
find "$build" -maxdepth 1 -name '*.so' -exec cp {} "$stage/$name/" \;
cp "$root/LICENSE" "$stage/$name/"

for file in "$stage/$name/$binary" "$stage/$name"/*.so; do
  [[ -e "$file" ]] || continue
  versions=$(objdump -T "$file") || { echo "Not a dynamic executable: $(basename "$file")" >&2; exit 1; }
  newest=$({ grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' <<<"$versions" || true; } | cut -d_ -f2 | sort -Vu | tail -n 1)
  [[ -n "$newest" ]] || { echo "$(basename "$file") names no glibc version" >&2; exit 1; }
  if [[ "$(printf '%s\n%s\n' "$newest" "$glibc_limit" | sort -V | tail -n 1)" != "$glibc_limit" ]]; then
    echo "$(basename "$file") needs glibc $newest; the release promises $glibc_limit (OPS-101)" >&2
    exit 1
  fi
done

# An x64 image that lost the processor's CRC32C instruction gives the same results, only slower.
python3 "$root/tests/native/cpu_features.py" "$stage/$name/$binary" || exit 1

mkdir -p "$output"
output=$(cd "$output" && pwd)
tar -C "$stage" --owner=0 --group=0 --numeric-owner -czf "$output/$name.tar.gz" "$name"
(cd "$output" && sha256sum "$name.tar.gz" >"$name.tar.gz.sha256")
echo "$output/$name.tar.gz"
