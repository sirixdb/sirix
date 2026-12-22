#!/usr/bin/env bash
# Breaks one staged artifact on purpose, for the rehearsal that proves a broken release is
# blocked (spec: OPS-106). Never used on a release.
#
#   break-artifact.sh FILE.tar.gz      the executable no longer starts
#   break-artifact.sh image:REFERENCE  the container ends at once; the reference names the new image
#   break-artifact.sh maven:DIRECTORY  the sirix-query jar of this repository loses its classes
set -euo pipefail

[[ $# -eq 1 ]] || { echo 'Usage: break-artifact.sh FILE.tar.gz | image:REFERENCE | maven:DIRECTORY' >&2; exit 2; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

case "$1" in
  image:?*)
    printf 'FROM %s\nENTRYPOINT ["false"]\nCMD []\n' "${1#image:}" >"$work/Dockerfile"
    docker build --quiet --tag "${1#image:}" "$work" >/dev/null
    ;;
  maven:?*)
    jar=$(find "${1#maven:}/io/sirix/sirix-query" -name 'sirix-query-*.jar' \
      ! -name '*-sources.jar' ! -name '*-javadoc.jar')
    [[ -f "$jar" ]] || { echo "No single sirix-query jar in ${1#maven:}" >&2; exit 1; }
    # Without classes it still resolves like a good one.
    python3 -c 'import sys, zipfile; zipfile.ZipFile(sys.argv[1], "w").writestr("rehearsal", "broken")' "$jar"
    ;;
  *.tar.gz)
    [[ -f "$1" ]] || { echo "No such archive: $1" >&2; exit 1; }
    tar -xzf "$1" -C "$work"
    program=$(find "$work" -mindepth 2 -maxdepth 2 -type f \( -name sirix-cli -o -name sirix-rest-api \))
    [[ -f "$program" ]] || { echo "No executable in $1" >&2; exit 1; }
    truncate --size=4096 "$program"
    tar -C "$work" -czf "$1" "$(basename "$1" .tar.gz)"
    archive=$(basename "$1")
    # The checksum matches, so that only the smoke test can find the fault.
    (cd "$(dirname "$1")" && sha256sum "$archive" >"$archive.sha256")
    ;;
  *) echo "Cannot break $1" >&2; exit 2 ;;
esac
echo "Broken on purpose: $1"
