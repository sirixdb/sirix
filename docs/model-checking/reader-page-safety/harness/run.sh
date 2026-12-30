#!/bin/bash
# Usage: run.sh CLASSPATH OUT [TRACES] [SEED]
# Compiles the harness against the test classpath of sirix-core and writes OUT/*.ndjson.
set -eu
here=$(cd "$(dirname "$0")" && pwd); classes=$(mktemp -d); tmp=$(mktemp -d); mkdir -p "$2"
trap 'rm -rf "$classes" "$tmp"' EXIT
javac -nowarn --add-modules jdk.incubator.vector -d "$classes" -cp "$1" $(find "$here" -name '*.java')
java -Xmx1500m --add-modules jdk.incubator.vector --enable-native-access=ALL-UNNAMED -Djava.io.tmpdir="$tmp" \
  -cp "$classes:$1" io.sirix.cache.ReaderPageSafetyTraces "$2" "${3:-100}" "${4:-1}"
