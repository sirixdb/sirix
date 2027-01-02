#!/bin/bash
# Usage: run_tlc.sh [-o LOGDIR] CONFIG...   Checks each spec/CONFIG.cfg with TLC and removes its state files.
# TLA_TOOLS: folder with tla2tools.jar (1.8.0) and CommunityModules-deps.jar. HEAP: default 2g. WORKERS: default 2.
set -u
here=$(cd "$(dirname "$0")" && pwd); logs=
[ "${1:-}" = -o ] && { logs=$2; shift 2; }
for cfg in "$@"; do
  module=$(sed -n '1s/^\\\* model: //p' "$here/spec/$cfg.cfg")
  states=$(mktemp -d); log=$states/log
  (cd "$here/spec" && timeout "${LIMIT:-600}" java -XX:+UseParallelGC -Xmx"${HEAP:-2g}" -cp "$TLA_TOOLS/tla2tools.jar:$TLA_TOOLS/CommunityModules-deps.jar" \
    tlc2.TLC -workers "${WORKERS:-2}" -metadir "$states/m" -noGenerateSpecTE -config "$cfg.cfg" "$module.tla") > "$log" 2>&1
  code=$?
  printf '%-28s exit=%-3s %s | %s | %s\n' "$cfg" "$code" "$(grep 'distinct states found' "$log" | tail -1)" \
    "$(grep 'depth of the complete' "$log")" "$(grep -E 'Error:|matched|No error has been found' "$log" | head -2 | tr '\n' ' ')"
  [ -n "$logs" ] && mkdir -p "$logs" && cp "$log" "$logs/$cfg.log"
  rm -rf "$states"
done
