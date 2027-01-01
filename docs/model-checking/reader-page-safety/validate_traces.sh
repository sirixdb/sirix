#!/bin/bash
# Usage: validate_traces.sh [-o LOGDIR] TRACE_DIR [NAME...]   Checks NAME.ndjson(.gz) against spec/Trace_NAME.cfg.
# A trace is accepted when some run of the model performs its operations in an allowed order, with the
# recorded results, and ends in the recorded state.
set -u
here=$(cd "$(dirname "$0")" && pwd); logs=()
[ "${1:-}" = -o ] && { logs=(-o "$2"); shift 2; }
dir=$(cd "$1" && pwd); shift
[ $# -eq 0 ] && set -- $(cd "$here/spec" && ls Trace_*.cfg | sed 's/^Trace_//; s/\.cfg$//')
plain=$(mktemp -d); trap 'rm -rf "$plain"' EXIT
for name in "$@"; do
  if [ -f "$dir/$name.ndjson" ]; then cp "$dir/$name.ndjson" "$plain"; else gzip -dc "$dir/$name.ndjson.gz" > "$plain/$name.ndjson"; fi
  [ -s "$plain/$name.ndjson" ] || { echo "Trace_$name: no traces in $dir" >&2; exit 1; }
  TRACE_FILE="$plain/$name.ndjson" WORKERS=1 "$here/run_tlc.sh" "${logs[@]}" "Trace_$name"
done
