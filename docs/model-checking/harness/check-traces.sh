#!/bin/bash
# Checks the recorded executions of one model, or of all, against its trace specification and counts
# the actions they took.
#
#   TLA2TOOLS=<directory with tla2tools.jar and CommunityModules-deps.jar> harness/check-traces.sh [model...]
#
# A trace is explained when TLC reports the invariant "Unexplained" as violated; the counterexample is
# the behaviour of the model that explains it.
set -u
here=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export here work
check() {
  model=$(basename "$(dirname "$(dirname "$1")")"); name=$(basename "$1" .ndjson)
  spec=$(basename "$here/$model"/*Trace.tla .tla); log=$work/$model.$name.log
  cd "$here/$model" || exit 1
  TRACE=$1 timeout 600 java -Xmx1500m -XX:+UseSerialGC -cp "$TLA2TOOLS/tla2tools.jar:$TLA2TOOLS/CommunityModules-deps.jar" \
    tlc2.TLC -metadir "$work/$model.$name" -noGenerateSpecTE -workers 1 -config "$spec.cfg" "$spec" > "$log" 2>&1
  rm -rf "${work:?}/$model.$name"
  if grep -q 'Invariant Unexplained is violated' "$log"; then
    echo "explained $model/$name"
  else
    echo "NOT EXPLAINED $model/$name $(grep -m1 -E 'explained|^Error' "$log")"
  fi
}
export -f check
models=("$@")
[ ${#models[@]} -eq 0 ] && models=(commit pipeline truncate publication flush)
for model in "${models[@]}"; do find "$here/$model/traces" -name '*.ndjson'; done | sort \
  | xargs -P "${JOBS:-4}" -I{} bash -c 'check {}' | sort | tee "$work/result"
python3 "$here/harness/coverage.py" "$here" "$work" "${models[@]}"
! grep -q '^NOT' "$work/result"
