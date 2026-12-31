#!/bin/bash
# Runs every configuration of one model, or of all, and compares the verdict with the expected one:
# MC, MC_live, MC_wide, MC_repaired* and *_other_work, *_safety are free of violations; MC_hunt_* and
# the other MC_live_* end in the violation that they look for.
#
#   TLA2TOOLS=<directory with tla2tools.jar and CommunityModules-deps.jar> harness/check-models.sh [model...]
#
# HEAP (default 3g) and WORKERS (default 2) hold for each of the JOBS (default 2) runs. The state files
# go to a temporary directory and are removed. MC_repaired_wide takes long and runs with WIDE=1 only.
set -u
here=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export here work
check() {
  model=$(basename "$(dirname "$1")"); name=$(basename "$1" .cfg); log=$work/$model.$name.log
  spec=$(find "$here/$model" -name '*.tla' ! -name '*Trace.tla' -printf '%f')
  cd "$here/$model" || exit 1
  java -Xmx"${HEAP:-3g}" -XX:+UseParallelGC -cp "$TLA2TOOLS/tla2tools.jar:$TLA2TOOLS/CommunityModules-deps.jar" tlc2.TLC \
    -metadir "$work/$model.$name" -noGenerateSpecTE -workers "${WORKERS:-2}" -config "$name.cfg" "$spec" > "$log" 2>&1
  rm -rf "${work:?}/$model.$name"
  case $name in
    *_other_work | *_safety | MC | MC_live | MC_wide | MC_repaired*) expected="no violation" ;;
    *) expected=violated ;;
  esac
  if grep -q 'No error has been found' "$log"; then found="no violation"
  elif grep -q 'Temporal properties were violated' "$log"; then found="property violated" # TLC does not name it
  else found=$(grep -m1 -oE '(Invariant|property) [A-Za-z]+ (is|was) violated' "$log" | awk '{print $2" violated"}'); fi
  states=$(grep -E '^[0-9]+ states generated' "$log" | tail -1 | awk '{print $1" | "$4}')
  depth=$(grep -oE 'graph search is [0-9]+' "$log" | grep -oE '[0-9]+$')
  mark=ok; [[ $found == *"$expected"* ]] || mark=UNEXPECTED
  echo "| \`$model/$name\` | ${found:-failed} | ${states:-?} | ${depth:-?} | $mark |"
}
export -f check
models=("$@")
[ ${#models[@]} -eq 0 ] && models=(commit pipeline truncate publication flush)
echo '| Configuration | Verdict | States generated | Distinct | Depth | |'
echo '|---|---|---|---|---|---|'
for model in "${models[@]}"; do find "$here/$model" -name 'MC*.cfg'; done | sort \
  | { [ -n "${WIDE:-}" ] && cat || grep -v MC_repaired_wide; } \
  | xargs -P "${JOBS:-2}" -I{} bash -c 'check {}' | sort | tee "$work/result"
! grep -q UNEXPECTED "$work/result"
