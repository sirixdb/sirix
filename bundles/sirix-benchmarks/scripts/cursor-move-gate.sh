#!/usr/bin/env bash
# Moves of a node cursor, a reference commit against this checkout (JAPI-121). CURSOR_MOVE_GATE.md
# says what every stage answers and how to read it.
#
#   cursor-move-gate.sh build      OUT    build both arms into OUT
#   cursor-move-gate.sh counts     OUT    instructions and cache misses per move, under callgrind
#   cursor-move-gate.sh allocation OUT    bytes allocated per move, exactly
#   cursor-move-gate.sh time       OUT    alternating pairs of fresh JMH processes
#   cursor-move-gate.sh judge      OUT    the verdict over the pairs of "time"
#   cursor-move-gate.sh all        OUT    all of them, in this order
#
# Every stage can be started alone; all but "build" need the two jars that "build" left in OUT.
#
#   REFERENCE=REF             the commit to compare with (default: origin/main)
#   RECORDS=N                 records of the store (default 20000, about 10 nodes each)
#   FORMATS, VERSIONINGS, TRANSACTIONS, KEYS   what to measure, space-separated; defaults per stage
#   PAIRS=N                   exactly N pairs; default: the stop rule of the protocol, 10 to 20
#   OPERATIONS=REGEX          the operations "time" runs, e.g. 'move|text' (default: all)
#   WARMUP, BATCHES, JOBS     rounds of 4096 operations before and while counting; processes at once
#   JMH_FLAGS                 further JMH options for "time"
#   SIRIX_BENCH_LEDGER, SIRIX_BENCH_TIER       see ../../sirix-query/bench/common/README.md
#
# "time" measures wall-clock time and therefore belongs on a quiet machine and never in CI
# (CONV-301). "counts" and "allocation" do not depend on what else the machine does.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../../sirix-query/bench/common/bench-common.sh
. "$here/../../sirix-query/bench/common/bench-common.sh"

usage() { sed -n '2,25s/^# \{0,1\}//p' "${BASH_SOURCE[0]}" >&2; exit 2; }
[ $# -eq 2 ] || usage
stage=$1
out=$2
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
records=${RECORDS:-20000}
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
flags=(-Xms1g -Xmx1g -Dsirix.allocator.maxSize=1G --enable-preview --add-modules jdk.incubator.vector
  --enable-native-access=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens java.base/java.nio=ALL-UNNAMED)
report() { PYTHONPATH="$BENCH_COMMON_DIR" python3 -B "$here/cursor_move_report.py" "$@"; }

need_arms() {
  need_file "$out/baseline.jar" "baseline arm (run the stage 'build' first)"
  need_file "$out/candidate.jar" "candidate arm (run the stage 'build' first)"
}

build_arm() { # <source tree> <jar>
  # One machine, one Gradle at a time: both arms are built one after the other.
  "$(GRADLE=${GRADLE:-$1/gradlew} gradle_cmd)" -p "$1" --console=plain --quiet ${GRADLE_FLAGS:-} \
    :sirix-benchmarks:jmhJar || die "building $1 failed"
  local jars=("$1"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  need_file "${jars[0]}" "benchmark jar"
  cp "${jars[0]}" "$2"
}

stage_build() {
  local reference tree
  reference=$(git -C "$REPO_ROOT" rev-parse --verify "${REFERENCE:-origin/main}^{commit}") \
    || die "no such commit: ${REFERENCE:-origin/main}"
  # A worktree and not an archive: the build stamps the commit into the jar.
  tree=$(mktemp -d)/reference
  git -C "$REPO_ROOT" worktree add --quiet --detach "$tree" "$reference" || die "no worktree of $reference"
  # shellcheck disable=SC2064 # the path of now, not of the exit
  trap "git -C '$REPO_ROOT' worktree remove --force '$tree'; rmdir '${tree%/*}'" EXIT
  # The workload is this checkout's in both arms; it uses the public API only.
  cp "$REPO_ROOT/$sources"/CursorMove{Benchmark,Counts}.java "$tree/$sources/"
  build_arm "$tree" "$out/baseline.jar"
  build_arm "$REPO_ROOT" "$out/candidate.jar"
  printf 'baseline %s false\ncandidate %s %s\n' "$reference" "$(bench_head_commit)" "$(bench_tree_dirty)" > "$out/arms.txt"
  cat "$out/arms.txt"
}

# each_shape <function>: run it for every arm and shape, JOBS at a time.
each_shape() {
  local format versioning transaction keys key_sets arm running=0 failed=0
  for format in ${FORMATS:-JSON XML}; do
    for versioning in ${VERSIONINGS:-FULL DIFFERENTIAL INCREMENTAL SLIDING_SNAPSHOT}; do
      for transaction in ${TRANSACTIONS:-READ WRITE WRITE_CHANGED LIFECYCLE}; do
        key_sets=${KEYS:-RANDOM ONE_PAGE}
        # Opening a cursor and committing do not walk the keys, so one set is enough.
        [ "$transaction" != LIFECYCLE ] || key_sets=${key_sets%% *}
        for keys in $key_sets; do
          for arm in baseline candidate; do
            if [ "$running" -ge "${JOBS:-1}" ]; then
              wait -n || failed=1
              running=$((running - 1))
            fi
            "$1" "$arm" "$format" "$versioning" "$transaction" "$keys" &
            running=$((running + 1))
          done
        done
      done
    done
  done
  while [ "$running" -gt 0 ]; do
    wait -n || failed=1
    running=$((running - 1))
  done
  [ "$failed" -eq 0 ] || die "$1 failed for at least one shape; see the logs in $out"
}

# The store is made by the arm itself, with neither valgrind nor a compiler switch in the way.
make_store() { # <arm> <format> <versioning> <directory>
  mkdir -p "$4"
  "$java" "${flags[@]}" -cp "$out/$1.jar" io.sirix.benchmark.CursorMoveCounts store "$4" "$2" "$3" "$records" \
    > "$4.txt" 2>&1 || { tail -n 20 "$4.txt" >&2; return 1; }
}

count_shape() { # <arm> <format> <versioning> <transaction> <keys>
  local dir=$out/counts/$1-$2-$3-$4-$5
  rm -rf "$dir"
  make_store "$1" "$2" "$3" "$dir/store" || return 1
  # Compiled in the foreground and by both compilers, so that what is counted is finished code.
  # Each thread has a dump of its own, so that the report can leave the compilers out.
  # The JVM tests its signal handler at the start and needs the exact registers for that. The young
  # generation holds what one operation allocates, so that no collection is counted; only what is used
  # of it takes memory.
  valgrind --tool=callgrind --instr-atstart=no --cache-sim=yes --separate-threads=yes --smc-check=all-non-file \
    --px-default=allregs-at-mem-access \
    --callgrind-out-file="$dir/callgrind.out" "$java" "${flags[@]}" -Xbatch -XX:UseAVX=2 -XX:+UseSerialGC \
    -Xmx4g -Xmn3g -XX:-UsePerfData -cp "$out/$1.jar" io.sirix.benchmark.CursorMoveCounts callgrind "$dir/store" \
    "$2" "$3" "$4" "$5" "${WARMUP:-100}" "${BATCHES:-80}" > "$dir/log.txt" 2>&1 \
    || { tail -n 20 "$dir/log.txt" >&2; return 1; }
}

stage_counts() {
  need_arms
  need_cmd valgrind
  need_cmd callgrind_control "part of valgrind"
  each_shape count_shape
  report counts "$out/counts" | tee "$out/counts.md"
}

allocate_shape() { # <arm> <format> <versioning> <transaction> <keys>
  local shape=$out/allocation/$1-$2-$3-$4-$5
  make_store "$1" "$2" "$3" "$shape.store" || return 1
  # The first compiler allocates what the code says, as the interpreter does; only the second removes
  # objects. This is the lane of the exact-zero budgets (CONV-306), and far faster than -Xint.
  "$java" "${flags[@]}" -XX:TieredStopAtLevel=1 -cp "$out/$1.jar" io.sirix.benchmark.CursorMoveCounts allocation \
    "$shape.store" "$2" "$3" "$4" "$5" 1 "${BATCHES:-25}" > "$shape.txt" 2>&1 \
    || { tail -n 20 "$shape.txt" >&2; return 1; }
  rm "$shape.store.txt"
}

stage_allocation() {
  need_arms
  rm -rf "$out/allocation"
  mkdir -p "$out/allocation"
  each_shape allocate_shape
  report allocation "$out/allocation" | tee "$out/allocation.md"
}

time_arm() { # <arm> <pair> <position>
  cool_gate
  local json=$out/time/$2-$1.json
  # shellcheck disable=SC2086 # JMH_FLAGS is a list of words
  "$java" "${flags[@]}" -jar "$out/$1.jar" "CursorMoveBenchmark\.(${OPERATIONS:-.*})\$" -f 1 -foe true \
    -p "format=$(tr ' ' , <<< "${FORMATS:-JSON XML}")" -p "keys=$(tr ' ' , <<< "${KEYS:-RANDOM ONE_PAGE}")" \
    -p "versioning=$(tr ' ' , <<< "${VERSIONINGS:-SLIDING_SNAPSHOT}")" \
    -p "transaction=$(tr ' ' , <<< "${TRANSACTIONS:-READ}")" -p "records=$records" \
    -rf json -rff "$json" ${JMH_FLAGS:-} > "$out/time/$2-$1.log" 2>&1 \
    || { tail -n 20 "$out/time/$2-$1.log" >&2; die "pair $2, arm $1 failed"; }
  report rows "$json" --arm "$1" --pair "$2" --position "$3" >> "$out/time/rows.jsonl"
  bench_run_ledger import-jmh --run "$out/time/run" --json "$json" --arm "$1" --pair "$2" --position "$3" \
    --process "$2" > /dev/null
}

stage_time() {
  need_arms
  need_file "$out/arms.txt" "identity of the arms (run the stage 'build' first)"
  [ ! -e "$out/time" ] || die "$out/time exists; a run is recorded once, so move it away first"
  local limit=${PAIRS:-20} pair arm commit dirty
  [[ $limit =~ ^[1-9][0-9]*$ ]] || die "PAIRS must be a positive number: $limit"
  mkdir -p "$out/time/run"
  local arms=()
  while read -r arm commit dirty; do
    arms+=("$arm,commit=$commit,binary=jvm,java=$(command -v "$java")$([ "$dirty" = false ] || echo ,dirty=true)")
  done < "$out/arms.txt"
  bench_run_begin "$out/time/run" jmh "$out" "${arms[@]}"
  for ((pair = 1; pair <= limit; pair++)); do
    log "pair $pair"
    if ((pair % 2)); then
      time_arm baseline "$pair" 1
      time_arm candidate "$pair" 2
    else
      time_arm candidate "$pair" 1
      time_arm baseline "$pair" 2
    fi
    if [ -z "${PAIRS:-}" ] && [ "$pair" -ge 10 ] \
      && [ "$(python3 -B "$BENCH_COMMON_DIR/timed_gate.py" stop "$out/time/rows.jsonl" | tail -n 1)" = stop ]; then
      break
    fi
  done
}

stage_judge() {
  need_file "$out/time/rows.jsonl" "the pairs (run the stage 'time' first)"
  if [ -n "${PAIRS:-}" ]; then
    # A count fixed beforehand is a control run, and below ten pairs there is no verdict at all.
    [ "$PAIRS" -ge 10 ] || { report differences "$out/time/rows.jsonl"; return; }
    python3 -B "$BENCH_COMMON_DIR/timed_gate.py" judge --control "$out/time/rows.jsonl"
  elif bench_ledger_enabled; then
    bench_run_ledger judge --run "$out/time/run"
  else
    python3 -B "$BENCH_COMMON_DIR/timed_gate.py" judge "$out/time/rows.jsonl"
  fi
}

[[ $records =~ ^[1-9][0-9]*$ ]] || die "RECORDS must be a positive number: $records"
mkdir -p "$out"
out=$(cd "$out" && pwd)
case $stage in
  build | counts | allocation | time | judge) "stage_$stage" ;;
  all) for each in build counts allocation time judge; do "${BASH_SOURCE[0]}" "$each" "$out"; done ;;
  *) usage ;;
esac
