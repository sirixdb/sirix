#!/usr/bin/env bash
# Whole filtered sums, extremes and averages without a projection index (QRY-903 to QRY-907), one
# commit against another. What it measures and how to read it: FILTERED_AGGREGATE_KIT.md.
#
#   filtered-aggregate-kit.sh build <out>   the benchmark jar of each arm
#   filtered-aggregate-kit.sh count <out>   bytes allocated and storage reads per query; no timing
#   filtered-aggregate-kit.sh time <out>    alternating pairs of fresh processes
#   filtered-aggregate-kit.sh judge <out>   the verdict of CONV-302 over those pairs
#   filtered-aggregate-kit.sh all <out>     the four in this order
#
# Each stage needs only the files of the stages before it in <out>. `time` and `judge` measure
# wall-clock time: they belong on a quiet machine and never in CI (CONV-301).
#
#   BASELINE, CANDIDATE    commits of the arms          (origin/main, HEAD)
#   RECORDS                records of the timed store   (1000000)
#   COUNT_RECORDS          stores of the count stage    ("100 20000": one page, and many)
#   COUNT_VALUES           what is counted              ("small wide")
#   COUNT_QUERIES          what is counted              (all nine queries)
#   COUNT_FLAGS            JVM flags of the count stage (e.g. "-Dcount.warmup=20")
#   JMH_ARGS               more JMH arguments           (e.g. "-p values=small -p state=warm")
#   PAIRS                  pairs without a ledger, or their upper limit with one (20)
#   SIRIX_BENCH_LEDGER, SIRIX_BENCH_TIER, GRADLE_FLAGS   as in ../../sirix-query/bench/common
set -euo pipefail

. "$(cd "$(dirname "$0")" && pwd)/../../sirix-query/bench/common/bench-common.sh"

BENCHMARK=io.sirix.benchmark.FilteredNumberAggregateBenchmark
SOURCE=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/FilteredNumberAggregateBenchmark.java
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
FLAGS=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED)
PAIRS="${PAIRS:-20}"

[ $# -eq 2 ] || die "usage: ${0##*/} build|count|time|judge|all <out>"
STAGE="$1"
mkdir -p "$2"
OUT="$(cd "$2" && pwd)"

build_arm() { # <arm> <commit>
  local tree="$OUT/$1-tree" jars
  rm -rf "$tree"
  # A clone, not an archive: the build records the commit it runs on. It shares this repository's objects.
  git clone --quiet --shared --no-checkout "$REPO_ROOT" "$tree"
  git -C "$tree" checkout --quiet --detach "$2"
  cp "$REPO_ROOT/$SOURCE" "$tree/$SOURCE" # both arms run the same benchmark
  log "building $1 from $2"
  # shellcheck disable=SC2086
  "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_FLAGS:-} :sirix-benchmarks:jmhJar || die "building $1 ($2)"
  jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$OUT/$1.jar"
  printf '%s\n' "$2" > "$OUT/$1.commit"
  rm -rf "$tree"
}

build() {
  local baseline candidate
  baseline="$(git -C "$REPO_ROOT" rev-parse --verify "${BASELINE:-origin/main}^{commit}")" || die "no baseline commit"
  candidate="$(git -C "$REPO_ROOT" rev-parse --verify "${CANDIDATE:-HEAD}^{commit}")" || die "no candidate commit"
  build_arm baseline "$baseline"
  build_arm candidate "$candidate"
}

need_arms() {
  local arm
  for arm in baseline candidate; do
    need_file "$OUT/$arm.jar" "$arm jar (run the build stage)"
    need_file "$OUT/$arm.commit" "$arm commit (run the build stage)"
  done
}

count() {
  local arm records values query
  need_arms
  for arm in baseline candidate; do
    : > "$OUT/count-$arm.tsv"
    for records in ${COUNT_RECORDS:-100 20000}; do
      for values in ${COUNT_VALUES:-small wide}; do
        for query in ${COUNT_QUERIES:-sum0 sum1 sum50 sum100 avg50 min50 max50 count50 sumAll}; do
          log "counting $arm: $query over $records records, $values"
          # shellcheck disable=SC2086
          "$JAVA" "${FLAGS[@]}" -Xbatch -Xms1g -Xmx1g ${COUNT_FLAGS:-} -cp "$OUT/$arm.jar" \
            "$BENCHMARK" "$records" "$values" "$query" 2> "$OUT/count-$arm.log" \
            | grep -P '^\d+\t' >> "$OUT/count-$arm.tsv" || die "counting $arm (see $OUT/count-$arm.log)"
        done
      done
    done
  done
  printf 'records\tvalues\tquery\tstate\tbytes baseline\tbytes candidate\treads baseline\treads candidate\tread bytes baseline\tread bytes candidate\n' \
    > "$OUT/count.tsv"
  paste "$OUT/count-baseline.tsv" "$OUT/count-candidate.tsv" | awk -F '\t' -v OFS='\t' '
    $1 != $8 || $2 != $9 || $3 != $10 || $4 != $11 { print "the arms counted different queries" > "/dev/stderr"; exit 1 }
    { print $1, $2, $3, $4, $5, $12, $6, $13, $7, $14 }' >> "$OUT/count.tsv" || die "comparing the counts"
  cat "$OUT/count.tsv"
}

measure() { # <arm> <pair> <position>
  local json="$OUT/pairs/$2-$1.json"
  cool_gate
  # shellcheck disable=SC2086
  "$JAVA" "${FLAGS[@]}" -jar "$OUT/$1.jar" "$BENCHMARK.aggregate\$" -p records="${RECORDS:-1000000}" -f 1 -foe true \
    -jvmArgsAppend "${FLAGS[*]} -Xms2g -Xmx2g" ${JMH_ARGS:-} -rf json -rff "$json" > "$OUT/pairs/$2-$1.log" 2>&1 \
    || die "timing $1, pair $2 (see $OUT/pairs/$2-$1.log)"
  bench_run_ledger import-jmh --run "$OUT/run" --json "$json" --arm "$1" --pair "$2" --position "$3" --process "$2"
}

time_pairs() {
  local pair
  need_arms
  [ ! -e "$OUT/pairs" ] || die "$OUT/pairs holds pairs already; a run is measured once, so name another <out>"
  mkdir -p "$OUT/run"
  bench_run_begin "$OUT/run" filtered-aggregate "$OUT" \
    "baseline,commit=$(cat "$OUT/baseline.commit"),binary=jvm,java=$(command -v "$JAVA")" \
    "candidate,commit=$(cat "$OUT/candidate.commit"),binary=jvm,java=$(command -v "$JAVA")"
  mkdir "$OUT/pairs" # only now: a run the ledger refused may be started again
  for ((pair = 1; pair <= PAIRS; pair++)); do
    log "pair $pair"
    if ((pair % 2)); then
      measure baseline "$pair" 1
      measure candidate "$pair" 2
    else
      measure candidate "$pair" 1
      measure baseline "$pair" 2
    fi
    if bench_ledger_enabled && [ "$(bench_tier)" = gate ] \
      && [ "$(python3 "$BENCH_LEDGER_PY" stop --run "$OUT/run" | tail -1)" = stop ]; then
      break
    fi
  done
}

judge() {
  bench_ledger_enabled || die "judging needs the ledger the pairs were recorded in: set SIRIX_BENCH_LEDGER"
  need_dir "$OUT/run" "run (run the time stage)"
  python3 "$BENCH_LEDGER_PY" judge --run "$OUT/run"
}

case "$STAGE" in
  build) build ;;
  count) count ;;
  time) time_pairs ;;
  judge) judge ;;
  all) build; count; time_pairs; judge ;;
  *) die "unknown stage: $STAGE" ;;
esac
