#!/usr/bin/env bash
# Paired timing and counting of the node-history page (FMT-241): the slotted record page of the
# baseline against the page of runs of the candidate. What got more work and why is in
# docs/NODE_HISTORY_LAYOUT_STUDY.md#cost-against-main; the verdicts follow CONV-302.
#
#   node-history-timing.sh <baseline commit> <candidate commit> <output directory> [stage...]
#
# Both commits are full SHAs: the baseline is the merge base of the candidate with main
# (`git merge-base origin/main <candidate>`). The output directory must be on the device whose cold
# reads are of interest. Everything the kit writes is below it: a clone and a jar per arm, the
# stores, results and logs, and, unless the environment names another place, Gradle's home and the
# ledger. Remove the directory and nothing is left.
#
# Stages, in the order they run when none is named. Each can be started alone; what it needs from an
# earlier one is made first, and what is there is kept:
#
#   build    both arms, with the benchmark sources of the candidate
#   stores   the same stores with each arm (neither reads the other's files), and its answers to the
#            same reads and queries
#   answers  the answers of both arms must have the same bytes
#   count    every operation a fixed number of times under `perf stat` in user mode, and a table
#            old against new of instructions, cycles, cache misses, allocated and written bytes.
#            Counts resolve far less than the 4 % that timing can: run this one first
#   warm     alternating fresh-process pairs of the warm and the uncached reads
#   cold     the same for the first read of a process, behind an eviction of the store's files
#   commit   the same for commits of one and of 200 changes, for a load, and for single pages
#   alloc    allocated bytes per warm read, the allocation legs of the warm campaign (CONV-302). It
#            has a ledger run of its own only when started alone; `warm` includes it
#
# `count`, `warm` and `commit` matter most: the page is smaller and is not expanded on a read, so a
# cold read has the least to lose. Watch ALTERNATING and MIXED, the shapes with the most runs and
# lists per page, HISTORIES, in which every node has a long list of its own, SHARED, whose long lists
# have only their ends in common, which main compresses and the candidate does not, BURSTS, whose lists
# are the slowest to decode, and commitOne, which reads, unpacks and writes one page of the index.
# documentScan reads no node history. It is the control: a difference there comes from the machine or
# the build.
#
# This is a measurement, not a test: it never runs in CI or in a test suite. Run it alone on a quiet
# machine. A pair whose machine was busy before either of its processes is recorded as rejected and
# replaced. The machine needs an entry in docs/bench/CONDITIONS.md (CONV-303). A failed stage stops
# the kit with its reason; a regression lets the later campaigns run and fails the kit at the end.
#
# Environment:
#   SIZE               members of each store's array (default 300000)
#   SHAPES             default "READINGS ALTERNATING MIXED COUNTERS HISTORIES SHARED BURSTS"
#   HEAP               heap of every measured process (default 4g)
#   CPUS               a CPU list for `taskset`, such as the performance cores 0-11 (default: all)
#   MAX_BUSY_PERCENT   default 5           MAX_ATTEMPTS  default 40 pairs per campaign
#   PAIRS              a fixed number of pairs instead of the stop rule: a control run without
#                      verdicts, for trying the kit out
#   JMH_ARGS           extra JMH arguments of the timed processes, such as "-wi 1 -i 1"
#   COUNT_ROUNDS       processes per arm and operation of `count` (default 3; the median is shown)
#   COUNT_SCALE        percent of the operations that `count` runs (default 100); with much less the
#                      warm-up is too short, and what the first operations allocate shows as a change
#   PERF               the perf binary (default perf)
#   COUNT_EVENTS       perf events (default "instructions:u,cycles:u,cache-misses:u")
#   GRADLE_USER_HOME   default <output>/gradle, which downloads the dependencies again
#   GRADLE_ARGS        extra arguments of the two builds
#   JAVA_HOME          the JDK the build targets (25); the measured processes run on it
#   SIRIX_BENCH_LEDGER default <output>/ledger.jsonl; name the shared ledger for a run that counts as
#                      evidence. RUNNER is passed to the ledger as `--runner`
#
# How long a stage took on 4 shared cores with 16 GB, SIZE=20000, HEAP=2g, PAIRS=1, COUNT_ROUNDS=1 and
# COUNT_SCALE=10, with the first six stores (not a measurement; BURSTS adds about a sixth):
#   build 157 s   stores 247 s   answers 1 s   count 2153 s   warm 1981 s   cold 60 s   commit 351 s
#   alloc 83 s (with BURSTS)
# A run of `warm` without PAIRS ended there with exit status 2 after MAX_ATTEMPTS=10: too few pairs for
# a verdict on a busy machine.
# That container has no hardware counters: `count` ran there with COUNT_EVENTS=task-clock:u,page-faults:u,
# so the first run with the default events is the one on the measuring machine.
set -euo pipefail

usage() {
  awk 'NR > 1 { if (!/^#/) exit; print }' "$0"
  exit 2
}
fail() {
  echo "node-history-timing: $*" >&2
  exit 1
}

(($# >= 3)) || usage
old=$1
new=$2
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
for commit in "$old" "$new"; do
  [[ $commit =~ ^[0-9a-f]{40}$ ]] || fail "'$commit' is no full commit SHA"
  git -C "$root" cat-file -e "$commit^{commit}" 2> /dev/null || fail "this checkout has no commit $commit"
done
out=$(mkdir -p "$3" && cd "$3" && pwd)
case $out/ in "$root"/*) fail "the output directory must be outside the checkout $root" ;; esac
shift 3
stages=("$@")
((${#stages[@]})) || stages=(build stores answers count warm cold commit)
for stage in "${stages[@]}"; do
  [[ " build stores answers count warm cold commit alloc " == *" $stage "* ]] || fail "there is no stage '$stage'"
done

size=${SIZE:-300000}
read -r -a shapes <<< "${SHAPES:-READINGS ALTERNATING MIXED COUNTERS HISTORIES SHARED BURSTS}"
shape_list=$(IFS=,; echo "${shapes[*]}")
heap=${HEAP:-4g}
max_busy=${MAX_BUSY_PERCENT:-5}
max_attempts=${MAX_ATTEMPTS:-40}
pairs=${PAIRS:-}
read -r -a jmh_args <<< "${JMH_ARGS:-}"
rounds=${COUNT_ROUNDS:-3}
scale=${COUNT_SCALE:-100}
perf=${PERF:-perf}
events=${COUNT_EVENTS:-instructions:u,cycles:u,cache-misses:u}
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
common=$root/bundles/sirix-query/bench/common
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
export SIRIX_BENCH_LEDGER=${SIRIX_BENCH_LEDGER:-$out/ledger.jsonl}
export GRADLE_USER_HOME=${GRADLE_USER_HOME:-$out/gradle}
mkdir -p "$out/tmp" "$out/home"
export TMPDIR=$out/tmp
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
  -XX:-UsePerfData "-Djava.io.tmpdir=$out/tmp" "-Duser.home=$out/home")
# Options from the environment would change what is measured.
measured=(env -u JAVA_TOOL_OPTIONS -u _JAVA_OPTIONS -u JDK_JAVA_OPTIONS)
[[ -z ${CPUS:-} ]] || measured+=(taskset -c "$CPUS")
status=0

# ---------------------------------------------------------------------------------------- resources

heap_mb() {
  case $heap in
    *g) echo $((${heap%g} * 1024)) ;;
    *m) echo "${heap%m}" ;;
    *) fail "HEAP=$heap needs the form 4g or 4096m" ;;
  esac
}

heap_megabytes=$(heap_mb)

need() { # <megabytes of disk> <megabytes of memory> <stage>
  local disk memory
  disk=$(($(df -Pk "$out" | awk 'NR == 2 {print $4}') / 1024))
  memory=$(($(awk '/^MemAvailable:/ {print $2}' /proc/meminfo) / 1024))
  ((disk >= $1)) || fail "stage $3 needs $1 MB on the disk of $out, $disk MB are free"
  ((memory >= $2)) || fail "stage $3 needs $2 MB of memory, $memory MB are available; lower HEAP (now $heap)"
}

# A store takes up to 0.6 KB per member; counted as 1 KB, for two arms and one copy for commits.
store_mb() {
  echo $((size * 3 * ${#shapes[@]} / 1024 + 500))
}

# Checked before the first stage, which may take hours, for all that were asked for.
preflight() {
  local arm shape disk=0 memory=5000 stores=0
  for arm in baseline candidate; do
    is_built "$arm" || disk=$((disk + 3000))
    for shape in "${shapes[@]}"; do
      [[ -f $out/stores-$arm/$shape-$size-SLIDING_SNAPSHOT.ready ]] || stores=1
    done
  done
  if [[ ${stages[*]} != build ]]; then
    ((!stores)) || disk=$((disk + $(store_mb)))
    ((memory >= $heap_megabytes + 2000)) || memory=$(($heap_megabytes + 2000))
  fi
  need "$disk" "$memory" "'${stages[*]}'"
}

# ----------------------------------------------------------------------------------------- processes

run_java() { # <arm> <java arguments...>
  local arm=$1
  shift
  "${measured[@]}" "$java" "${flags[@]}" "-Dsirix.historyBench.dir=$out/stores-$arm" "$@"
}

jmh() { # <arm> <result file> <heap flags> <jmh arguments...>
  local arm=$1 result=$2 memory=$3
  shift 3
  run_java "$arm" -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} $memory -Dsirix.historyBench.dir=$out/stores-$arm" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1 ||
    fail "a benchmark process failed; its output is ${result%.json}.log"
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
}

merge() { # <destination> <json files...>: one JSON array of all the results
  python3 - "$@" << 'PY'
import json
import sys
from pathlib import Path
rows = [row for name in sys.argv[2:] for row in json.loads(Path(name).read_text())]
Path(sys.argv[1]).write_text(json.dumps(rows))
PY
}

# -------------------------------------------------------------------------------------------- stages

is_built() { # <arm>
  [[ -f $out/$1.jar && $(cat "$out/$1.commit" 2> /dev/null) == "$old $new" ]]
}

has_commits() { # <repository>
  git -C "$1" cat-file -e "$old^{commit}" 2> /dev/null && git -C "$1" cat-file -e "$new^{commit}" 2> /dev/null
}

build() {
  local arm commit tree jars
  for arm in baseline candidate; do
    [[ $arm == baseline ]] && commit=$old || commit=$new
    ! is_built "$arm" || continue
    need 6000 5000 build
    tree=$out/src-$arm
    # A clone, not a work tree: a work tree would write into the checkout's own .git directory. The
    # build asks git for the commit it is built from. Of a shallow checkout the clone is a copy, which
    # does not see commits that are made later.
    if ! has_commits "$tree"; then
      rm -rf "$tree"
      git clone --quiet --shared --no-checkout "$root" "$tree" > "$out/build-$arm.log" 2>&1 ||
        fail "cannot clone $root; the output is $out/build-$arm.log"
      has_commits "$tree" || fail "a clone of $root has not both commits: put each on a branch"
    fi
    git -C "$tree" checkout --quiet --force --detach "$commit"
    git -C "$tree" checkout --quiet "$new" -- "$sources"/NodeHistory{Stores,Benchmark,PageBenchmark,AnswersMain,CountMain}.java
    # shellcheck disable=SC2086
    "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} :sirix-benchmarks:jmhJar \
      > "$out/build-$arm.log" 2>&1 || fail "the build of $arm failed; its output is $out/build-$arm.log"
    jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
    cp "${jars[0]}" "$out/$arm.jar"
    echo "$old $new" > "$out/$arm.commit"
    rm -rf "$out/stores-$arm" "$out/answers-$arm" "$out"/count-* # made by another build
  done
}

answers_of() { # <arm> <shape>: builds the store when it is missing
  local file=$out/answers-$1/$2-$size.txt
  if [[ ! -f $file ]]; then
    mkdir -p "$out/answers-$1" "$out/stores-$1"
    run_java "$1" "-Xmx$heap" -cp "$out/$1.jar" io.sirix.benchmark.NodeHistoryAnswersMain \
      "$out/stores-$1" "$size" SLIDING_SNAPSHOT "$2" "$file.part" > "$out/answers-$1/$2-$size.log" 2>&1 ||
      fail "$1 does not answer over $2; its output is $out/answers-$1/$2-$size.log"
    mv "$file.part" "$file"
  fi
}

stores() {
  build
  local arm shape
  for arm in baseline candidate; do
    for shape in "${shapes[@]}"; do
      if [[ ! -f $out/stores-$arm/$shape-$size-SLIDING_SNAPSHOT.ready ]]; then
        need "$(store_mb)" "$(($heap_megabytes + 2000))" stores
      fi
      answers_of "$arm" "$shape"
    done
  done
}

answers() {
  stores > "$out/stores.txt"
  local shape
  for shape in "${shapes[@]}"; do
    cmp "$out/answers-baseline/$shape-$size.txt" "$out/answers-candidate/$shape-$size.txt" ||
      fail "the arms answer differently over $shape; nothing that follows would mean anything"
    echo "$shape: $(wc -l < "$out/answers-candidate/$shape-$size.txt") lines, the same bytes from both arms"
  done
}

perf_works() {
  command -v "$perf" > /dev/null || fail "stage count needs perf (package linux-tools or linux-perf)"
  local report
  report=$("$perf" stat -x, -e "$events" true 2>&1) ||
    fail "perf cannot count '$events'; /proc/sys/kernel/perf_event_paranoid must be 2 or less: $report"
  if grep -q '<not supported>' <<< "$report"; then
    fail "this machine has no counter for one of '$events' (a virtual machine?): $report"
  fi
}

# operation, shapes ("stores" for every shape), warm-up operations, counted operations. Reads and pages
# repeat their warm-up until the JIT compiler rests.
count_plan=(
  "pointRead stores 400000 1000000" "pointReadFirst stores 400000 1000000"
  "rangeRead stores 300 600" "rangeReadFirst stores 300 600"
  "countAll stores 8 6" "changeRevisions stores 20000 20000" "allTimes stores 200 200"
  "documentScan stores 8 6"
  "uncachedPointRead stores 400 400" "uncachedCountAll stores 8 6"
  "commitOne stores 300 400" "commitMany stores 100 40" "bulkLoad stores 4 4"
  "encodePage FRAGMENT,RUNS,ALTERNATING,DISTINCT,LONG_LISTS,LONG_DISTINCT 6000 1000"
  "decodePage FRAGMENT,RUNS,ALTERNATING,DISTINCT,LONG_LISTS,LONG_DISTINCT 20000 20000"
)

count_one() { # <arm> <operation> <shape> <warm-up> <operations> <file without ending>
  local control=$out/tmp/control acknowledgement=$out/tmp/acknowledgement
  rm -f "$control" "$acknowledgement"
  mkfifo "$control" "$acknowledgement"
  # Compilation in the foreground and one collector thread: the counts of two runs then agree.
  "$perf" stat -x, -o "$6.perf" -e "$events" -D -1 --control "fifo:$control,$acknowledgement" -- \
    "${measured[@]}" "$java" "${flags[@]}" "-Dsirix.historyBench.dir=$out/stores-$1" -Xbatch -XX:+UseSerialGC \
    "-Xms$heap" "-Xmx$heap" -cp "$out/$1.jar" io.sirix.benchmark.NodeHistoryCountMain \
    "$2" "$3" "$size" "$4" "$5" "$control" "$acknowledgement" > "$6.log" 2>&1 ||
    fail "counting $2 over $3 with $1 failed; its output is $6.log"
  grep '^counted ' "$6.log" > "$6.txt" || fail "$6.log has no counted line"
}

count() {
  perf_works
  answers > /dev/null
  need "$(store_mb)" "$(($heap_megabytes + 2000))" count
  local entry operation where warm operations shape round arm list run=$out/count-$size
  mkdir -p "$run"
  for entry in "${count_plan[@]}"; do
    read -r operation where warm operations <<< "$entry"
    warm=$((warm * scale / 100 + 1))
    operations=$((operations * scale / 100 + 1))
    [[ $where == stores ]] && list=$shape_list || list=$where
    for shape in ${list//,/ }; do
      for ((round = 1; round <= rounds; round++)); do
        for arm in baseline candidate; do
          [[ -f $run/$operation.$shape.$round.$arm.txt ]] ||
            count_one "$arm" "$operation" "$shape" "$warm" "$operations" "$run/$operation.$shape.$round.$arm"
        done
      done
    done
  done
  python3 "$root/bundles/sirix-benchmarks/scripts/node_history_counts.py" "$run" | tee "$out/count.txt"
}

measure() { # <campaign> <arm> <pair>: one arm's processes of one pair, into $run/<pair>-<arm>.json
  local campaign=$1 arm=$2 base=$run/$3-$2 shape parts=() memory="-Xms$heap -Xmx$heap"
  local store=(-p "size=$size" -p versioning=SLIDING_SNAPSHOT)
  case $campaign in
    warm)
      jmh "$arm" "$base-read.json" "$memory" "${jmh_args[@]}" "${store[@]}" -p "shape=$shape_list" \
        'NodeHistoryBenchmark.(pointRead|rangeRead|countAll|changeRevisions|allTimes|documentScan)$'
      jmh "$arm" "$base-uncached.json" "$memory" "${jmh_args[@]}" "${store[@]}" -p "shape=$shape_list" \
        'NodeHistoryBenchmark.(uncachedPointRead|uncachedCountAll)$'
      parts=("$base-read.json" "$base-uncached.json")
      ;;
    cold)
      # One process per read and store, each behind an eviction of that arm's stores.
      local read
      for shape in "${shapes[@]}"; do
        for read in coldPointRead coldCountAll; do
          python3 "$common/evict.py" --verify "$out/stores-$arm" > "$base-$shape-$read.evict" 2>&1 ||
            fail "the store files cannot be evicted: $base-$shape-$read.evict"
          jmh "$arm" "$base-$shape-$read.json" "$memory" "${store[@]}" -p "shape=$shape" "NodeHistoryBenchmark.$read\$"
          parts+=("$base-$shape-$read.json")
        done
      done
      ;;
    commit)
      jmh "$arm" "$base-store.json" "$memory" "${jmh_args[@]}" "${store[@]}" -p "shape=$shape_list" \
        'NodeHistoryBenchmark.(commitOne|commitMany|bulkLoad)$'
      jmh "$arm" "$base-page.json" "$memory" "${jmh_args[@]}" 'NodeHistoryPageBenchmark'
      parts=("$base-store.json" "$base-page.json")
      ;;
  esac
  merge "$base.json" "${parts[@]}"
}

begin() { # <campaign>
  run=$out/$1
  [[ ! -e $run ]] || fail "$run holds an earlier campaign; a run is judged once: move it away to measure again"
  mkdir "$run"
  python3 "$common/bench_ledger.py" begin --out "$run" --tier "$([[ -n $pairs ]] && echo control || echo gate)" \
    --kit jmh ${RUNNER:+--runner "$RUNNER"} --arm "baseline,commit=$old,binary=jvm,java=$java" \
    --arm "candidate,commit=$new,binary=jvm,java=$java"
}

allocation_legs() {
  local arm
  for arm in baseline candidate; do
    # The settings are those of CONV-302. Compilation in the foreground and warm-up iterations as long
    # as the measured ones (-wbs) make the figure the same in every process.
    jmh "$arm" "$run/alloc-$arm.json" "-Xmx3g -Xbatch -XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC \
-XX:-DoEscapeAnalysis -XX:-UseJVMCICompiler" 'NodeHistoryBenchmark.pointRead$' -p "size=$size" \
      -p versioning=SLIDING_SNAPSHOT -p "shape=$shape_list" -bm ss -bs 100000 -wbs 100000 -wi 3 -i 3 -prof gc
    python3 "$root/bundles/sirix-benchmarks/scripts/node_history_counts.py" --leg "$run/alloc-$arm.json" ||
      fail "the allocation leg of $arm is not usable"
    python3 "$common/bench_ledger.py" import-jmh --run "$run" --json "$run/alloc-$arm.json" --arm "$arm" --process 1 \
      --allocation-leg
  done
}

campaign() { # <warm|cold|commit>
  local name=$1 pair first second load rejected arm position
  answers > /dev/null
  need "$(store_mb)" "$(($heap_megabytes + 2000))" "$name"
  begin "$name"
  for ((pair = 1; pair <= ${pairs:-$max_attempts}; pair++)); do
    if ((pair % 2)); then first=baseline second=candidate; else first=candidate second=baseline; fi
    rejected=()
    for arm in "$first" "$second"; do
      load=$(busy)
      ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the process of $arm")
      measure "$name" "$arm" "$pair"
    done
    position=1
    for arm in "$first" "$second"; do
      python3 "$common/bench_ledger.py" import-jmh --run "$run" --json "$run/$pair-$arm.json" --arm "$arm" \
        --pair "$pair" --position "$position" --process "$pair" "${rejected[@]}"
      position=2
    done
    if [[ -z $pairs && $(python3 "$common/bench_ledger.py" stop --run "$run" | tail -1) == stop ]]; then
      break
    fi
  done
  [[ $name != warm ]] || allocation_legs
  finish
}

finish() {
  if [[ -n $pairs ]]; then
    python3 "$common/bench_ledger.py" commit --run "$run"
    python3 "$root/bundles/sirix-benchmarks/scripts/node_history_counts.py" --pairs "$run"
  else
    # A regression, or a run the ledger refuses to judge, fails the kit after the other campaigns.
    python3 "$common/bench_ledger.py" judge --run "$run" || status=$?
  fi
}

alloc() {
  answers > /dev/null
  need "$(store_mb)" 5000 alloc
  begin alloc
  allocation_legs
  python3 "$common/bench_ledger.py" commit --run "$run"
  python3 "$root/bundles/sirix-benchmarks/scripts/node_history_counts.py" --pairs "$run"
}

# In braces, so that the shell has read all of it: this file may change while a stage runs for hours.
{
  preflight
  for stage in "${stages[@]}"; do
    begun=$SECONDS
    echo "== $stage"
    case $stage in
      warm | cold | commit) campaign "$stage" ;;
      *) "$stage" ;;
    esac
    echo "== $stage took $((SECONDS - begun)) s" | tee -a "$out/stages.txt"
  done
  exit "$status"
}
