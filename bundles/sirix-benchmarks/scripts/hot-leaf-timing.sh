#!/usr/bin/env bash
# Counting and paired timing of the stored form of HOT leaves: main's slots against the sections of
# FMT-233 to FMT-236. What the sections make dearer, and by how much, is listed in
# docs/HOT_LEAF_SECTIONS.md#what-costs-more-than-on-main; the verdicts follow CONV-302.
#
#   hot-leaf-timing.sh <baseline commit> <candidate commit> <output directory> [stage ...]
#
# Both commits are full SHAs: the merge base with main, and the branch. The output directory should
# lie on the device whose cold reads and commits are of interest. The kit writes only below it, except
# for the results ledger, whose file you name. Without stages all of them run, in this order:
#
#   build    clones both commits and builds one benchmark jar per arm, with the candidate's benchmarks
#   stores   each arm loads the same order log: 8 value indexes, path, name, valid time, projection
#   answers  both arms answer 100 reads at the first and the last revision; stops unless they are equal
#   count    COUNT_RUNS processes per operation under `perf stat`: instructions, cycles and cache misses
#            in user mode, bytes allocated by the calling thread; prints the medians, old against new
#   commit   pairs: commits of 1 and of 200 records, each process on a fresh copy of its store
#   cold     pairs: every read once in a fresh process behind an eviction of the store
#   warm     pairs: every read repeated in an open store, first and last revision
#   load     pairs: the bulk load of the store with all its indexes, one process each
#   page     pairs: single operations on one leaf, for the usual and the worst leaves
#
# WHAT MATTERS MOST: `count` and `commit`. Encoding a leaf when it is written and unpacking it at its
# first change are the work main does not have. Then `cold`, where an earlier packed leaf lost
# (FMT-217), then `warm`. There the first revision reads packed leaves in place; leaves of the last one
# are merged from fragments and are ordinary slots in both arms. TEXT at the first revision is the
# dearest whole read known. `page` times single leaf operations far above their share of a query or a
# commit, and some are known to be slower: it explains a result and is recorded without a verdict.
#
# HOW LONG IT TOOK where the kit was tried, a virtual machine with four cores, on a store of 2,000
# records (RECORDS=2000 COMMITS=2) with one pair, READS="NUMBER RANGE", SHAPES=NUMBERS and
# OPERATIONS="FIND WRITE_ALL": build 175 s for both arms with a filled Gradle home, stores 12 s,
# answers 6 s, count 35 min (32 of them for the commits), commit 46 s, cold 25 s, warm 69 s, load 16 s
# and page 35 s for the pair. COUNTER=valgrind took up to seven minutes for the commits of one arm.
# That is no forecast for the default sizes: there are ten reads at two revisions, eleven operations on
# four leaves and up to MAX_ATTEMPTS pairs a stage, so run `count` first and look at the time of one
# pair of `commit`.
#
# This is a measurement, not a test: it never runs in CI or in a test suite. Run it alone on a quiet
# machine. A pair whose machine was busy before either of its processes is rejected and replaced.
# The ledger is named by SIRIX_BENCH_LEDGER and the machine needs an entry in docs/bench/CONDITIONS.md
# (CONV-303). Where timed processes belong on chosen cores, start the kit itself under `taskset -c`:
# every process inherits it. RUNNER, when set, is passed to the ledger as `--runner`. `build`,
# `stores`, `answers` and `count` need neither ledger nor entry.
#
# Environment:
#   RECORDS           records of the bulk load (default 100000)
#   COMMITS           commits of the stores behind it, each of RECORDS/200 records (default 20)
#   HEAP              heap of every measured process (default 3g)
#   PAIRS             a fixed number of pairs: a control run without a verdict. Unset: a gate run that
#                     stops by the rule of CONV-302 and is judged
#   MAX_ATTEMPTS      pairs of a gate run at most, rejected ones included (default 40)
#   MAX_BUSY_PERCENT  processor time in use that rejects a pair (default 5)
#   READS, REVISIONS, CHANGES, SHAPES, OPERATIONS
#                     subsets, separated by spaces, of what the stages run
#   COUNTER           perf (default) or valgrind, which works in a virtual machine without processor
#                     counters: it counts instructions, simulates the caches, leaves out the JIT
#                     compiler and is about fifty times slower; it needs gcc and valgrind.h
#   COUNT_RUNS        processes per arm and operation of `count` (default 5). Under valgrind most agreed
#                     within 1 %, but a point read has two compiled forms a tenth apart, in both arms:
#                     the JIT compiler sometimes drops a path string that is built for the query's
#                     filter, 384 bytes a read. Compare medians, and where the spread is large and the
#                     allocated bytes differ, run more processes. Delete both jars when the benchmark
#                     code changes, never one
#   PERF              the perf binary (default perf)
#   MIN_DISK_GB, MIN_MEMORY_GB
#                     free disk below the output directory and free memory the kit asks for
#                     (defaults 12 and 6)
#   GRADLE_USER_HOME  default <output directory>/gradle; naming the usual one saves the downloads but
#                     lets Gradle write there
#   GRADLE_ARGS       extra arguments of the two builds
#   JAVA_HOME         the JDK 25 that every process runs on, unless `java` on the path is one
#
set -Eeuo pipefail

if (($# < 3)); then
  sed -n '2,/^set -E/{/^set -E/d;s/^# \{0,1\}//;p}' "$0"
  exit 2
fi
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
# shellcheck source=/dev/null
. "$root/bundles/sirix-query/bench/common/bench-common.sh"
trap 'die "a command failed in line $LINENO"' ERR

old=$1
new=$2
mkdir -p "$3"
out=$(cd "$3" && pwd)
shift 3
stages=("$@")
((${#stages[@]})) || stages=(build stores answers count commit cold warm load page)

records=${RECORDS:-100000}
commits=${COMMITS:-20}
heap=${HEAP:-3g}
max_busy=${MAX_BUSY_PERCENT:-5}
max_attempts=${MAX_ATTEMPTS:-40}
counter=${COUNTER:-perf}
perf=${PERF:-perf}
count_runs=${COUNT_RUNS:-5}
read -r -a reads <<< "${READS:-NUMBER TEXT ABSENT RANGE SCAN PATH NAME VALID_TIME AGGREGATE RANGE_SUM}"
read -r -a revisions <<< "${REVISIONS:-first last}"
read -r -a changes <<< "${CHANGES:-1 200}"
read -r -a shapes <<< "${SHAPES:-NUMBERS RANDOM_TEXTS UNEVEN_TEXTS MANY_REFERENCES}"
read -r -a operations <<< "${OPERATIONS:-LOAD LOAD_AND_READ FIND MISS READ SCAN COMBINE FIRST_CHANGE NEXT_CHANGE WRITE_ALL WRITE_CHANGE}"
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
ledger=(python3 "$root/bundles/sirix-query/bench/common/bench_ledger.py")
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
  "-Djava.io.tmpdir=$out/tmp")
mkdir -p "$out/tmp"

# ------------------------------------------------------------------ guards

enough_room() { # stop before a stage that would run out of disk or memory
  local disk memory
  disk=$(df -Pk "$out" | awk 'NR==2 {printf "%d", $4 / 1048576}')
  memory=$(awk '/^MemAvailable:/ {printf "%d", $2 / 1048576}' /proc/meminfo)
  ((disk >= ${MIN_DISK_GB:-12})) \
    || die "$disk GB free on the disk of $out, the kit needs ${MIN_DISK_GB:-12} (MIN_DISK_GB)"
  ((memory >= ${MIN_MEMORY_GB:-6})) \
    || die "$memory GB of memory free, the kit needs ${MIN_MEMORY_GB:-6} (MIN_MEMORY_GB)"
}

need_stage() { # <file or directory> <stage that makes it>
  [[ -e $1 ]] || die "$1 is missing: run the stage \`$2\` first"
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
}

commit_of() { # <arm>
  if [[ $1 == baseline ]]; then echo "$old"; else echo "$new"; fi
}

# ------------------------------------------------------------------ build and stores

build_arm() { # <arm>
  local arm=$1 tree=$out/src-$1 jars
  [[ -f $out/$arm.jar ]] && return
  rm -rf "$tree"
  # A clone and not a work tree: a work tree would write into this repository.
  git clone --quiet --no-checkout --shared "$root" "$tree"
  git -C "$tree" checkout --quiet --detach "$(commit_of "$arm")"
  # Both arms run the candidate's benchmark code. The commit stays the arm's own.
  git -C "$tree" checkout --quiet "$new" -- "$sources/HotLeafAnswersMain.java" \
    "$sources/HotLeafCommitBenchmark.java" "$sources/HotLeafCountMain.java" \
    "$sources/HotLeafStoreBenchmark.java" "$sources/HotLeafStoreWork.java" \
    "$sources/HotLeafTimingBenchmark.java" "$sources/HotLeafWork.java" "$sources/WorkCounter.java"
  # shellcheck disable=SC2086
  GRADLE_USER_HOME=${GRADLE_USER_HOME:-$out/gradle} "$tree/gradlew" -p "$tree" --no-daemon --quiet \
    ${GRADLE_ARGS:-} :sirix-benchmarks:jmhJar > "$out/build-$arm.log" 2>&1 \
    || die "the build of $arm failed, see $out/build-$arm.log"
  jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$out/$arm.jar.part"
  mv "$out/$arm.jar.part" "$out/$arm.jar"
}

load_store() { # <arm> <new database directory> <commits>
  mkdir -p "$(dirname "$2")"
  "$java" "${flags[@]}" -Xms"$heap" -Xmx"$heap" -cp "$out/$1.jar" --source 25 "$out/HotLeafStores.java" \
    json "$2" "$records" "$3" > "$2.log" 2>&1 || die "the load of $2 failed, see $2.log"
}

stage_build() {
  build_arm baseline
  build_arm candidate
}

stage_stores() {
  local arm
  git -C "$root" show "$new:bundles/sirix-query/bench/hot-leaf-bytes/HotLeafStores.java" > "$out/HotLeafStores.java"
  for arm in baseline candidate; do
    need_stage "$out/$arm.jar" build
    if [[ ! -f $out/stores-$arm/complete ]]; then
      rm -rf "$out/stores-$arm"
      load_store "$arm" "$out/stores-$arm/orders" "$commits"
      echo "$records records, $commits commits" > "$out/stores-$arm/complete"
    fi
    log "$arm: $(du -sk "$out/stores-$arm/orders" | cut -f1) KB, $(cat "$out/stores-$arm/complete")"
  done
  sync
}

stage_answers() {
  local arm
  for arm in baseline candidate; do
    need_stage "$out/stores-$arm/complete" stores
    "$java" "${flags[@]}" -Xmx"$heap" -cp "$out/$arm.jar" io.sirix.benchmark.HotLeafAnswersMain \
      "$out/stores-$arm/orders" "$records" 2> "$out/answers-$arm.log" | grep '^answer ' > "$out/answers-$arm.txt" \
      || die "$arm gave no answers, see $out/answers-$arm.log"
  done
  cmp "$out/answers-baseline.txt" "$out/answers-candidate.txt" \
    || die "the arms answer differently, see $out/answers-*.txt: no timing means anything"
  log "both arms gave the same $(wc -l < "$out/answers-baseline.txt") answers"
}

# ------------------------------------------------------------------ counting

prepare_counter() {
  case $counter in
    perf)
      need_cmd "$perf" "or set COUNTER=valgrind"
      [[ $("$perf" stat -x, -e instructions:u true 2>&1) =~ (^|$'\n')[0-9] ]] \
        || warn "this machine counts no instructions; the columns will say so (COUNTER=valgrind counts them)"
      ;;
    valgrind)
      need_cmd valgrind
      need_cmd gcc
      cat > "$out/tmp/count.c" <<'C'
#include <valgrind/callgrind.h>
void count_start(void) { CALLGRIND_START_INSTRUMENTATION; }
void count_stop(void) { CALLGRIND_DUMP_STATS; CALLGRIND_STOP_INSTRUMENTATION; }
C
      gcc -shared -fPIC -O1 -o "$out/tmp/libcount.so" "$out/tmp/count.c" || die "count.c does not compile"
      ;;
    *) die "COUNTER is perf or valgrind, not $counter" ;;
  esac
}

count_pair() { # <subject> <operation> <repetitions> <warm-up calls>: both arms in turn
  local run arm
  for ((run = 1; run <= count_runs; run++)); do
    for arm in baseline candidate; do
      count_one "$arm" "$@" "$run"
    done
  done
}

count_one() { # <arm> <subject> <operation> <repetitions> <warm-up calls> <run>
  local arm=$1 name=$1-$2-$3-$6 database=$out/stores-$1/orders
  local command=("$java" "${flags[@]}" -XX:+UseSerialGC -Xbatch -Dsirix.hot.mergeDiag=false)
  local arguments=(io.sirix.benchmark.HotLeafCountMain "$2" "$3" "$4" "$5")
  if [[ $2 == commit ]]; then
    database=$out/tmp/count-store/orders
    fresh_copy "$arm" "$out/tmp/count-store"
  fi
  command+=("-Dsirix.hotLeaf.db=$database" "-Dsirix.hotLeaf.records=$records")
  if [[ $counter == perf ]]; then
    rm -f "$out/tmp/control" "$out/tmp/acknowledge"
    mkfifo "$out/tmp/control" "$out/tmp/acknowledge"
    "$perf" stat -x, -o "$count/$name.perf" --delay=-1 \
      --control="fifo:$out/tmp/control,$out/tmp/acknowledge" \
      -e instructions:u,cycles:u,cache-misses:u,L1-dcache-load-misses:u \
      "${command[@]}" -Xms"$heap" -Xmx"$heap" "-Dsirix.count.perf=$out/tmp/control,$out/tmp/acknowledge" \
      -cp "$out/$arm.jar" "${arguments[@]}" > "$count/$name.log" 2>&1 || die "$name failed, see $count/$name.log"
  else
    # The JVM reads registers in its signal handler, and compiles code while it runs.
    valgrind --tool=callgrind --cache-sim=yes --separate-threads=yes --instr-atstart=no \
      --callgrind-out-file="$out/tmp/$name" --smc-check=all \
      --vex-iropt-register-updates=allregs-at-mem-access "${command[@]}" -XX:UseAVX=2 -Xms512m -Xmx1g \
      "-Dsirix.count.valgrind=$out/tmp/libcount.so" -cp "$out/$arm.jar" "${arguments[@]}" \
      > "$count/$name.log" 2>&1 || die "$name failed, see $count/$name.log"
    # The calling thread wrote its part when the counter stopped, the others wrote theirs at the end.
    # Those of the JIT compiler are left out. Columns of `totals`: instructions, data reads and
    # writes, then misses of the first and of the last cache, each for code, reads and writes.
    # The status of grep -L says whether some file did match, which is no failure.
    { grep -L 'C2Compiler::compile_method\|Compile::Compile\|[^2]Compiler::compile_method' "$out/tmp/$name"* || true; } \
      | xargs awk '/^totals:/ {i += $2; first += $6 + $7; last += $9 + $10}
          END {printf "%d,,instructions:u\n%d,,cache-misses:u\n%d,,L1-dcache-load-misses:u\n", i, last, first}' \
        > "$count/$name.perf"
    rm -f "$out/tmp/$name"*
  fi
}

stage_count() {
  local shape operation read revision number
  need_stage "$out/stores-candidate/complete" stores
  ((count_runs > 0)) || die "COUNT_RUNS is a positive number, not $count_runs"
  prepare_counter
  count=$out/count
  rm -rf "$count"
  mkdir "$count"
  for shape in "${shapes[@]}"; do
    for operation in "${operations[@]}"; do
      case $operation in
        SCAN | COMBINE | WRITE_ALL) count_pair "$shape" "$operation" 200 15000 ;;
        *) count_pair "$shape" "$operation" 1000 60000 ;;
      esac
    done
  done
  for revision in "${revisions[@]}"; do
    for read in "${reads[@]}"; do
      case $read in
        NUMBER | TEXT | ABSENT) count_pair "$revision" "$read" 1000 40000 ;;
        *) count_pair "$revision" "$read" 20 400 ;;
      esac
    done
  done
  for number in "${changes[@]}"; do
    # A commit runs so much code that its compilation takes long; `compiling` shows what is left of it.
    case $counter-$number in
      perf-1) count_pair commit 1 200 3000 ;;
      perf-*) count_pair commit "$number" 40 400 ;;
      *-1) count_pair commit 1 20 200 ;;
      *) count_pair commit "$number" 5 30 ;;
    esac
  done
  python3 - "$count" <<'PY' | tee "$out/count.md"
"""Old against new per operation, from the lines of HotLeafCountMain and of perf."""
import re
import sys
from pathlib import Path
from statistics import median

EVENTS = ["instructions", "cycles", "cache-misses", "L1-dcache-load-misses"]


def figures(directory, arm):
    rows = {}
    for log in sorted(directory.glob(f"{arm}-*.log"), key=lambda path: path.stat().st_mtime):
        line = next(re.finditer(r"^count (.*)$", log.read_text(errors="replace"), re.M))[1]
        fields = dict(field.split("=", 1) for field in line.split())
        calls = int(fields["n"])
        row = {name: float(fields[name]) for name in ("allocated", "compiling")}
        for counted in log.with_suffix(".perf").read_text().splitlines():
            columns = counted.split(",")
            if len(columns) > 2 and columns[0].isdigit():
                # A processor with two kinds of cores counts each: cpu_core/cycles/u and cpu_atom/cycles/u.
                event = re.sub(r"^cpu_\w+/", "", columns[2]).split("/")[0].split(":")[0]
                row[event] = row.get(event, 0) + int(columns[0]) / calls
        runs, checks = rows.setdefault((fields["shape"], fields["operation"]), ([], set()))
        runs.append(row)
        checks.add(fields["check"])
    return {key: ({name: median(run[name] for run in runs) for name in runs[0]}, runs, checks)
            for key, (runs, checks) in rows.items()}


def spread(runs):
    counts = [run["instructions"] for run in runs if "instructions" in run]
    return f"{100 * (max(counts) / min(counts) - 1):.0f} %" if counts and min(counts) else "-"


def pair(old, new, name):
    if name not in old or name not in new:
        return "not counted"
    ratio = f" ({new[name] / old[name]:.2f})" if old[name] else ""
    return f"{old[name]:,.0f} → {new[name]:,.0f}{ratio}"


directory = Path(sys.argv[1])
old, new = figures(directory, "baseline"), figures(directory, "candidate")
print("Medians per call, main → branch (ratio). A ratio inside the spread of the instructions between the")
print("processes of one arm says nothing. The last column is the time the JIT compiler still worked during")
print("the whole count, which the processor's counters include.\n")
print("| Subject | Operation | " + " | ".join(EVENTS) + " | allocated bytes | spread | ms compiling |")
print("|---|---|" + "---:|" * (len(EVENTS) + 3))
different = []
for key, (before, runs_before, checks_before) in old.items():
    after, runs_after, checks_after = new[key]
    if len(checks_before | checks_after) != 1:
        different.append(key)
    print(f"| {key[0]} | {key[1]} | " + " | ".join(pair(before, after, event) for event in EVENTS)
          + " | " + pair(before, after, "allocated")
          + f" | {spread(runs_before)}, {spread(runs_after)}"
          + f" | {before['compiling']:.0f} → {after['compiling']:.0f} |")
if different:
    sys.exit(f"the arms gave different results for {different}")
PY
}

# ------------------------------------------------------------------ pairs

fresh_copy() { # <arm> <directory>: a copy of the arm's store that a process may change
  rm -rf "$2"
  mkdir -p "$2"
  cp -R "$out/stores-$1/orders" "$2/"
  sync "$2"
}

jmh() { # <arm> <result file> <database> <jmh arguments...>
  local arm=$1 result=$2 database=$3
  shift 3
  "$java" "${flags[@]}" -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap -Dsirix.hotLeaf.db=$database" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1 || die "a process failed, see ${result%.json}.log"
}

merge() { # <destination> <json files...>: one JSON array of all the results
  python3 - "$@" <<'PY'
import json
import sys
from pathlib import Path
rows = [row for name in sys.argv[2:] for row in json.loads(Path(name).read_text())]
Path(sys.argv[1]).write_text(json.dumps(rows))
PY
}

commas() {
  local IFS=,
  echo "$*"
}

measure() { # <stage> <arm> <pair>: the arm's processes of one pair, into $run/<pair>-<arm>.json
  local stage=$1 arm=$2 pair=$3 store=$out/stores-$2/orders read revision number name parts=()
  local part=$run/$pair-$arm
  case $stage in
    commit)
      for number in "${changes[@]}"; do
        fresh_copy "$arm" "$out/tmp/commit-store"
        jmh "$arm" "$part-$number.json" "$out/tmp/commit-store/orders" 'HotLeafCommitBenchmark.commit$' \
          -p changes="$number"
        parts+=("$part-$number.json")
      done
      rm -rf "$out/tmp/commit-store"
      ;;
    cold)
      for revision in "${revisions[@]}"; do
        for read in "${reads[@]}"; do
          name=$part-$revision-$read
          evict_paths "$store"
          jmh "$arm" "$name.json" "$store" 'HotLeafStoreBenchmark.cold$' -p read="$read" \
            -p revision="$revision" -p records="$records"
          parts+=("$name.json")
        done
      done
      ;;
    warm)
      jmh "$arm" "$part-all.json" "$store" 'HotLeafStoreBenchmark.warm$' -p read="$(commas "${reads[@]}")" \
        -p revision="$(commas "${revisions[@]}")" -p records="$records"
      parts=("$part-all.json")
      ;;
    page)
      jmh "$arm" "$part-all.json" "$store" 'HotLeafTimingBenchmark.leaf$' -p shape="$(commas "${shapes[@]}")" \
        -p operation="$(commas "${operations[@]}")"
      parts=("$part-all.json")
      ;;
    load)
      rm -rf "$out/tmp/load"
      local begin end
      begin=$(date +%s%N)
      load_store "$arm" "$out/tmp/load/orders" 0
      sync "$out/tmp/load"
      end=$(date +%s%N)
      echo $(((end - begin) / 1000000)) > "$part.ms"
      rm -rf "$out/tmp/load"
      return
      ;;
  esac
  merge "$part.json" "${parts[@]}"
}

import_pair() { # <stage> <arm> <pair> <position> [--rejected <reason>]
  local stage=$1 arm=$2 pair=$3 position=$4
  shift 4
  if [[ $stage == load ]]; then
    "${ledger[@]}" record --run "$run" --benchmark hotLeafBulkLoad --param records="$records" --metric wall \
      --unit ms --value "$(cat "$run/$pair-$arm.ms")" --arm "$arm" --pair "$pair" --position "$position" \
      --process "$pair" "$@"
  else
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-$arm.json" --arm "$arm" --pair "$pair" \
      --position "$position" --process "$pair" "$@"
  fi
}

pairs() { # <stage>
  local stage=$1 pair first second load rejected tier=gate limit=$max_attempts
  : "${SIRIX_BENCH_LEDGER:?name the results ledger (bundles/sirix-query/bench/common/README.md)}"
  need_stage "$out/stores-candidate/complete" stores
  need_stage "$out/answers-candidate.txt" answers
  # Single leaf operations are far above their share of the work, so no verdict is asked of them.
  if [[ -n ${PAIRS:-} || $stage == page ]]; then tier=control limit=${PAIRS:-10}; fi
  run=$out/$stage
  [[ -e $run ]] && die "$run exists: move the results of the earlier run away first"
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier "$tier" --kit jmh ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$old,binary=jvm,java=$java" --arm "candidate,commit=$new,binary=jvm,java=$java"
  for ((pair = 1; pair <= limit; pair++)); do
    enough_room
    if ((pair % 2)); then first=baseline second=candidate; else first=candidate second=baseline; fi
    rejected=()
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the first process")
    measure "$stage" "$first" "$pair"
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the second process")
    measure "$stage" "$second" "$pair"
    import_pair "$stage" "$first" "$pair" 1 "${rejected[@]}"
    import_pair "$stage" "$second" "$pair" 2 "${rejected[@]}"
    log "$stage: pair $pair done${rejected[1]:+, rejected: ${rejected[1]}}"
    [[ $tier == gate && $("${ledger[@]}" stop --run "$run" | tail -1) == stop ]] && break
  done
  if [[ $tier == gate ]]; then
    # A regression, or a run the ledger refuses to judge, fails the kit after all stages ran.
    "${ledger[@]}" judge --run "$run" || status=$?
  else
    "${ledger[@]}" commit --run "$run"
  fi
}

# ------------------------------------------------------------------ stages

status=0
[[ $(git -C "$root" rev-parse --verify --quiet "$old^{commit}") == "$old" ]] || die "$old is no full commit SHA of $root"
[[ $(git -C "$root" rev-parse --verify --quiet "$new^{commit}") == "$new" ]] || die "$new is no full commit SHA of $root"
need_cmd "$java"
"$java" --version 2> /dev/null | grep '^openjdk 25\|^java 25' > /dev/null || die "$java is not Java 25: set JAVA_HOME"
need_cmd python3
for stage in "${stages[@]}"; do
  case $stage in
    build | stores | answers | count | commit | cold | warm | load | page) ;;
    *) die "there is no stage $stage" ;;
  esac
done
for stage in "${stages[@]}"; do
  enough_room
  started=$SECONDS
  log "stage $stage"
  case $stage in
    build | stores | answers | count) "stage_$stage" ;;
    *) pairs "$stage" ;;
  esac
  log "stage $stage took $((SECONDS - started)) s"
done
exit "$status"
