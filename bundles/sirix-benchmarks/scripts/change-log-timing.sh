#!/usr/bin/env bash
# Paired timing and counting of the stored form of the projection change log (FMT-237, FMT-238):
# slabs of columns and flag blocks against the row slabs and flag rows of main. What the change makes
# more expensive, and why, is in docs/CHANGE_LOG_ENCODING.md#what-costs-more-than-before; the condition
# is that no read and no commit becomes measurably slower. The verdicts follow CONV-302.
#
#   change-log-timing.sh <output directory> [stage...]
#
# Without a stage all of them run in this order. Each can be started alone; `build` and `stores` have to
# have run before the others.
#
#   build    both arms in clones of this repository below the output directory
#   stores   the same store with each arm: a load of RECORDS records and REVISIONS commits of 200
#   answers  every read with each arm; stops unless all answers have the same bytes
#   count    every operation once under `perf stat` (instructions, cycles, cache misses, user mode) with
#            bytes allocated, slots and bytes stored, index leaves and older fragments merged, read calls and
#            bytes read; prints old against new into count.txt
#   steps    timed pairs: single steps, among them the worst cases of both structures: encoding and
#            decoding slabs, commits (write-*) and reads with empty caches (read-*) of nothing but a slab,
#            and lookups and maintenance of flags
#   reads    timed pairs: point, range, aggregate and record, warm and with empty caches, first and last
#            revision, and a last revision that the aggregates trail by 8 (reads the log)
#   writes   timed pairs: commits of 1, 200 and 5,000 records, a load of 20,000, and the maintenance of
#            the temporal aggregates from the log after each kind of commit
#   cold     timed pairs: the reads in a fresh process each, behind an eviction of the store's files
#
# Which stages matter most: `count` first. It sees changes far below the 4 % that timing can resolve, needs
# no quiet machine, and names the operations to look at. Then `writes`, because every commit of a resource
# with a temporal aggregate goes through the change log, then `reads`. `steps` tells which part is slow
# if one of them is; `cold` matters least, since a read touches at most one slot of the log.
#
# How long a stage took on four shared, busy cores with RECORDS=2000 REVISIONS=12 HEAP=1g: build 110 s,
# stores 8 s, answers 7 s, count 2,700 s with every operation, beside other jobs; and with one pair of
# QUICK=1, which is no measurement: steps 205 s, reads 325 s, writes 360 s, cold 50 s. Without QUICK a pair
# runs ten times the iterations and the stop rule wants 10 to 20 pairs, so that `reads` or `writes` can
# take ten hours there for 10 pairs. The time with the default store, a hundred times larger, was not
# measured. OPERATIONS narrows a stage down, such as OPERATIONS='^commit-' for the plain commits.
#
# This is a latency measurement, not a test: it never runs in CI. Run it alone on a quiet machine. A pair
# whose machine was busy before either process is recorded as rejected and replaced. The output directory
# must be on the device whose cold reads are of interest. The kit writes only below it: clones, Gradle
# home, stores, temporary files, results and, unless SIRIX_BENCH_LEDGER names another one, the ledger
# (ledger.jsonl). For results that a pull request cites, name the durable ledger of
# bundles/sirix-query/bench/common/README.md. A timed stage needs an entry for the machine in
# docs/bench/CONDITIONS.md (CONV-303).
#
# Environment:
#   CANDIDATE (HEAD), BASELINE (the merge base of the candidate and origin/main): the two commits
#   RECORDS (200000), REVISIONS (100): the store
#   HEAP (4g): heap of every process that is measured
#   CPUS: the processors they run on, as `taskset -c` takes them, such as 0-11 for the performance cores
#   PAIRS: run exactly this many pairs and give no verdict, for trying the kit. Default: the stop rule
#   MAX_ATTEMPTS (40), MAX_BUSY_PERCENT (5): pairs per stage, and what counts as a busy machine
#   OPERATIONS: only the operations whose name matches this extended regular expression
#   COUNTER (perf): `perf`, or `cachegrind` where the machine has no counters. That needs valgrind, takes
#     some fifty times as long, and simulates the caches; it knows no cycles
#   EVENTS (instructions:u,cycles:u,cache-misses:u,L1-dcache-load-misses:u): the events of `perf stat`
#   QUICK=1: a tenth of the iterations, for trying the kit
#   RUNNER: passed to the ledger as `--runner`; GRADLE_ARGS: more arguments for the two builds
#   JAVA_HOME: the JDK the build targets
# shellcheck disable=SC2317 # the stages are called by their names
set -euo pipefail

die() {
  printf 'change-log-timing: %s\n' "$*" >&2
  exit 1
}

if (($# < 1)) || [[ $1 == -* ]]; then
  sed -n '2,/^# shellcheck/{/^# shellcheck/!p}' "$0"
  exit 2
fi
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
candidate=$(git -C "$root" rev-parse --verify --quiet "${CANDIDATE:-HEAD}^{commit}") || die "no commit ${CANDIDATE:-HEAD}"
baseline=${BASELINE:-$(git -C "$root" merge-base origin/main "$candidate" || true)}
baseline=$(git -C "$root" rev-parse --verify --quiet "$baseline^{commit}") ||
  die "no merge base with origin/main; fetch it or name BASELINE"
[[ $baseline != "$candidate" ]] || die "baseline and candidate are the same commit $candidate"
mkdir -p "$1"
out=$(cd "$1" && pwd -P)
shift
stages=("$@")
((${#stages[@]})) || stages=(build stores answers count steps reads writes cold)

records=${RECORDS:-200000}
revisions=${REVISIONS:-100}
heap=${HEAP:-4g}
max_attempts=${MAX_ATTEMPTS:-40}
max_busy=${MAX_BUSY_PERCENT:-5}
counter=${COUNTER:-perf}
events=${EVENTS:-instructions:u,cycles:u,cache-misses:u,L1-dcache-load-misses:u}
wanted=${OPERATIONS:-.}
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
pin=()
[[ -z ${CPUS:-} ]] || pin=(taskset -c "$CPUS")
common=$root/bundles/sirix-query/bench/common
ledger=(python3 "$common/bench_ledger.py")
export SIRIX_BENCH_LEDGER=${SIRIX_BENCH_LEDGER:-$out/ledger.jsonl}
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
  -XX:-UsePerfData "-Djava.io.tmpdir=$out/tmp")
status=0
# Options for every JVM would reach both arms unseen.
unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS JDK_JAVA_OPTIONS
mkdir -p "$out/tmp"
# Crash logs go to the working directory.
cd "$out"

# ------------------------------------------------------------------ what the machine has to offer
gigabytes() { # of a heap size such as 4g or 1500m, rounded up
  case $1 in
    *[gG]) echo "${1%?}" ;;
    *[mM]) echo $(((${1%?} + 1023) / 1024)) ;;
    *) die "HEAP has to end in g or m: $1" ;;
  esac
}

require_room() { # <gigabytes of disk> <gigabytes of memory> <what for>
  local disk memory
  disk=$(($(df -Pk "$out" | awk 'NR == 2 {print $4}') / 1048576))
  memory=$(($(awk '/^MemAvailable:/ {print $2}' /proc/meminfo) / 1048576))
  ((disk >= $1)) || die "$3 needs $1 GB of free disk below $out, there are $disk. Stopped before it began."
  ((memory >= $2)) || die "$3 needs $2 GB of available memory, there are $memory. Lower HEAP (now $heap) or free some."
}

store_gigabytes() { # both stores and the copy a writing operation works on, with a margin
  echo $((2 + 3 * records * (1000 + 25 * revisions) / 1000000000))
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
}

# ------------------------------------------------------------------ build, stores, answers
commit_of() {
  if [[ $1 == baseline ]]; then echo "$baseline"; else echo "$candidate"; fi
}

build() {
  local arm tree gradle user=${GRADLE_USER_HOME:-$HOME/.gradle}
  require_room 8 5 "building both arms"
  # The build writes to a Gradle home of its own and only reads the downloads the user's one has.
  mkdir -p "$out/gradle-home"
  [[ -d $user/init.d ]] && cp -R "$user/init.d" "$out/gradle-home/"
  [[ -f $user/gradle.properties ]] && cp "$user/gradle.properties" "$out/gradle-home/"
  [[ -d $user/caches/modules-2 ]] && export GRADLE_RO_DEP_CACHE=$user/caches
  for arm in baseline candidate; do
    [[ -f $out/$arm.jar ]] && continue
    tree=$out/src-$arm
    if [[ ! -d $tree ]]; then
      # A clone that borrows this repository's objects: a work tree would be recorded in it.
      git clone --quiet --shared --no-checkout "$root" "$tree"
      git -C "$tree" checkout --quiet --detach "$(commit_of "$arm")"
      # Both arms run the candidate's benchmark code.
      git -C "$tree" checkout --quiet "$candidate" -- "$sources"/ChangeLog{Operations,StoreOperations,KitMain,Benchmark}.java
    fi
    # The wrapper would download its distribution again; use the one that is there.
    gradle=$tree/gradlew
    local version found
    version=$(sed -n 's/.*\(gradle-[0-9.]*\)-.*zip/\1/p' "$tree/gradle/wrapper/gradle-wrapper.properties")
    for found in "$user"/wrapper/dists/"$version"-*/*/"$version"/bin/gradle; do
      [[ -x $found ]] && gradle=$found
    done
    # shellcheck disable=SC2086
    GRADLE_USER_HOME=$out/gradle-home "$gradle" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} \
      :sirix-benchmarks:jmhJar > "$out/build-$arm.log" 2>&1 || die "the build of the $arm failed, see $out/build-$arm.log"
    local jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
    cp "${jars[0]}" "$out/$arm.jar"
  done
}

kit() { # <arm> <arguments of ChangeLogKitMain...>
  local arm=$1
  shift
  "${pin[@]}" "$java" "${flags[@]}" "-Xms$heap" "-Xmx$heap" -cp "$out/$arm.jar" io.sirix.benchmark.ChangeLogKitMain "$@"
}

need() { # <file or directory> <stage that makes it>
  [[ -e $1 ]] || die "$1 is missing: run the stage $2 first"
}

stores() {
  local arm
  require_room "$(store_gigabytes)" $(($(gigabytes "$heap") + 2)) "building the stores"
  for arm in baseline candidate; do
    need "$out/$arm.jar" build
    if [[ ! -f $out/store-$arm.ready ]]; then
      # What an interrupted run left below the output directory.
      rm -rf "$out/store-$arm"
      mkdir "$out/store-$arm"
      kit "$arm" build "$out/store-$arm" "$records" "$revisions" > "$out/store-$arm.log" 2>&1 ||
        die "the store of the $arm was not built, see $out/store-$arm.log"
      echo "$records records, $revisions revisions" > "$out/store-$arm.ready"
    fi
    [[ $(cat "$out/store-$arm.ready") == "$records records, $revisions revisions" ]] ||
      die "$out/store-$arm holds $(cat "$out/store-$arm.ready"); name RECORDS and REVISIONS as it was built, or another directory"
    echo "store of the $arm: $(du -sb "$out/store-$arm" | cut -f1) bytes"
  done
}

answers() {
  local arm
  for arm in baseline candidate; do
    need "$out/store-$arm.ready" stores
    kit "$arm" answers "$out/store-$arm" 2> "$out/answers-$arm.log" | grep '^warm-' > "$out/answers-$arm.txt" ||
      die "the $arm did not answer, see $out/answers-$arm.log"
  done
  cmp "$out/answers-baseline.txt" "$out/answers-candidate.txt" ||
    die "the arms answer differently: compare $out/answers-baseline.txt with $out/answers-candidate.txt. Nothing was timed."
  if grep -Ev '^warm-record-' "$out/answers-candidate.txt" | grep -q ' aggregates=0 '; then
    die "a grouped read was not answered from the temporal aggregates: the store does not measure them"
  fi
  echo "answers: $(wc -l < "$out/answers-candidate.txt") reads, the same bytes from both arms"
}

operations() { # <steps|reads|cold|writes>: the names that OPERATIONS leaves
  kit candidate operations "$1" 2> /dev/null | grep -E "$wanted" || true
}

# ------------------------------------------------------------------ counting
counted() { # <operation>: how many times it runs, and how many times before that
  local n warm
  case $1 in
    flags-found | flags-absent | rows-found | rows-absent) n=1000000 warm=1000000 ;;
    *code-*-5000 | *code-5000) n=300 warm=1500 ;;
    *code-*-200 | *code-200) n=3000 warm=15000 ;;
    flags-load-* | rows-load-*) n=30 warm=60 ;;
    # A few microseconds each: with fewer of them the compiler takes a good part of the counted time.
    *code-1 | flags-*-1 | rows-*-1) n=200000 warm=200000 ;;
    *code-* | flags-* | rows-*) n=20000 warm=30000 ;;
    # A split loads the small nodes beside its path. How many there are swings over hundreds of commits.
    write-*) n=3000 warm=300 ;;
    read-*) n=300 warm=1500 ;;
    load-*) n=5 warm=10 ;;
    *-insert-5000) n=10 warm=20 ;;
    commit-* | maintain-*) n=100 warm=200 ;;
    cold-*) n=1 warm=0 ;;
    *-point-* | *-record-*) n=500 warm=1500 ;;
    *) n=50 warm=150 ;;
  esac
  if [[ ${QUICK:-0} == 1 ]]; then
    n=$(((n + 9) / 10)) warm=$(((warm + 9) / 10))
  fi
  echo "$n $warm"
}

counting_flags=(-Xbatch -XX:+UseSerialGC -XX:CICompilerCount=2)

leaf_counters() { # <operation>: the option that counts leaves, for operations of a millisecond and more
  # It changes what the compiler makes of a lookup, by a quarter of its CPU time in one of the arms.
  case $1 in
    encode-* | decode-* | flags-* | rows-*) echo -Dsirix.hot.mergeDiag=false ;;
    *) echo -Dsirix.hot.mergeDiag=true ;;
  esac
}

under_perf() { # <arm> <operation> <operations> <warm-up>: a line of figures per operation
  local arm=$1 stat=$out/count/$1-$2.stat
  "$perf" stat -x, -e "$events" -o "$stat" --delay=-1 --control="fifo:$out/tmp/control,$out/tmp/ack" -- \
    "${pin[@]}" "$java" "${flags[@]}" "${counting_flags[@]}" "$(leaf_counters "$2")" "-Xms$heap" "-Xmx$heap" \
    "-Dsirix.changeLog.perfControl=$out/tmp/control" "-Dsirix.changeLog.perfAck=$out/tmp/ack" \
    -cp "$out/$arm.jar" io.sirix.benchmark.ChangeLogKitMain count "$out/store-$arm" "$2" "$3" "$4" \
    > "$out/count/$arm-$2.out" 2> "$out/count/$arm-$2.log" || die "counting $2 failed, see $out/count/$arm-$2.log"
  awk -F, -v n="$3" '$1 ~ /^[0-9.]+$/ {printf " %s=%.4f", $3, $1 / n}
    $1 ~ /^</ {print "unsupported " $3 > "/dev/stderr"; bad = 1} END {exit bad}' "$stat"
}

under_cachegrind() { # the difference of a run and one with twice as many operations more
  local arm=$1 n runs=()
  for n in "$3" $((3 * $3)); do
    valgrind --tool=cachegrind --cache-sim=yes --cachegrind-out-file=/dev/null --smc-check=all-non-file \
      --vex-iropt-register-updates=allregs-at-mem-access \
      "$java" "${flags[@]}" "${counting_flags[@]}" "$(leaf_counters "$2")" -XX:UseAVX=2 "-Xms$heap" "-Xmx$heap" -cp "$out/$arm.jar" \
      io.sirix.benchmark.ChangeLogKitMain count "$out/store-$arm" "$2" "$n" "$4" \
      > "$out/count/$arm-$2.out" 2> "$out/count/$arm-$2.log" || die "counting $2 failed, see $out/count/$arm-$2.log"
    runs+=("$(awk '/ I +refs:/ {i = $4} / D1 +misses:/ {d = $4} / LL misses:/ {l = $4}
      END {gsub(",", "", i); gsub(",", "", d); gsub(",", "", l); print i, d, l}' "$out/count/$arm-$2.log")")
  done
  echo "${runs[*]}" | awk -v n="$((2 * $3))" \
    '{printf " instructions=%.1f L1-misses=%.1f LL-misses=%.1f", ($4 - $1) / n, ($5 - $2) / n, ($6 - $3) / n}'
}

count() {
  local arm name figures n warm names
  need "$out/store-candidate.ready" stores
  require_room "$(store_gigabytes)" $(($(gigabytes "$heap") + 2)) "counting"
  case $counter in
    perf)
      perf=${PERF:-$(command -v perf || true)}
      [[ -x $perf ]] || die "perf is missing${perf:+ at $perf}: install it (linux-tools), name it in PERF, or set COUNTER=cachegrind"
      "$perf" stat -x, -e "$events" -o "$out/tmp/probe" -- true 2> "$out/tmp/probe.log" ||
        die "perf cannot count: $(tail -1 "$out/tmp/probe.log") (kernel.perf_event_paranoid has to be 2 or less)"
      ! grep -q '^<not supported>' "$out/tmp/probe" ||
        die "this machine has no counter for $(awk -F, '/^</ {printf "%s ", $3}' "$out/tmp/probe")(a virtual machine?). \
Set EVENTS to others, or COUNTER=cachegrind"
      rm -f "$out/tmp/control" "$out/tmp/ack"
      mkfifo "$out/tmp/control" "$out/tmp/ack"
      ;;
    cachegrind) command -v valgrind > /dev/null || die "COUNTER=cachegrind needs valgrind" ;;
    *) die "COUNTER is perf or cachegrind, not $counter" ;;
  esac
  mkdir -p "$out/count"
  : > "$out/count.raw"
  names=$(operations steps; operations reads; operations writes)
  for name in $names; do
    read -r n warm <<< "$(counted "$name")"
    for arm in baseline candidate; do
      figures=$("under_$counter" "$arm" "$name" "$n" "$warm") || die "no figures for $name, see $out/count"
      echo "$arm $(grep '^COUNT ' "$out/count/$arm-$name.out" | cut -d' ' -f2-)$figures" >> "$out/count.raw"
    done
  done
  python3 -I - "$out/count.raw" <<'PY' | tee "$out/count.txt"
import sys
from pathlib import Path

rows = {}
for line in Path(sys.argv[1]).read_text().splitlines():
    arm, name, *fields = line.split()
    rows.setdefault(name, {})[arm] = {key: float(value) for key, value in (field.split('=') for field in fields)}
print('Per operation, old -> new. A + marks what the candidate has more than 1 % and more than noise of.')
for name, arms in rows.items():
    old, new = arms['baseline'], arms['candidate']
    parts = []
    for key in old:
        if key == 'operations' or (not old[key] and not new[key]):
            continue
        # Below one unit, one per cent, or a few hundred instructions a difference says nothing. The unit
        # of the CPU time is a millisecond, which many of these operations stay far below.
        least = 200 if key.startswith(('instructions', 'cycles')) else 0.0005 if key.startswith('task-clock') else 1
        more = new[key] - old[key] > max(least, 0.01 * old[key])
        change = f' ({100 * (new[key] / old[key] - 1):+.0f} %)' if old[key] > 0 else ''
        parts.append(f"{key} {old[key]:.10g} -> {new[key]:.10g}{change}{' +' if more else ''}")
    print(f"{name}: {'; '.join(parts)}")
PY
}

# ------------------------------------------------------------------ timing
# The heap of a timed process is touched before its first operation (-XX:+AlwaysPreTouch), in both arms. Without
# it a read that allocates into heap memory no collection has freed yet takes one page fault for every 4 KB it
# allocates and a third more time, until the first large young collection; where that collection falls among the
# measured shots differs by arm and by process (warm-point-tail, 700 KB a read: +5 % and +10 % for an arm that does
# less work).
jmh() { # <arm> <result file> <jmh arguments...>
  local arm=$1 result=$2
  shift 2
  "${pin[@]}" "$java" "${flags[@]}" -Djmh.ignoreLock=true -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap -XX:+AlwaysPreTouch -Dsirix.changeLog.store=$out/store-$arm" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1 || die "a benchmark failed, see ${result%.json}.log"
}

merge() { # <destination> <json files...>: one JSON array of all the results
  python3 -I - "$@" <<'PY'
import json
import sys
from pathlib import Path
rows = [row for name in sys.argv[2:] for row in json.loads(Path(name).read_text())]
Path(sys.argv[1]).write_text(json.dumps(rows))
PY
}

list() { # names on standard input as one JMH parameter
  paste -sd, -
}

single() { # <arm> <result file> <names> <warm-up> <measured>: operations that need a preparation each
  local w=$4 i=$5
  if [[ ${QUICK:-0} == 1 ]]; then
    w=$(((w + 9) / 10)) i=$(((i + 9) / 10))
  fi
  jmh "$1" "$2" 'ChangeLogBenchmark.store$' -p "operation=$3" -wi "$w" -i "$i"
}

measure() { # <stage> <arm> <pair>: one arm's processes of one pair, into $run/<pair>-<arm>.json
  local stage=$1 arm=$2 pair=$3 base=$run/$3-$2 parts=() names name time=()
  case $stage in
    steps)
      [[ ${QUICK:-0} == 1 ]] && time=(-wi 2 -i 3 -w 100ms -r 100ms)
      jmh "$arm" "$base-steps.json" 'ChangeLogBenchmark.step$' -p "operation=$(list <<< "$measured")" "${time[@]}"
      parts=("$base-steps.json")
      ;;
    reads)
      names=$(grep -E -- '-(point|record)-' <<< "$measured" | list || true)
      [[ -z $names ]] || { single "$arm" "$base-light.json" "$names" 1500 1000 && parts+=("$base-light.json"); }
      names=$(grep -E -- '-(range|aggregate)-' <<< "$measured" | list || true)
      [[ -z $names ]] || { single "$arm" "$base-heavy.json" "$names" 100 100 && parts+=("$base-heavy.json"); }
      ;;
    writes)
      names=$(grep -Ev -- '-(5000|20000)$' <<< "$measured" | list || true)
      [[ -z $names ]] || { single "$arm" "$base-light.json" "$names" 100 200 && parts+=("$base-light.json"); }
      names=$(grep -E -- '-(5000|20000)$' <<< "$measured" | list || true)
      [[ -z $names ]] || { single "$arm" "$base-heavy.json" "$names" 10 10 && parts+=("$base-heavy.json"); }
      ;;
    cold)
      for name in $measured; do
        python3 "$common/evict.py" --verify "$out/store-$arm" > "$base-$name.evict" 2>&1 ||
          die "the files of $out/store-$arm stay in the page cache, see $base-$name.evict"
        jmh "$arm" "$base-$name.json" 'ChangeLogBenchmark.store$' -p "operation=$name" -wi 0 -i 1
        parts+=("$base-$name.json")
      done
      ;;
  esac
  merge "$base.json" "${parts[@]}"
}

campaign() { # <steps|reads|writes|cold>
  local name=$1 pair first second load rejected tier=gate last=$max_attempts verdict=0
  need "$out/store-candidate.ready" stores
  need "$out/answers-candidate.txt" answers
  require_room "$(store_gigabytes)" $(($(gigabytes "$heap") + 3)) "the stage $name"
  measured=$(operations "$name")
  if [[ -z $measured ]]; then
    echo "$name: no operation matches $wanted"
    return
  fi
  if [[ -n ${PAIRS:-} ]]; then
    tier=control last=$PAIRS
  fi
  run=$out/$name-$(date +%Y%m%dT%H%M%S)
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier "$tier" --kit jmh ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$baseline,binary=jvm,java=$java" --arm "candidate,commit=$candidate,binary=jvm,java=$java"
  for ((pair = 1; pair <= last; pair++)); do
    if ((pair % 2)); then first=baseline second=candidate; else first=candidate second=baseline; fi
    rejected=()
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the first process")
    measure "$name" "$first" "$pair"
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the second process")
    measure "$name" "$second" "$pair"
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-$first.json" --arm "$first" --pair "$pair" \
      --position 1 --process "$pair" "${rejected[@]}"
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-$second.json" --arm "$second" --pair "$pair" \
      --position 2 --process "$pair" "${rejected[@]}"
    [[ $tier == control ]] && continue
    [[ $("${ledger[@]}" stop --run "$run" | tail -1) == stop ]] && break
  done
  if [[ $tier == control ]]; then
    "${ledger[@]}" commit --run "$run"
    echo "$name: $last pairs recorded in $run, no verdict"
    return
  fi
  # A regression, or a run the ledger refuses to judge, fails the script after the other stages ran.
  "${ledger[@]}" judge --run "$run" | tee "$run/verdict.txt" || verdict=$?
  ((verdict == 0)) || status=$verdict
}

# ------------------------------------------------------------------ run
for stage in "${stages[@]}"; do
  case $stage in
    build | stores | answers | count | steps | reads | writes | cold) ;;
    *) die "unknown stage $stage" ;;
  esac
done
command -v python3 > /dev/null || die "python3 is missing"
"$java" -version > "$out/tmp/java" 2>&1 || die "no Java at $java, set JAVA_HOME"
if [[ -f $out/commits ]]; then
  [[ $(cat "$out/commits") == "$baseline $candidate" ]] ||
    die "$out belongs to the commits $(cat "$out/commits"), not $baseline $candidate: name another directory"
else
  echo "$baseline $candidate" > "$out/commits"
fi
echo "baseline $baseline, candidate $candidate, below $out"
# What a later stage lacks should not come out after an hour of building.
[[ ${stages[*]} == build ]] || require_room 1 $(($(gigabytes "$heap") + 3)) "what was asked for"
for stage in "${stages[@]}"; do
  begun=$SECONDS
  echo "== $stage"
  case $stage in
    steps | reads | writes | cold) campaign "$stage" ;;
    *) "$stage" ;;
  esac
  echo "== $stage took $((SECONDS - begun)) s"
done
exit "$status"
