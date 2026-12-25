#!/usr/bin/env bash
# Proof that temporal aggregates in narrow columns (FMT-601 to FMT-605) slow down neither reads nor
# commits: the build before them against the build with them, on stores with the same content. The
# list of what costs more, and why, is in docs/TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main;
# the verdicts follow CONV-302.
#
#   temporal-aggregate-timing.sh <directory> [stage...]
#
# Without a stage, all of them run in this order. Each one can be started alone once the stages
# before the empty line have run. These three skip what is there already; `count` replaces the figures
# of the operations it runs and prints the table of all figures in <directory>/count.
#
#   build    both arms, from git, into <directory>/<arm>.jar
#   stores   the same stores with each arm; the two forms cannot read each other's files
#   answers  both arms answer every query with the same bytes, or the kit stops here
#
#   count    every operation once under `perf stat` (user mode), and a table old against new:
#            instructions, cycles, cache misses, bytes allocated, chunks read, bytes stored, and the
#            read calls and bytes of a cold read
#   warm     timed pairs: reads with warm caches
#   cold     timed pairs: reads after the page cache was evicted, in a warm process
#   write    timed pairs: commits of 1 and 200 records, their publication, and a bulk load
#
# Start with `count`: it takes minutes, does not need a quiet machine as much as the timing does, and
# sees a change far below the 4 % that a timing campaign resolves. Then `warm` and `write` matter
# most.
#
# Durations on 4 processors with TIER=t100k, without processor counters: build 3 to 4 min, stores 6 to
# 8 min, answers 25 s, count 10 to 13 min with COUNT_SECONDS=6 and COUNT_SCALE=5. Counters double `count`,
# because each operation then runs once more under perf.
#
# The kit writes only below <directory>. That includes the two source trees (shared clones, not work
# trees), Gradle's home, temporary files and, unless SIRIX_BENCH_LEDGER names another one, the
# results ledger. It never runs in CI or in a test suite. Run it alone on a quiet machine: a pair
# whose machine was busy before either of its processes is recorded as rejected and replaced. The
# machine needs an entry in docs/bench/CONDITIONS.md (CONV-303), or RUNNER.
#
# Environment:
#   BASELINE, CANDIDATE  commits; default: merge base of origin/main and HEAD, and HEAD. Fixed by
#                        the first stage that runs in <directory>
#   TIER                 Supply History 1 tier: t100k (default), t25k or development
#   SIZES                rows of the commit stores, default "1500 20000"; the first is the worst case
#   HEAP                 heap of every measured process, default 4g
#   CPUS                 processors of the measured processes; default: the performance cores of a
#                        hybrid processor, otherwise all
#   ONLY                 regular expression; `count`, `warm`, `cold` and `write` run matching operations
#   EVENTS               events of `count`, default instructions:u,cycles:u,cache-misses:u,L1-dcache-load-misses:u
#   COUNT_SECONDS        warm-up of a counted process, default 15;  COUNT_SCALE  divides its runs
#   PERF                 the perf binary, default perf
#   MIN_PAIRS, MAX_PAIRS pairs of a campaign, default 10 (the least CONV-302 allows) and 40; fewer
#                        than 10 only test the kit, and no verdict is given
#   JMH_WARM, JMH_COLD, JMH_WRITE, JMH_BATCH, JMH_LOAD  JMH arguments of the campaigns; commits of 200 records
#                        and bulk loads have their own
#   MAX_BUSY_PERCENT     default 5
#   MIN_FREE_GIB         free disk space below which no stage starts, default 25
#   RUNNER               passed to the ledger as `--runner`
#   JAVA_HOME            the JDK the build targets; the measured processes run on it
#   GRADLE_ARGS          extra arguments of the two builds
set -euo pipefail

fail() {
  echo "temporal-aggregate-timing: $*" >&2
  exit 1
}

if (($# < 1)) || [[ $1 == -* ]]; then
  sed -n '2,/^set -euo/p' "$0" | sed '$d'
  exit 2
fi
root=$(cd "$(dirname "$0")" && git rev-parse --show-toplevel)
mkdir -p "$1"
out=$(cd "$1" && pwd -P)
shift
stages=("$@")
((${#stages[@]})) || stages=(build stores answers count warm cold write)
for stage in "${stages[@]}"; do
  [[ $stage =~ ^(build|stores|answers|count|warm|cold|write)$ ]] || fail "unknown stage '$stage'"
done

arms=(baseline candidate)
tier=${TIER:-t100k}
read -r -a sizes <<< "${SIZES:-1500 20000}"
heap=${HEAP:-4g}
only=${ONLY:-.}
min_pairs=${MIN_PAIRS:-10}
max_pairs=${MAX_PAIRS:-40}
max_busy=${MAX_BUSY_PERCENT:-5}
min_free=${MIN_FREE_GIB:-25}
perf=${PERF:-perf}
events=${EVENTS:-instructions:u,cycles:u,cache-misses:u,L1-dcache-load-misses:u}
count_scale=${COUNT_SCALE:-1}
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
java=$(command -v "$java") || fail "no java; set JAVA_HOME to the JDK the build targets"
export SIRIX_BENCH_LEDGER=${SIRIX_BENCH_LEDGER:-$out/ledger.jsonl}
export TMPDIR=$out/tmp
mkdir -p "$TMPDIR"
ledger=(python3 "$root/bundles/sirix-query/bench/common/bench_ledger.py")
evict=$root/bundles/sirix-query/bench/common/evict.py
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
  -XX:-UsePerfData "-Djava.io.tmpdir=$out/tmp")
kit=io.sirix.benchmark.TemporalAggregateKitMain
sh1=io.sirix.query.bench.bitemporal
jmh_sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
sh1_sources=bundles/sirix-query/src/main/java/io/sirix/query/bench/bitemporal

cpus=${CPUS:-$(cat /sys/devices/cpu_core/cpus 2> /dev/null || true)}
pin=()
[[ -z $cpus ]] || pin=(taskset -c "$cpus")

gib() { # <heap size as java takes it>
  local number=${1%[gGmM]}
  case $1 in
    *[gG]) echo "$number" ;;
    *[mM]) echo $(((number + 1023) / 1024)) ;;
    *) fail "HEAP must end in g or m: $1" ;;
  esac
}

capacity() {
  local free available needed
  free=$(($(df --output=avail -B1048576 "$out" | tail -1) / 1024))
  ((free >= min_free)) || fail "$free GiB free at $out, but the kit needs $min_free (MIN_FREE_GIB)"
  available=$(($(awk '/^MemAvailable:/{print $2}' /proc/meminfo) / 1048576))
  needed=$(($(gib "$heap") + 3))
  ((available >= needed)) || fail "$available GiB memory available, but a process with HEAP=$heap needs $needed"
}

requirements() {
  local tool
  for tool in git python3 awk taskset flock; do
    command -v "$tool" > /dev/null || fail "$tool is missing"
  done
  local needed found
  needed=$(sed -n 's/.*JavaLanguageVersion\.of(\([0-9]*\)).*/\1/p' "$root/build.gradle" | head -1)
  found=$("$java" -XshowSettings:properties -version 2>&1 | awk '$1 == "java.specification.version" {print $3}')
  ((found >= needed)) || fail "$java is Java $found, but the build targets Java $needed; set JAVA_HOME"
  if [[ ! -f $out/commits ]]; then
    local base head
    base=$(git -C "$root" rev-parse --verify --quiet \
      "${BASELINE:-$(git -C "$root" merge-base origin/main HEAD)}^{commit}") || fail "unknown BASELINE"
    head=$(git -C "$root" rev-parse --verify --quiet "${CANDIDATE:-HEAD}^{commit}") || fail "unknown CANDIDATE"
    [[ $base != "$head" ]] || fail "baseline and candidate are the same commit $base"
    echo "$base $head $tier ${sizes[*]}" > "$out/commits"
  fi
  local stored_sizes stored_tier
  read -r old new stored_tier stored_sizes < "$out/commits"
  [[ $stored_tier == "$tier" && $stored_sizes == "${sizes[*]}" ]] ||
    fail "$out was started with TIER=$stored_tier SIZES='$stored_sizes'; use another directory for other stores"
}

need() { # <stage>...: these must have been completed in this directory
  local stage
  for stage in "$@"; do
    [[ -f $out/$stage.done ]] || fail "run stage '$stage' first: $0 $out $stage"
  done
}

run_java() { # <arm> <arguments...>
  local arm=$1
  shift
  "${pin[@]}" "$java" "${flags[@]}" "-Dsirix.bitemporal.root=$out" -cp "$out/$arm.jar" "$@"
}

stage_build() {
  local arm commit tree home=${GRADLE_USER_HOME:-$HOME/.gradle} gradle_home=$out/gradle-home
  mkdir -p "$gradle_home"
  # Downloads that are there already are read, but nothing is written outside of the directory.
  [[ ! -d $home/caches/modules-2 ]] || export GRADLE_RO_DEP_CACHE=$home/caches
  for shared in init.d gradle.properties; do
    [[ ! -e $home/$shared || -e $gradle_home/$shared ]] || ln -s "$home/$shared" "$gradle_home/$shared"
  done
  [[ ! -d $home/wrapper || -d $gradle_home/wrapper ]] || cp -r "$home/wrapper" "$gradle_home/wrapper"
  for arm in "${arms[@]}"; do
    [[ ! -f $out/$arm.jar ]] || continue
    commit=$([[ $arm == baseline ]] && echo "$old" || echo "$new")
    tree=$out/src-$arm
    rm -rf "$tree"
    git clone --quiet --shared --no-checkout "$root" "$tree"
    git -C "$tree" checkout --quiet --detach "$commit"
    # Both arms run the same benchmark code, that of the candidate.
    git -C "$tree" checkout --quiet "$new" -- "$jmh_sources/TemporalAggregateBenchmark.java" \
      "$jmh_sources/TemporalAggregateKitMain.java" "$jmh_sources/TemporalAggregateOperation.java" \
      "$jmh_sources/TemporalAggregateStores.java" "$sh1_sources/BitemporalCampaign.java" \
      "$sh1_sources/BitemporalGenerateMain.java" "$sh1_sources/BitemporalSirixLoadMain.java" \
      "$sh1_sources/BitemporalSirixRunMain.java"
    echo "building $arm $commit"
    # shellcheck disable=SC2086
    GRADLE_USER_HOME=$gradle_home "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} \
      :sirix-benchmarks:jmhJar > "$out/build-$arm.log" 2>&1 || fail "the build of $arm failed: $out/build-$arm.log"
    local jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
    cp "${jars[0]}" "$out/$arm.jar.part"
    mv "$out/$arm.jar.part" "$out/$arm.jar"
  done
}

store() { # <arm> <name> <command...>: runs a command that builds a store, unless it has succeeded
  local arm=$1 name=$2
  shift 2
  [[ ! -f $out/stores-$arm/$name.done ]] || return 0
  rm -rf "$out/stores-$arm/${name:?}"
  echo "building store $name with $arm"
  "$@" > "$out/stores-$arm/$name.log" 2>&1 || fail "store $name of $arm failed: $out/stores-$arm/$name.log"
  touch "$out/stores-$arm/$name.done"
}

load_sh1() { # <arm>
  run_java "$1" "-Xmx$heap" "$sh1.BitemporalSirixLoadMain" "$tier" "$out/sh1-events/events.jsonl" "$out/stores-$1/sh1"
  run_java "$1" "-Xmx$heap" "$kit" settle "$out/stores-$1"
}

stage_stores() {
  local arm name size
  need build
  if [[ ! -f $out/sh1-events/manifest.json ]]; then
    rm -rf "$out/sh1-events"
    run_java candidate "$sh1.BitemporalGenerateMain" "$tier" "$out/sh1-events"
  fi
  for arm in "${arms[@]}"; do
    mkdir -p "$out/stores-$arm"
    store "$arm" sh1 load_sh1 "$arm"
    for name in day single deltas "${sizes[@]/#/commit-}"; do
      store "$arm" "$name" run_java "$arm" "-Xmx$heap" "$kit" build "$out/stores-$arm" "$name"
    done
  done
  echo "bytes of the stores:"
  for arm in "${arms[@]}"; do
    (cd "$out/stores-$arm" && du -sb -- sh1 day single deltas | awk -v arm="$arm" '{printf "  %-10s %-8s %d\n", arm, $2, $1}')
  done
}

stage_answers() {
  local arm
  need build stores
  for arm in "${arms[@]}"; do
    rm -rf "$out/answers-$arm"
    run_java "$arm" "-Xmx$heap" "$kit" answers "$out/stores-$arm" "$out/answers-$arm" sh1 day single deltas \
      > "$out/answers-$arm.log" 2>&1 || fail "answers of $arm failed: $out/answers-$arm.log"
  done
  diff -rq "$out/answers-baseline" "$out/answers-candidate" ||
    fail "THE ARMS ANSWER DIFFERENTLY: diff -r $out/answers-baseline $out/answers-candidate"
  echo "both arms give the same $(cat "$out"/answers-candidate/* | wc -c) bytes in" \
    "$(find "$out/answers-candidate" -type f | wc -l) files of answers"
}

# The operations. `count` runs all of them: <name> <runs>.
warm_operations=(day/sums/last/point day/extrema/last/point day/sums/first/point day/extrema/last/groups
  single/sums/last/point single/sums/last/groups single/extrema/last/point
  deltas/sums/last/point deltas/extrema/last/point deltas/sums/last/groups
  sh1/sums/last/point sh1/extrema/last/point sh1/extrema/first/point sh1/sums/last/groups sh1/extrema/last/groups
  sh1/q4 sh1/q9 sh1/q12 sh1/q6 sh1/q7 sh1/q8 sh1/q11)
cold_operations=(day/extrema/last/point single/sums/last/point deltas/sums/last/point
  sh1/sums/last/point sh1/extrema/last/point sh1/extrema/first/point sh1/sums/last/groups sh1/extrema/last/groups
  sh1/q4 sh1/q9 sh1/q12 sh1/q7 sh1/q8)
write_operations=()
for size in "${sizes[@]}"; do
  write_operations+=("commit/$size/1" "publish/$size/1")
done
write_operations+=("commit/${sizes[-1]}/200" "publish/${sizes[-1]}/200" "load/${sizes[-1]}")

runs_of() { # <operation>: counted runs, enough to drown the two marks around them
  local runs
  case $1 in
    */point) runs=2000000 ;;
    single/*/groups | sh1/extrema/*/groups) runs=1000 ;;
    */groups) runs=5000 ;;
    sh1/q[78]) runs=400 ;;
    sh1/q*) runs=40 ;;
    load/*) runs=5 ;;
    # What single commits store depends on the leaf they fill, so their mean needs many of them.
    */1) runs=200 ;;
    *) runs=40 ;;
  esac
  runs=$((runs / count_scale))
  echo $((runs > 2 ? runs : 2))
}

matching() { # <operations...>
  local operation
  for operation in "$@"; do
    [[ ! $operation =~ $only ]] || echo "$operation"
  done
}

count_one() { # <arm> <operation> <result file> [perf]
  local arm=$1 operation=$2 result=$3 command=() options=()
  options=("-Xms$heap" "-Xmx$heap" -XX:+UseParallelGC)
  if [[ ${4:-} == perf ]]; then
    rm -f "$out/count/control" "$out/count/acknowledge"
    mkfifo "$out/count/control" "$out/count/acknowledge"
    command=("$perf" stat -x, -o "$result.perf" -e "$events" -D -1
      "--control=fifo:$out/count/control,$out/count/acknowledge" --)
    options+=("-Dsirix.aggregateBench.control=$out/count/control"
      "-Dsirix.aggregateBench.acknowledge=$out/count/acknowledge")
  else
    # Counts chunks and heads. Not under perf, since the counters are instructions too.
    options+=(-Dsirix.hot.mergeDiag=true)
  fi
  "${pin[@]}" "${command[@]}" "$java" "${flags[@]}" "${options[@]}" -cp "$out/$arm.jar" "$kit" count \
    "$out/stores-$arm" "$out/work" "$operation" "${COUNT_SECONDS:-15}" "$(runs_of "$operation")" \
    > "$result.out" 2> "$result.err" || fail "counting $operation with $arm failed: $result.err"
}

stage_count() {
  local arm operation file with_perf=perf
  need build stores
  mkdir -p "$out/count" "$out/work"
  if ! "$perf" stat -x, -o "$out/count/probe" -e "$events" -- true 2> "$out/count/probe.err" ||
    grep -q '<not supported>' "$out/count/probe"; then
    with_perf=
    echo "NO PROCESSOR COUNTERS: '$perf stat -e $events' does not work here (see $out/count/probe*)." \
      "Only allocation, chunks and stored bytes are counted. A virtual machine often has none; on a" \
      "real one check kernel.perf_event_paranoid (2 or less) and the perf package of the kernel." >&2
  fi
  for operation in $(matching "${warm_operations[@]}" "${write_operations[@]}"); do
    for arm in "${arms[@]}"; do
      file=$out/count/${operation//\//-}-$arm
      count_one "$arm" "$operation" "$file"
      [[ -z $with_perf ]] || count_one "$arm" "$operation" "$file-counters" perf
    done
    echo "counted $operation"
  done
  python3 "$root/bundles/sirix-benchmarks/scripts/temporal_aggregate_counts.py" "$out/count" | tee "$out/count/table.txt"
  return "${PIPESTATUS[0]}"
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
}

jmh() { # <campaign> <arm> <result file> <JMH arguments> <operations...>
  local name=$1 arm=$2 result=$3 options list
  read -r -a options <<< "$4"
  shift 4
  list=$(IFS=,; echo "$*")
  "${pin[@]}" "$java" "${flags[@]}" -jar "$out/$arm.jar" "TemporalAggregateBenchmark.$name\$" \
    -p "operation=$list" "${options[@]}" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap -Dsirix.aggregateBench.stores=$out/stores-$arm \
-Dsirix.aggregateBench.work=$out/work -Dsirix.aggregateBench.evict=$evict" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1 || fail "$name with $arm failed: ${result%.json}.log"
}

measure() { # <campaign> <arm> <pair>: every operation of a campaign, each in a fresh process
  local name=$1 arm=$2 pair=$3 list loads=()
  # An eviction cannot drop pages that are not written yet.
  sync
  case $name in
    warm)
      mapfile -t list < <(matching "${warm_operations[@]}")
      jmh warm "$arm" "$run/$pair-$arm.json" "${JMH_WARM:--wi 3 -w 2 -i 5 -r 1}" "${list[@]}"
      ;;
    cold)
      mapfile -t list < <(matching "${cold_operations[@]}")
      jmh cold "$arm" "$run/$pair-$arm.json" "${JMH_COLD:--wi 10 -i 20}" "${list[@]}"
      ;;
    write)
      mapfile -t list < <(matching "${write_operations[@]}" | grep -v '^load/')
      mapfile -t loads < <(matching "${write_operations[@]}" | grep '^load/')
      mapfile -t batches < <(printf '%s\n' "${list[@]}" | grep '/200$')
      mapfile -t list < <(printf '%s\n' "${list[@]}" | grep -v -e '/200$' -e '^$')
      ((${#list[@]} == 0)) || jmh write "$arm" "$run/$pair-$arm-commits.json" "${JMH_WRITE:--wi 40 -i 60}" "${list[@]}"
      # At most 30 commits per process: the projection of 20,000 rows runs out of order labels after that,
      # see "Left for a pull request" in docs/FORMAT_INTEGRATION.md.
      ((${#batches[@]} == 0)) || jmh write "$arm" "$run/$pair-$arm-batches.json" "${JMH_BATCH:--wi 10 -i 15}" "${batches[@]}"
      ((${#loads[@]} == 0)) || jmh write "$arm" "$run/$pair-$arm-loads.json" "${JMH_LOAD:--wi 4 -i 6}" "${loads[@]}"
      merge "$run/$pair-$arm.json" "$run/$pair-$arm"-*.json
      ;;
  esac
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

campaign() { # <warm|cold|write>
  local name=$1 pair order load rejected operations=${1}_operations[@]
  [[ -n $(matching "${!operations}") ]] || fail "ONLY='$only' matches no operation of $name"
  need build stores answers
  mkdir -p "$out/work"
  run=$out/$name-$(date -u +%Y%m%dT%H%M%SZ)
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier gate --kit jmh --data "$out/stores-candidate" \
    --min-pairs "$((min_pairs > 10 ? min_pairs : 10))" ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$old,binary=jvm,java=$java" --arm "candidate,commit=$new,binary=jvm,java=$java"
  for ((pair = 1; pair <= max_pairs; pair++)); do
    if ((pair % 2)); then order=(baseline candidate); else order=(candidate baseline); fi
    rejected=()
    for arm in "${order[@]}"; do
      load=$(busy)
      ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before $arm")
      measure "$name" "$arm" "$pair"
    done
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-${order[0]}.json" --arm "${order[0]}" \
      --pair "$pair" --position 1 --process "$pair" "${rejected[@]}"
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-${order[1]}.json" --arm "${order[1]}" \
      --pair "$pair" --position 2 --process "$pair" "${rejected[@]}"
    echo "$name: pair $pair done${rejected[*]:+ (${rejected[*]})}"
    if ((min_pairs < 10 && pair >= min_pairs)); then
      echo "$name: stopped after $pair pairs as MIN_PAIRS asked; that is a test of the kit and no verdict"
      return 0
    fi
    [[ $("${ledger[@]}" stop --run "$run" | tail -1) == stop ]] && break
  done
  "${ledger[@]}" judge --run "$run"
}

requirements
# A second process on the same stores would fail to open them, or disturb the measurement.
exec 9> "$out/lock"
flock --nonblock 9 || fail "another run uses $out"
status=0
for stage in "${stages[@]}"; do
  capacity
  started=$SECONDS
  echo "== $stage"
  case $stage in
    build | stores | answers)
      "stage_$stage"
      touch "$out/$stage.done"
      ;;
    # A regression, or a run the ledger refuses to judge, fails the kit after all stages ran.
    count) stage_count || status=1 ;;
    *) campaign "$stage" || status=1 ;;
  esac
  echo "== $stage took $((SECONDS - started)) s"
done
exit "$status"
