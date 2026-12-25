#!/usr/bin/env bash
# Old against new for the integer forms of projection columns (FMT-240): the same queries, commits and
# loads on the merge base with main and on the branch that stores the forms. The cases, the counted
# list they come from and the decision rule are in docs/PROJECTION_INTEGER_FORMS.md#timing-plan; the
# verdicts follow CONV-302.
#
#   projection-forms-timing.sh <output directory> [stage...]
#
# Stages, all of them in this order when none is named; each can be started alone and builds what it
# needs that is not there yet:
#
#   build    a git work tree and a benchmark jar per arm
#   stores   the same store with each arm (the two forms cannot read each other's files)
#   answers  every query on the first and the last revision; both arms must print the same bytes
#   count    every case once per process under `perf stat`: instructions, cycles, cache misses in user
#            mode, allocated bytes, read calls and stored bytes, old against new. No timing: it sees
#            what is far below the 4 % that a timed gate resolves
#   lane     timed pairs: one lane operation, without a store, plus the allocation legs
#   warm     timed pairs: queries over resident pages
#   cold     timed pairs: the first query of a process behind an eviction of the store
#   commit   timed pairs: commits of 1 and of 200 records
#   load     timed pairs: load, build of the projection and commit
#
# What matters most: `answers` (nothing else counts when it fails), then `count`, then `lane` and
# `commit`. `warm` and `cold` contain the query compiler and the page reads as well, so they show less
# of a change in the lanes than `lane` does. Do not decide by `count` alone: a first version of the sum
# executed fewer instructions than main and took up to twice as long. Only `lane` showed it, because
# there a process sums codes of one width.
#
# How long it took for its author, in a container with 4 virtual CPUs, 16 GB of memory and no hardware
# counters, with ROWS=20000 LOAD_ROWS=5000 HEAP=2g PAGE_MEMORY=3g and one pair (MAX_ATTEMPTS=1):
#   build 114 s, stores 54 s, answers 6 s, count 888 s (COUNT_PROCESSES=1 COUNT_WARMUP=1), lane 870 s
#   with its allocation legs, warm 755 s, cold 80 s, commit 284 s, load 24 s
# Tests ran beside it, and the counters of `perf` could not be tried there: `count` ran with
# COUNT_EVENTS=task-clock:u. Iterations of `lane` and `warm` last a fixed time, so ten pairs of either
# take two to two and a half hours on any machine; `count` starts 786 processes of about 12 seconds
# by default, some 2.5 hours. The time of the other stages grows with ROWS and LOAD_ROWS.
#
# The allocation that `count` shows for a load differs by some percent from process to process on
# either arm, because only two loads warm it up. Look at the spread before believing it.
#
# Each arm is built from a commit, never from the working tree. The output directory takes everything
# the kit writes and must be on the device whose cold reads are of interest; remove the two work trees
# with `git worktree remove` afterwards. Run it alone on a quiet machine: a pair whose machine was busy
# before either of its processes is recorded as rejected and replaced. It never runs in CI.
#
# The timed stages need SIRIX_BENCH_LEDGER, the results ledger, and an entry for the machine in
# docs/bench/CONDITIONS.md (CONV-303); RUNNER, when set, goes to the ledger as `--runner`.
#
# Environment:
#   NEW, OLD          the two commits (default: HEAD, and its merge base with origin/main)
#   ROWS              records of the store (default 1000000)
#   LOAD_ROWS         records of one bulk load (default 100000)
#   HEAP              heap of every measured process (default 6g)
#   PAGE_MEMORY       memory for pages outside the heap (default 8g, room for the store of a
#                     million records; the database itself would allow 16g)
#   CPUS              CPU list for the measured processes (default 0-11 where the machine has them)
#   THREADS           scan threads (default 1, so that the lanes are not hidden by the scheduling)
#   DERIVED_CACHE     bytes of decoded columns the executor may keep (default 0: with a cache a
#                     repeated grouping would not decode)
#   PAIRS             a fixed number of pairs: a control run without verdicts, for trying the kit out
#   MAX_ATTEMPTS      pairs per timed stage at most (default 40; the stop rule usually ends earlier)
#   MAX_BUSY_PERCENT  foreign load that rejects a pair (default 5)
#   COUNT_PROCESSES   processes per case of `count`, of which the median is shown (default 3: the
#                     JIT compiles the same loop differently from process to process)
#   COUNT_EVENTS      events of `count` (default instructions:u,cycles:u,cache-misses:u)
#   COUNT_WARMUP      seconds of warm-up per case of `count` (default 8)
#   LANES, QUERIES, COLD_QUERIES, CHANGES    the cases, comma-separated
#   JAVA_ARGS         more JVM arguments for both arms; -Dsirix.projection.manualLE=false makes the JVM load
#                     eight bytes with one instruction, as a native image does
#   PERF, GRADLE_ARGS, JAVA_HOME
set -euo pipefail

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
  exit 2
}
die() {
  echo "projection-forms-timing: $*" >&2
  exit 1
}
(($# >= 1)) || usage
[[ $1 != -* ]] || usage

root=$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)
out=$(mkdir -p "$1" && cd "$1" && pwd)
shift
stages=("$@")
((${#stages[@]})) || stages=(build stores answers count lane warm cold commit load)
for stage in "${stages[@]}"; do
  case $stage in
    build | stores | answers | count | lane | warm | cold | commit | load) ;;
    *) die "there is no stage $stage" ;;
  esac
done

new=$(git -C "$root" rev-parse --verify "${NEW:-HEAD}^{commit}")
old=${OLD:-$(git -C "$root" merge-base "$new" origin/main)} ||
  die "no merge base with origin/main; fetch it or name the old commit in OLD"
old=$(git -C "$root" rev-parse --verify "$old^{commit}")
[[ $old != "$new" ]] || die "both arms are commit $new"

rows=${ROWS:-1000000}
load_rows=${LOAD_ROWS:-100000}
heap=${HEAP:-6g}
page_memory=${PAGE_MEMORY:-8g}
threads=${THREADS:-1}
derived_cache=${DERIVED_CACHE:-0}
pairs=${PAIRS:-}
max_attempts=${pairs:-${MAX_ATTEMPTS:-40}}
max_busy=${MAX_BUSY_PERCENT:-5}
count_processes=${COUNT_PROCESSES:-3}
count_events=${COUNT_EVENTS:-instructions:u,cycles:u,cache-misses:u}
count_warmup=${COUNT_WARMUP:-8}
perf=${PERF:-perf}

# <shape>:<rows>:<operation>. 64 rows are the smallest lane with a form, so its fixed work weighs most.
lanes=${LANES:-time:1024:sum,time:1024:minmax,time:1024:greater,time:1024:sumwhere,time:1024:slab,\
time:1024:encode,time:64:sum,time:64:slab,time:64:encode,day:1024:sum,day:1024:greater,day:1024:between,\
day:1024:slab,day:1024:encode,status:1024:sum,status:1024:equal,status:1024:slab,status:1024:encode,\
dict:1024:sum,dict:1024:between,dict:1024:slab,dict:1024:encode,dict:64:sum,dict:64:between,dict:64:slab,\
dict:64:encode,late:1024:encode,late:64:encode,wide:1024:sum,wide:1024:slab,wide:64:sum,wide:64:between,\
wide:64:slab,wide:64:encode,narrow:64:sum,narrow:64:greater,narrow:64:slab,even:1024:sum,even:1024:slab,\
even:1024:encode,even:64:slab,huge:1024:minmax,huge:1024:decode,huge:1024:slab,huge:1024:encode,runs:1024:sum,\
runs:1024:encode,small:1024:sum,small:1024:slab,small:64:sum,quantity:1024:sum,quantity:64:sum,\
quantity:1024:slab,amount:1024:sum,amount:64:sum,amount:1024:slab,late:1024:sum,late:64:sum,even:64:sum,\
status:64:encode,one:1024:sum,one:64:sum,one:1024:minmax,one:1024:slab,one:1024:encode,one:64:encode,\
time:64:none,time:1024:none,day:1024:none,dict:1024:none}
# Lanes whose operation allocates nothing on either arm: the allocation legs.
free_lanes=time:1024:slab,day:1024:slab,status:1024:slab,dict:64:slab,time:1024:decode,day:1024:decode
queries=${QUERIES:-sum-time,sum-day,sum-status,sum-dict,sum-late,sum-even,sum-runs,sum-amount,sum-one,minmax-time,\
minmax-day,minmax-dict,range-time,range-day,range-status,range-dict,range-wide,range-runs,none-day,none-dict,\
sumwhere-time,sumwhere-day,sumwhere-dict,point-time,point-day,point-dict,group-day,group-status,group-dict,\
group-small}
cold_queries=${COLD_QUERIES:-sum-time,sum-day,sum-dict,range-status,point-time,point-dict,group-status}
changes=${CHANGES:-all:1,time:1,late:1,status:1,all:200,time:200,late:200,status:200,runs:200}

java=${JAVA_HOME:+$JAVA_HOME/bin/}java
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix
common=$root/bundles/sirix-query/bench/common
ledger=(python3 "$common/bench_ledger.py")
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED)
pin=()
cpus=${CPUS:-$( (($(nproc --all) >= 12)) && echo 0-11 || true)}
if [[ -n $cpus ]]; then
  command -v taskset > /dev/null || die "taskset is missing (package util-linux)"
  pin=(taskset -c "$cpus")
fi

# ---------------------------------------------------------------------------------- checks

megabytes() { # <a heap size like 6g or 512m>
  case $1 in
    *[gG]) echo $((${1%?} * 1024)) ;;
    *[mM]) echo "${1%?}" ;;
    *) die "write HEAP and PAGE_MEMORY like 6g or 512m, not $1" ;;
  esac
}
need_disk() { # <megabytes> <what for>
  local free
  free=$(df -Pm "$out" | awk 'NR == 2 {print $4}')
  ((free >= $1)) || die "$2 needs about $1 MB below $out, and $free MB are free"
}
need_memory() { # <what for>: the heap, the pages outside it, and what the JVM itself takes
  local free need
  free=$(awk '/^MemAvailable:/ {print int($2 / 1024)}' /proc/meminfo)
  need=$(($(megabytes "$heap") + $(megabytes "$page_memory") + 1024))
  ((free >= need)) || die "$1 needs about $need MB of memory (HEAP=$heap, PAGE_MEMORY=$page_memory and 1 GB), and $free MB are available"
}
# A record takes up to 2 KB in the page files, the commits behind the load included.
store_megabytes() {
  echo $((rows / 500 + 200))
}

# ---------------------------------------------------------------------------------- build and stores

# <directory of the arm>/ready names the commit, so that a changed HEAD builds the arm again.
commit_of() {
  if [[ $1 == baseline ]]; then echo "$old"; else echo "$new"; fi
}

build_arm() { # <arm>
  local arm=$1 commit tree=$out/src-$1
  commit=$(commit_of "$arm")
  if [[ -f $out/$arm.jar && $(cat "$out/$arm.commit" 2> /dev/null) == "$commit-$new" ]]; then
    return
  fi
  [[ ! -e $out/$arm.jar ]] ||
    die "$out holds results of other commits ($(cat "$out/$arm.commit" 2> /dev/null)); take another directory"
  need_disk 3000 "building the $arm arm"
  # A work tree, not an archive: the build asks git for the commit it is built from.
  if [[ -d $tree ]]; then git -C "$root" worktree remove --force "$tree"; fi
  git -C "$root" worktree prune
  git -C "$root" worktree add --quiet --detach "$tree" "$commit"
  # Both arms run the benchmark code of the new commit.
  git -C "$tree" checkout --quiet "$new" -- "$sources/benchmark/ProjectionFormsStore.java" \
    "$sources/benchmark/ProjectionFormsMain.java" "$sources/benchmark/ProjectionFormsBenchmark.java" \
    "$sources/benchmark/ProjectionLaneBenchmark.java" "$sources/index/projection/ProjectionLaneKernels.java"
  # shellcheck disable=SC2086
  "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} :sirix-benchmarks:jmhJar ||
    die "the build of the $arm arm failed"
  local jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$out/$arm.jar"
  echo "$commit-$new" > "$out/$arm.commit"
}
stage_build() {
  build_arm baseline
  build_arm candidate
}

properties() { # <arm>
  echo "-Dsirix.formsBench.dir=$out/stores-$1 -Dsirix.formsBench.threads=$threads \
-Dsirix.derivedCache.maxBytes=$derived_cache -Dsirix.allocator.maxSize=${page_memory^^} ${JAVA_ARGS:-}"
}
main() { # <arm> <arguments of ProjectionFormsMain...>
  local arm=$1
  shift
  # shellcheck disable=SC2046
  "${prefix[@]}" "$java" "${flags[@]}" "-Xms$heap" "-Xmx$heap" $(properties "$arm") -cp "$out/$arm.jar" \
    io.sirix.benchmark.ProjectionFormsMain "$@"
}
prefix=("${pin[@]}")

stage_stores() {
  local arm
  stage_build
  for arm in baseline candidate; do
    if [[ ! -f $out/stores-$arm/records-$rows.ready ]]; then
      need_disk "$(store_megabytes)" "the store of the $arm arm"
      need_memory "building the store"
      # The first answer builds the store; the answers are those of the next stage.
      main "$arm" answers "$out/stores-$arm" "$rows" "$out/answers-$arm-$rows.txt" > "$out/store-$arm.log" 2>&1 ||
        die "the $arm arm did not build its store; see $out/store-$arm.log"
    fi
    echo "store of the $arm arm: $(du -sm "$out/stores-$arm/records-$rows" | cut -f1) MB"
  done
}

stage_answers() {
  local arm
  stage_stores
  for arm in baseline candidate; do
    main "$arm" answers "$out/stores-$arm" "$rows" "$out/answers-$arm-$rows.txt" > "$out/answers-$arm.log" 2>&1 ||
      die "the $arm arm did not answer every query; see $out/answers-$arm.log"
  done
  cmp "$out/answers-baseline-$rows.txt" "$out/answers-candidate-$rows.txt" ||
    die "the two arms answer differently: compare $out/answers-{baseline,candidate}-$rows.txt"
  echo "both arms gave the same bytes for $(wc -l < "$out/answers-candidate-$rows.txt") answers"
}

# ---------------------------------------------------------------------------------- counting

count_cases() {
  local -a names
  local name
  IFS=, read -r -a names <<< "$lanes"
  for name in "${names[@]}"; do echo "lane/$name"; done
  IFS=, read -r -a names <<< "$queries"
  for name in "${names[@]}"; do echo "warm/$name@last"; done
  IFS=, read -r -a names <<< "$cold_queries"
  for name in "${names[@]}"; do printf '%s\n' "warm/$name@first" "uncached/$name@first" "uncached/$name@last"; done
  IFS=, read -r -a names <<< "$changes"
  for name in "${names[@]}"; do echo "commit/$name"; done
  echo "load/$load_rows"
}

check_perf() {
  command -v "$perf" > /dev/null || die "there is no perf (package linux-tools for this kernel); PERF may name it"
  local seen
  # shellcheck disable=SC2024
  seen=$("$perf" stat -x, -e "$count_events" true 2>&1) || die "perf refused to count: $seen"
  if ! awk -F, '$1 ~ /^[0-9.]+$/ {found = 1} END {exit !found}' <<< "$seen"; then
    die "perf cannot count $count_events here: a virtual machine without hardware counters, or" \
      "kernel.perf_event_paranoid=$(cat /proc/sys/kernel/perf_event_paranoid) (user mode needs 2 or less)." \
      "COUNT_EVENTS=task-clock:u runs the stage without them, which tests the kit and proves nothing."
  fi
}

count_one() { # <arm> <case> <process>: the counters of one process, into $out/count
  local arm=$1 name=$2 file
  file=$out/count/${name//[\/:@]/_}.$3.$arm
  [[ ! -s $file.done ]] || return 0
  rm -f "$out/count/control" "$out/count/ack"
  mkfifo "$out/count/control" "$out/count/ack"
  prefix=("${pin[@]}" "$perf" stat -x, -o "$file.perf" -e "$count_events" --delay=-1
    --control="fifo:$out/count/control,$out/count/ack" --)
  if ! main "$arm" count "$out/stores-$arm" "$rows" "$file.out" "$name" "$count_warmup" "$out/count/control" \
    "$out/count/ack" > "$file.log" 2>&1 || [[ ! -s $file.out ]]; then
    # perf also ends well when the kernel killed the process it watched, for lack of memory say.
    die "$name failed or was killed on the $arm arm; see $file.log, and dmesg when that shows no error"
  fi
  prefix=("${pin[@]}")
  mv "$file.out" "$file.done"
}

stage_count() {
  local name process
  check_perf
  stage_stores
  need_memory "counting"
  need_disk $((2 * $(store_megabytes))) "the copies of the store for the commits"
  mkdir -p "$out/count"
  while read -r name; do
    for ((process = 1; process <= count_processes; process++)); do
      count_one baseline "$name" "$process" < /dev/null
      count_one candidate "$name" "$process" < /dev/null
    done
    count_table "$name"
  done < <(count_cases)
  # shellcheck disable=SC2046
  count_table $(count_cases) > "$out/count.txt"
  sed -n '/^What grew/,$p' "$out/count.txt"
  echo "the whole table: $out/count.txt"
}

count_table() { # <cases...>: medians per run, old against new
  python3 - "$out/count" "$count_processes" "$@" << 'PY'
import re
import statistics
import sys
from pathlib import Path

directory, processes, names = Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]


def read(name, arm):
    figures = {}
    for process in range(1, processes + 1):
        stem = directory / f'{re.sub("[/:@]", "_", name)}.{process}.{arm}'
        own = dict(line.split() for line in Path(f'{stem}.done').read_text().splitlines())
        runs = int(own.pop('runs'))
        events = {}
        for line in Path(f'{stem}.perf').read_text().splitlines():
            fields = line.split(',')
            if len(fields) > 2 and re.fullmatch(r'[0-9.]+', fields[0]):
                # A hybrid processor names an event once per kind of core: cpu_core/instructions/u.
                event = re.sub(r'^cpu_(core|atom)/([^/]+)/.*$', r'\2', fields[2]).removesuffix(':u')
                events[event] = events.get(event, 0.0) + float(fields[0])
        for key, value in (events | {key: float(value) for key, value in own.items()}).items():
            figures.setdefault(key, []).append(value / runs)
    return figures


def show(value):
    return f'{value:,.0f}' if value >= 100 or value == 0 else f'{value:.3g}'


grown = []
for name in names:
    old, new = read(name, 'baseline'), read(name, 'candidate')
    print(name)
    for key in old:
        if name.startswith('lane/') and key.startswith('read-'):
            continue  # a lane has no file; the few calls are those that read /proc
        before, after = statistics.median(old[key]), statistics.median(new.get(key, [0.0]))
        if before == after == 0:
            continue
        ratio = f'{after / before:7.3f}' if before else '      -'
        # Of what the process counts itself, the loop around the runs adds a fraction to each.
        own = key in ('allocated', 'stored', 'read-calls', 'read-bytes')
        more = after > before * 1.005 and after - before > (0.5 if own else 0)
        # Processes of one arm that differ by more than the arms do: look at the spread, or count again.
        apart = min(new[key]) > max(old[key])
        mark = ('MORE' if apart else 'more?') if more else ''
        spread = f'[{show(min(old[key]))}..{show(max(old[key]))}] [{show(min(new[key]))}..{show(max(new[key]))}]'
        line = f'{key:13} {show(before):>16} -> {show(after):>16} {ratio} {mark:5} {spread}'
        print(f'  {line}')
        if more:
            grown.append(f'  {name:24} {line}')
if len(names) > 1:
    print('\nWhat grew by more than 0.5 % (MORE: in every process, more?: the processes overlap)')
    print('\n'.join(grown) or '  nothing')
PY
}

# ---------------------------------------------------------------------------------- timing

jmh() { # <arm> <result file> <JMH arguments...>
  local arm=$1 result=$2
  shift 2
  "${pin[@]}" "$java" "${flags[@]}" -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap $(properties "$arm")" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1 || die "a benchmark failed; see ${result%.json}.log"
}

allocation() { # <arm> <result file>: the allocation-leg settings of CONV-302
  "${pin[@]}" "$java" "${flags[@]}" -jar "$out/$1.jar" 'ProjectionLaneBenchmark.run$' -p lane="$free_lanes" \
    -f 1 -t 1 -foe true -bm ss -bs 100000 -wi 3 -i 3 -prof gc \
    -jvmArgsAppend "${flags[*]} -Xmx3g -XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC -XX:-DoEscapeAnalysis \
-XX:-UseJVMCICompiler" -rf json -rff "$2" > "${2%.json}.log" 2>&1 ||
    die "an allocation leg failed; see ${2%.json}.log"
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

measure() { # <campaign> <arm> <pair>: one arm's processes of one pair, into $run/<pair>-<arm>.json
  local campaign=$1 arm=$2 pair=$3 file=$run/$3-$2 parts=() runs names name revision
  case $campaign in
    lane)
      jmh "$arm" "$file.json" 'ProjectionLaneBenchmark.run$' -p lane="$lanes"
      ;;
    warm)
      jmh "$arm" "$file-last.json" 'ProjectionFormsBenchmark.warm$' -p rows="$rows" -p query="$queries" -p revision=last
      jmh "$arm" "$file-first.json" 'ProjectionFormsBenchmark.warm$' -p rows="$rows" -p query="$cold_queries" \
        -p revision=first
      merge "$file.json" "$file-last.json" "$file-first.json"
      ;;
    cold)
      IFS=, read -r -a names <<< "$cold_queries"
      for name in "${names[@]}"; do
        for revision in first last; do
          python3 "$common/evict.py" --verify "$out/stores-$arm" > "$file-$name-$revision.evict" 2>&1
          jmh "$arm" "$file-$name-$revision.json" 'ProjectionFormsBenchmark.cold$' -p rows="$rows" -p query="$name" \
            -p revision="$revision"
          parts+=("$file-$name-$revision.json")
        done
      done
      merge "$file.json" "${parts[@]}"
      ;;
    commit)
      # A commit of many records rewrites many row groups: fewer of them warm up as much code.
      IFS=, read -r -a names <<< "$changes"
      for name in "${names[@]}"; do
        if [[ $name == *:1 ]]; then runs=(-wi 100 -i 200); else runs=(-wi 10 -i 20); fi
        jmh "$arm" "$file-${name/:/-}.json" 'ProjectionFormsBenchmark.commit$' -p rows="$rows" -p change="$name" "${runs[@]}"
        parts+=("$file-${name/:/-}.json")
      done
      merge "$file.json" "${parts[@]}"
      ;;
    load)
      jmh "$arm" "$file.json" 'ProjectionFormsBenchmark.load$' -p loadedRows="$load_rows"
      ;;
  esac
}

campaign() { # <lane|warm|cold|commit|load>
  local name=$1 pair first second load rejected arm
  [[ -n ${SIRIX_BENCH_LEDGER:-} ]] ||
    die "name the results ledger in SIRIX_BENCH_LEDGER (bundles/sirix-query/bench/common/README.md)"
  if [[ $name == lane ]]; then stage_build; else stage_stores; fi
  need_memory "timing"
  need_disk $((2 * $(store_megabytes) + load_rows / 500)) "the copies of the store"
  run=$out/$name
  [[ ! -e $run ]] || die "$run holds a judged or an interrupted run; move it away to measure again"
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier "$([[ -n $pairs ]] && echo control || echo gate)" --kit jmh ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$old,binary=jvm,java=$java" --arm "candidate,commit=$new,binary=jvm,java=$java"
  for ((pair = 1; pair <= max_attempts; pair++)); do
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
    [[ -z $pairs && $("${ledger[@]}" stop --run "$run" | tail -1) == stop ]] && break
  done
  if [[ $name == lane ]]; then
    for arm in baseline candidate; do
      allocation "$arm" "$run/alloc-$arm.json"
      "${ledger[@]}" import-jmh --run "$run" --json "$run/alloc-$arm.json" --arm "$arm" --process 1 --allocation-leg
    done
  fi
  if [[ -n $pairs ]]; then
    "${ledger[@]}" commit --run "$run"
    return
  fi
  # A regression, or a run the ledger refuses to judge, fails the kit after its last stage.
  "${ledger[@]}" judge --run "$run" || status=$?
}

status=0
for stage in "${stages[@]}"; do
  started=$SECONDS
  echo "== $stage"
  case $stage in
    build | stores | answers | count) "stage_$stage" ;;
    *) campaign "$stage" ;;
  esac
  echo "== $stage: $((SECONDS - started)) s" | tee -a "$out/durations.txt"
done
exit "$status"
