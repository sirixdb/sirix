#!/usr/bin/env bash
# Paired timing of the row form (FMT-260 to FMT-279): every read, every axis, the opening of pages, the queries of ClickBench,
# JSONBench and Supply History 1, commits and a load, an older commit against this one. The counts that these times have to
# confirm are in docs/ROW_FORM_BUILD.md; the verdicts follow CONV-302.
#
#   row-form-timing.sh <old commit> <new commit> <output directory> [stage...]
#
# The output directory is one below /var/tmp/sirix-bitemporal: the programs of Supply History 1 write nowhere else, in both commits.
# Both commits are full SHAs. Run it twice, with two directories: against main (aa29328a93...) and against the joined format before
# the row form (38159d7d4f...). Stages; without one all run but `update`:
#
#   build    one benchmark jar for each arm, both with the benchmarks of the new commit
#   stores   the stores of each arm, in the form its writer chooses, and their sizes
#   answers  the answers of both arms to every query are compared
#   read     one node: move, links, name, text, time, number, fields, copy; anywhere, in 64 keys, over a page
#   walk     the nine axes over a whole store
#   open     one node of every page with empty caches of the process
#   query    every query, with the pages of the run before and with empty caches of the process
#   commit   one changed record, and one on every page
#   update   every kind of change of 1, 200 and 5,000 records with its commit: median and 99th percentile, in updates.md
#   load     10,000 records into an empty resource: of one shape, of one shape with texts that all differ, of no shared shape
#
# This is a latency measurement, not a test: it never runs in CI or in a test suite. Run it alone on a quiet machine. A pair whose
# machine was busy before either of its processes is recorded as rejected and replaced. Results go into the ledger named by
# SIRIX_BENCH_LEDGER, and the machine needs an entry in docs/bench/CONDITIONS.md (CONV-303).
# Where timed processes belong on chosen cores, start the kit itself under `taskset -c`: 0-11 on the laptop of that file.
#
# Environment:
#   CLICKBENCH, JSONBENCH   the files that ClickBenchLoadMain and JsonBenchLoadMain read. Without one of them its queries are left out
#   SH1_TIER                the size of Supply History 1 (default t100k)
#   RECORDS                 records of the store that nodes are read from (default 100000)
#   HEAP                    of both arms (default 4g)
#   PAIRS                   a fixed number of pairs: a control run without verdicts, for trying the kit out
#   MAX_ATTEMPTS            the most pairs of a stage (default 40)
#   MAX_BUSY_PERCENT        default 5
#   UPDATE_ROUNDS, UPDATE_SECONDS, UPDATE_RECORDS, UPDATE_CASES, UPDATE_VERSIONING
#                           rounds of both arms (default 5), seconds a process runs before its later commits are timed (default 10), and
#                           what is changed (default "1 200 5000", every case of RowUpdateCounts, SLIDING_SNAPSHOT)
#   JMH_ARGS                more arguments of every benchmark, such as `-wi 1 -i 1`
#   RUNNER                  passed to the ledger; GRADLE_ARGS: more arguments of the two builds
#   GRADLE_USER_HOME        default <output directory>/gradle; naming the usual one saves the downloads
#   JAVA_HOME               the JDK 25 that every process runs on, unless `java` on the path is one
set -Eeuo pipefail

if (($# < 3)); then
  sed -n '2,/^set -E/{/^set -E/d;s/^# \{0,1\}//;p}' "$0"
  exit 2
fi
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
# shellcheck source=bundles/sirix-query/bench/common/bench-common.sh
. "$root/bundles/sirix-query/bench/common/bench-common.sh"
trap 'die "a command failed in line $LINENO"' ERR

old=$1
new=$2
mkdir -p "$3"
out=$(cd "$3" && pwd -P)
# The older commits have this directory in their code, so no option changes it.
case $out in /var/tmp/sirix-bitemporal/*) ;; *) die "the directory must be below /var/tmp/sirix-bitemporal: $out" ;; esac
case $out/ in "$root"/*) die "the directory must be outside the checkout $root" ;; esac
shift 3
stages=("$@")
((${#stages[@]})) || stages=(build stores answers read walk open query commit load)

heap=${HEAP:-4g}
max_busy=${MAX_BUSY_PERCENT:-5}
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
ledger=(python3 "$root/bundles/sirix-query/bench/common/bench_ledger.py")
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
bench=io.sirix.query.bench
read -r -a jmh_args <<< "${JMH_ARGS:-}"
# Options from the environment would change what is measured.
unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS JDK_JAVA_OPTIONS
mkdir -p "$out/tmp"
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED "-Djava.io.tmpdir=$out/tmp")
workloads=(SH1)
[[ -z ${CLICKBENCH:-} ]] || workloads+=(CLICKBENCH)
[[ -z ${JSONBENCH:-} ]] || workloads+=(JSONBENCH)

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

build_arm() { # <arm> <commit>
  local tree=$out/src-$1 jars
  [[ ! -f $out/$1.jar ]] || return 0
  rm -rf "$tree"
  # A clone and not a work tree: a work tree would write into this repository.
  git clone --quiet --no-checkout --shared "$root" "$tree"
  git -C "$tree" checkout --quiet --detach "$2"
  # Both arms run the benchmark code of the new commit. What it measures is each arm's own.
  git -C "$tree" checkout --quiet "$new" -- "$sources/RowFormBenchmark.java" "$sources/RowFormStores.java"
  log "building $1, commit $2"
  # shellcheck disable=SC2086
  GRADLE_USER_HOME=${GRADLE_USER_HOME:-$out/gradle} "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} \
    :sirix-benchmarks:jmhJar > "$out/build-$1.log" 2>&1 || die "the build of $1 failed, see $out/build-$1.log"
  jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$out/$1.jar.part"
  mv "$out/$1.jar.part" "$out/$1.jar"
}

run_main() { # <arm> <log> <main class> <arguments...>
  local arm=$1 log=$2
  shift 2
  need_stage "$out/$arm.jar" build
  "$java" "${flags[@]}" -Xms"$heap" -Xmx"$heap" -cp "$out/$arm.jar" "$@" > "$log" 2>&1 || die "$* failed, see $log"
}

store() { # <arm> <name> <main class and arguments...>: make a store once
  local arm=$1 name=$2 place=$out/stores-$1/$2
  shift 2
  [[ ! -f $place.done ]] || return 0
  rm -rf "$place"
  mkdir -p "$out/stores-$arm"
  run_main "$arm" "$place.log" "$@"
  touch "$place.done"
}

stage_stores() {
  local arm place name
  if [[ ! -f $out/events.done ]]; then
    run_main candidate "$out/events.log" "$bench.bitemporal.BitemporalGenerateMain" "${SH1_TIER:-t100k}" "$out/events"
    touch "$out/events.done"
  fi
  for arm in baseline candidate; do
    place=$out/stores-$arm
    store "$arm" records io.sirix.benchmark.RowFormStores records "$place/records" "${RECORDS:-100000}"
    store "$arm" SH1 "$bench.bitemporal.BitemporalSirixLoadMain" "${SH1_TIER:-t100k}" "$out/events/events.jsonl" "$place/SH1"
    [[ -z ${CLICKBENCH:-} ]] || store "$arm" CLICKBENCH "$bench.clickbench.ClickBenchLoadMain" "$place/CLICKBENCH" "$CLICKBENCH"
    [[ -z ${JSONBENCH:-} ]] || store "$arm" JSONBENCH "$bench.jsonbench.JsonBenchLoadMain" "$place/JSONBENCH" "$JSONBENCH"
  done
  sync
  for name in records "${workloads[@]}"; do
    log "$name: $(du -sk "$out/stores-baseline/$name" | cut -f1) KB -> $(du -sk "$out/stores-candidate/$name" | cut -f1) KB"
  done | tee "$out/sizes.txt"
}

stage_answers() {
  local arm workload
  for arm in baseline candidate; do
    : > "$out/answers-$arm.part"
    for workload in "${workloads[@]}"; do
      need_stage "$out/stores-$arm/$workload.done" stores
      run_main "$arm" "$out/answers-$arm-$workload.log" io.sirix.benchmark.RowFormStores answers "$workload" \
        "$out/stores-$arm/$workload"
      grep '^answer ' "$out/answers-$arm-$workload.log" >> "$out/answers-$arm.part"
    done
    mv "$out/answers-$arm.part" "$out/answers-$arm.txt"
  done
  cmp "$out/answers-baseline.txt" "$out/answers-candidate.txt" \
    || die "the arms answer differently, see $out/answers-*.txt: no timing means anything"
  log "both arms gave the same $(wc -l < "$out/answers-baseline.txt") answers"
}

measure() { # <stage> <arm> <pair>: the arm's process of one pair, into $run/<pair>-<arm>.json
  local stage=$1 arm=$2 result=$run/$3-$2 parameters=()
  case $stage in
    query) parameters=(-p "query=$(awk '{printf "%s%s-%s", NR == 1 ? "" : ",", $2, $3}' "$out/answers-baseline.txt")") ;;
    commit | load)
      # Such a process changes a copy of the store.
      rm -rf "$out/stores-$arm/changed"
      cp -R "$out/stores-$arm/records" "$out/stores-$arm/changed"
      sync "$out/stores-$arm/changed"
      ;;
  esac
  "$java" "${flags[@]}" -jar "$out/$arm.jar" "RowFormBenchmark.$stage\$" "${parameters[@]}" "${jmh_args[@]}" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap -Dsirix.rowForm.dir=$out/stores-$arm" \
    -rf json -rff "$result.json" > "$result.log" 2>&1 || die "a process failed, see $result.log"
  rm -rf "$out/stores-$arm/changed"
}

stage_update() {
  local budget=bundles/sirix-core/src/test/java/io/sirix/budget counts=io.sirix.budget.RowUpdateCounts run=$out/update arm file data
  local pair changes case load arms
  [[ ! -e $run ]] || die "$run exists: move the results of the earlier run away first"
  mkdir -p "$run/src"
  for file in RowUpdateCounts RowReadCounts; do git -C "$root" show "$new:$budget/$file.java" > "$run/src/$file.java"; done
  for arm in baseline candidate; do
    need_stage "$out/$arm.jar" build
    # The program of the new commit for both arms: it uses what the older ones have as well.
    "$java"c -nowarn --release 25 --enable-preview --add-modules jdk.incubator.vector -cp "$out/$arm.jar" -d "$run/classes-$arm" \
      "$run"/src/*.java > "$run/javac-$arm.log" 2>&1 || die "the program does not compile, see $run/javac-$arm.log"
    for data in CONTRACTS ORDERS; do update_process "$arm" "$counts" STORE "$run/$arm-$data" "$data" 6000 > "$run/$arm-$data.log"; done
  done
  sync
  for ((pair = 1; pair <= ${UPDATE_ROUNDS:-5}; pair++)); do
    if ((pair % 2)); then arms=(baseline candidate); else arms=(candidate baseline); fi
    for data in CONTRACTS ORDERS; do for changes in ${UPDATE_RECORDS:-1 200 5000}; do
      for case in ${UPDATE_CASES:-NUMBER TEXT WIDTH TYPE APPEND INSERT DELETE RENAME FIELD}; do
        while load=$(busy); ((load > max_busy)); do
          log "update: machine $load % busy, waiting"
          sleep 30
        done
        for arm in "${arms[@]}"; do
          update_process "$arm" "$counts" LATENCY "$run/$arm-$data" "${UPDATE_VERSIONING:-SLIDING_SNAPSHOT}" "$case" "$changes" \
            "${UPDATE_SECONDS:-10}" | sed -n "s/^@L/$pair $arm $data @L/p" >> "$run/latency.txt"
        done
      done
    done; done
    log "update: round $pair done"
  done
  python3 "$root/bundles/sirix-benchmarks/scripts/row_form_updates.py" "$run/latency.txt" > "$out/updates.md" || status=$?
  log "the table is $out/updates.md"
}

update_process() { # <arm> <arguments...>
  local arm=$1
  shift
  "$java" "${flags[@]}" -Xms"$heap" -Xmx"$heap" -cp "$out/update/classes-$arm:$out/$arm.jar" "$@" 2> "$out/update/last-error.log"
}

pairs() { # <stage>
  local stage=$1 pair first second load rejected tier=gate limit=${MAX_ATTEMPTS:-40}
  : "${SIRIX_BENCH_LEDGER:?name the results ledger (bundles/sirix-query/bench/common/README.md)}"
  need_stage "$out/stores-candidate/records.done" stores
  [[ $stage != query ]] || need_stage "$out/answers-candidate.txt" answers
  if [[ -n ${PAIRS:-} ]]; then tier=control limit=$PAIRS; fi
  run=$out/$stage
  [[ ! -e $run ]] || die "$run exists: move the results of the earlier run away first"
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier "$tier" --kit jmh ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$old,binary=jvm,java=$java" --arm "candidate,commit=$new,binary=jvm,java=$java"
  for ((pair = 1; pair <= limit; pair++)); do
    if ((pair % 2)); then first=baseline second=candidate; else first=candidate second=baseline; fi
    rejected=()
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the first process")
    measure "$stage" "$first" "$pair"
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the second process")
    measure "$stage" "$second" "$pair"
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-$first.json" --arm "$first" --pair "$pair" --position 1 \
      --process "$pair" "${rejected[@]}"
    "${ledger[@]}" import-jmh --run "$run" --json "$run/$pair-$second.json" --arm "$second" --pair "$pair" --position 2 \
      --process "$pair" "${rejected[@]}"
    log "$stage: pair $pair done${rejected[1]:+, rejected: ${rejected[1]}}"
    [[ $tier != gate || $("${ledger[@]}" stop --run "$run" | tail -1) != stop ]] || break
  done
  if [[ $tier == gate ]]; then
    # A regression, or a run the ledger refuses to judge, fails the kit after all stages ran.
    "${ledger[@]}" judge --run "$run" || status=$?
  else
    "${ledger[@]}" commit --run "$run"
  fi
}

status=0
[[ $(git -C "$root" rev-parse --verify --quiet "$old^{commit}") == "$old" ]] || die "$old is no full commit SHA of $root"
[[ $(git -C "$root" rev-parse --verify --quiet "$new^{commit}") == "$new" ]] || die "$new is no full commit SHA of $root"
need_cmd "$java"
"$java" --version 2> /dev/null | grep '^openjdk 25\|^java 25' > /dev/null || die "$java is not Java 25: set JAVA_HOME"
need_cmd python3
for stage in "${stages[@]}"; do
  case $stage in
    build | stores | answers | read | walk | open | query | commit | update | load) ;;
    *) die "there is no stage $stage" ;;
  esac
done
for stage in "${stages[@]}"; do
  started=$SECONDS
  log "stage $stage"
  case $stage in
    build)
      build_arm baseline "$old"
      build_arm candidate "$new"
      ;;
    stores | answers | update) "stage_$stage" ;;
    *) pairs "$stage" ;;
  esac
  log "stage $stage took $((SECONDS - started)) s"
done
exit "$status"
