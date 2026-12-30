#!/usr/bin/env bash
# The whole 1.0 format against main: builds both once and runs the timing kits of its parts on these two
# builds. What each part promised, where the parts meet and what costs more than on main is in
# docs/FORMAT_INTEGRATION.md; the verdicts of the kits follow CONV-302.
#
#   format-integration-timing.sh <directory> [stage...]
#
# A stage is a phase, or a phase and a kit, such as `count` or `count-hot-leaf`. Each can be started
# alone: what it needs from the build and the stores is made first, and what is there is kept. Without a
# stage all of them run in this order:
#
#   build   one benchmark jar for main and one for this branch, both with the benchmarks of the branch
#   count   per kit: the stores of both builds, a comparison of their answers, then instructions, cache
#           misses, allocated and stored bytes, old against new. No timing. `count-bytes` comes last and
#           compares pages and bytes by page kind over the stores that the kits made, and of commits
#   warm    timed pairs over resident pages
#   cold    timed pairs behind an eviction of the stores
#   write   timed pairs of commits and loads
#   checksums  what the checksums of FMT-249 cost alone. Not part of a run without a stage. The arms are
#           the commit that added them and its parent, in <directory>/checksums; counts, cold and write runs
#           of the kits that read index leaves, older fragments and overflow pages
#
#   kit                 part of the format                 warm            cold   write
#   change-log          change log (FMT-237 to FMT-239)    steps, reads    cold   writes
#   temporal-aggregate  aggregates (FMT-601 to FMT-605)    warm            cold   write
#   projection-forms    integer forms (FMT-240)            lane, warm      cold   commit, load
#   hot-leaf            index leaves (FMT-233 to FMT-236)  warm, page      cold   commit, load
#   node-history        node history (FMT-241 to FMT-243)  warm            cold   commit
#   parent-page         parent pages (FMT-228 to FMT-232)  warm            cold   -
#
# The warm run of parent-page contains its commits. Its count is the allocation of a decode only.
#
# Start with `count`: it sees changes far below the 4 % that a timed gate resolves and needs no quiet
# machine. Then `write`, where all parts work together, then `warm`. A kit that fails, or that judges a
# regression, does not stop the others; the driver names it at the end and exits with status 1.
#
# Minutes each stage took with SMALL=1, on a container with 4 processors and beside other work. They show that
# every stage runs; at full size, with 10 to 40 pairs, a timed stage takes far longer, and that was not tried:
#
#   build 3 to 4            count   warm   cold   write
#   change-log                 29      4      1       2
#   temporal-aggregate         16      9      2       2
#   projection-forms           25     25      1       3
#   hot-leaf                   16     15      2       1
#   node-history               21     35      1       4
#   parent-page                 1      7      1       -
#   bytes                       1
#
# Everything is written below <directory>: two clones, Gradle's home, the stores, one directory of
# results per kit, temporary files and, unless SIRIX_BENCH_LEDGER names the durable one, the ledger. It
# must be on the device whose cold reads are of interest and outside the checkout. This is a measurement:
# it never runs in CI. Run it alone on a quiet machine, whose entry in docs/bench/CONDITIONS.md the timed
# stages need (CONV-303).
#
# Environment:
#   BASELINE, CANDIDATE  the two commits; default: the merge base of HEAD and origin/main, and HEAD. Fixed
#                        by the first stage that runs in <directory>
#   BEFORE_CHECKSUMS     the old arm of `checksums`; default: the parent of the commit that added FMT-249
#   KITS                 the kits to run, separated by spaces; default: all, in the order of the table
#   SMALL=1              small stores and one pair per timed stage, for trying the driver. No verdicts
#   SIRIX_BENCH_LEDGER   the results ledger, default <directory>/ledger.jsonl; RUNNER goes to it
#   JAVA_HOME            the JDK the build targets; GRADLE_ARGS: more arguments for the two builds
#   Every other variable reaches the kits. The names that several kits share, such as HEAP, PERF, CPUS or
#   MAX_BUSY_PERCENT, then hold for all of them; the header of each kit lists its own.
set -Eeuo pipefail

if (($# < 1)) || [[ $1 == -* ]]; then
  sed -n '2,/^set -E/{/^set -E/d;s/^# \{0,1\}//;p}' "$0"
  exit 2
fi
scripts=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=bundles/sirix-query/bench/common/bench-common.sh
. "$scripts/../../sirix-query/bench/common/bench-common.sh"
trap 'die "a command failed in line $LINENO"' ERR

root=$REPO_ROOT
mkdir -p "$1"
out=$(cd "$1" && pwd -P)
case $out/ in "$root"/*) die "the directory must be outside the checkout $root" ;; esac
shift
stages=("$@")
((${#stages[@]})) || stages=(build count warm cold write)

all_kits=(change-log temporal-aggregate projection-forms hot-leaf node-history parent-page)
read -r -a kits <<< "${KITS:-${all_kits[*]}}"
unset KITS
for kit in "${kits[@]}"; do
  [[ " ${all_kits[*]} " == *" $kit "* ]] || die "there is no kit '$kit'"
done
for stage in "${stages[@]}"; do
  case $stage in
    build | count | warm | cold | write | count-bytes | checksums) ;;
    count-* | warm-* | cold-* | write-*)
      [[ " ${all_kits[*]} " == *" ${stage#*-} "* && $stage != write-parent-page ]] || die "there is no stage '$stage'"
      ;;
    *) die "there is no stage '$stage'" ;;
  esac
done

need_cmd git
need_cmd python3
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
need_cmd "$java" "set JAVA_HOME to the JDK the build targets"
# Options from the environment would change what is measured.
unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS JDK_JAVA_OPTIONS
needed=$(sed -n 's/.*JavaLanguageVersion\.of(\([0-9]*\)).*/\1/p' "$root/build.gradle" | head -1)
found=$("$java" -XshowSettings:properties -version 2>&1 | awk '$1 == "java.specification.version" {print $3}')
((found >= needed)) || die "$java is Java $found, but the build targets Java $needed; set JAVA_HOME"
export SIRIX_BENCH_LEDGER=${SIRIX_BENCH_LEDGER:-$out/ledger.jsonl}
export TMPDIR=$out/tmp
mkdir -p "$TMPDIR"
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED "-Djava.io.tmpdir=$TMPDIR")

if [[ ! -f $out/commits ]]; then
  candidate=$(git -C "$root" rev-parse --verify --quiet "${CANDIDATE:-HEAD}^{commit}") || die "no commit ${CANDIDATE:-HEAD}"
  baseline=${BASELINE:-$(git -C "$root" merge-base origin/main "$candidate" || true)}
  baseline=$(git -C "$root" rev-parse --verify --quiet "$baseline^{commit}") \
    || die "no merge base with origin/main; fetch it or name BASELINE"
  [[ $baseline != "$candidate" ]] || die "both arms are commit $candidate"
  echo "$baseline $candidate" > "$out/commits"
fi
read -r baseline candidate < "$out/commits"
export BASELINE=$baseline CANDIDATE=$candidate OLD=$baseline NEW=$candidate

# The benchmark code of the kits, which both arms take from the candidate. What it measures is each arm's own.
benchmark=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
bitemporal=bundles/sirix-query/src/main/java/io/sirix/query/bench/bitemporal
shared_sources=(
  "$benchmark"/ChangeLog{Operations,StoreOperations,KitMain,Benchmark}.java
  "$benchmark"/TemporalAggregate{Benchmark,KitMain,Operation,Stores}.java
  "$bitemporal"/Bitemporal{Campaign,GenerateMain,SirixLoadMain,SirixRunMain}.java
  "$benchmark"/ProjectionForms{Store,Main,Benchmark}.java "$benchmark"/ProjectionLaneBenchmark.java
  "${benchmark%benchmark}"index/projection/ProjectionLaneKernels.java
  "$benchmark"/HotLeaf{AnswersMain,CommitBenchmark,CountMain,StoreBenchmark,StoreWork,TimingBenchmark,Work}.java
  "$benchmark"/WorkCounter.java
  "$benchmark"/NodeHistory{Stores,Benchmark,PageBenchmark,AnswersMain,CountMain}.java
  "$benchmark"/{FragmentKeys,ParentPageReadBenchmark,IndirectPageReadBenchmark,IndirectPageDecodeAllocationMain}.java
)

build_arm() { # <arm> <commit>
  local arm=$1 tree=$out/src-$1 user=${GRADLE_USER_HOME:-$HOME/.gradle} home=$out/gradle-home shared jars
  [[ ! -f $out/$arm.jar ]] || return 0
  mkdir -p "$home"
  # Downloads that are there already are read, but nothing is written outside of the directory.
  if [[ -d $user/caches/modules-2 ]]; then export GRADLE_RO_DEP_CACHE=$user/caches; fi
  for shared in init.d gradle.properties wrapper; do
    [[ ! -e $user/$shared || -e $home/$shared ]] || cp -R "$user/$shared" "$home/$shared"
  done
  rm -rf "$tree"
  # A clone that borrows this repository's objects: a work tree would be recorded in it.
  git clone --quiet --shared --no-checkout "$root" "$tree"
  git -C "$tree" checkout --quiet --detach "$2"
  git -C "$tree" checkout --quiet "$candidate" -- "${shared_sources[@]}"
  log "building $arm, commit $2"
  # shellcheck disable=SC2086
  GRADLE_USER_HOME=$home "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} \
    :sirix-benchmarks:jmhJar > "$out/build-$arm.log" 2>&1 || die "the build of $arm failed, see $out/build-$arm.log"
  jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$out/$arm.jar.part"
  mv "$out/$arm.jar.part" "$out/$arm.jar"
}

build() {
  build_arm baseline "$baseline"
  build_arm candidate "$candidate"
}

# Puts both builds where <kit> looks for its own, so that its stage `build` finds nothing to do.
hand_over() { # <kit>
  local arm dir=$out/$1
  build
  mkdir -p "$dir"
  for arm in baseline candidate; do
    [[ -e $dir/$arm.jar ]] || ln "$out/$arm.jar" "$dir/$arm.jar"
  done
  case $1 in
    projection-forms)
      echo "$baseline-$candidate" > "$dir/baseline.commit"
      echo "$candidate-$candidate" > "$dir/candidate.commit"
      ;;
    node-history) echo "$baseline $candidate" | tee "$dir/baseline.commit" > "$dir/candidate.commit" ;;
  esac
}

# The settings of SMALL=1, as each kit names them.
small() { # <kit>
  [[ -n ${SMALL:-} ]] || return 0
  case $1 in
    change-log) echo RECORDS=2000 REVISIONS=12 HEAP=1g PAIRS=1 QUICK=1 ;;
    temporal-aggregate)
      # Each commit of 200 changes removes 25 records for good: a smaller store runs out of them.
      echo TIER=development SIZES=10000 HEAP=2g MIN_PAIRS=1 MAX_PAIRS=1 COUNT_SECONDS=2 COUNT_SCALE=20 MIN_FREE_GIB=8
      ;;
    projection-forms)
      echo ROWS=20000 LOAD_ROWS=5000 HEAP=1g PAGE_MEMORY=2g PAIRS=1 COUNT_PROCESSES=1 COUNT_WARMUP=1
      ;;
    hot-leaf) echo RECORDS=2000 COMMITS=2 HEAP=1g PAIRS=1 COUNT_RUNS=1 MIN_MEMORY_GB=2 ;;
    node-history) echo SIZE=20000 HEAP=1g PAIRS=1 COUNT_ROUNDS=1 COUNT_SCALE=10 ;;
    parent-page) echo OBJECTS=20000 WINDOWS=3 HEAP=1g PAIRS=1 ;;
  esac
}

run_kit() { # <kit> <stage of the kit...>
  local kit=$1 settings
  shift
  read -r -a settings <<< "$(small "$kit")"
  hand_over "$kit"
  case $kit in
    hot-leaf | node-history)
      env "${settings[@]}" "$scripts/$kit-timing.sh" "$baseline" "$candidate" "$out/$kit" "$@"
      ;;
    parent-page)
      # It takes its campaigns from a variable, and makes a new directory for each.
      local campaign=$1
      [[ ! -d $out/$kit/$campaign ]] || mv "$out/$kit/$campaign" "$out/$kit/$campaign-$(date +%s)"
      (cd "$root" && env "${settings[@]}" CAMPAIGNS="${campaign/count/ }" \
        "$scripts/$kit-timing.sh" "$baseline" "$candidate" "$out/$kit")
      ;;
    *) env "${settings[@]}" "$scripts/$kit-timing.sh" "$out/$kit" "$@" ;;
  esac
}

census=bundles/sirix-query/bench/format-bytes/PageKindCensus.java
order_stores=bundles/sirix-query/bench/hot-leaf-bytes/HotLeafStores.java

compare_bytes() { # <title> <arguments of the census...>
  echo
  echo "$1"
  shift
  "$java" --source 25 "$out/PageKindCensus.java" --compare "$@"
}

count_bytes() {
  local arm records=100000 changes store
  [[ -z ${SMALL:-} ]] || records=10000
  build
  git -C "$root" show "$candidate:$census" > "$out/PageKindCensus.java"
  git -C "$root" show "$candidate:$order_stores" > "$out/HotLeafStores.java"
  for arm in baseline candidate; do
    for changes in 1 200 5000; do
      store=$out/bytes/$arm-$changes
      [[ ! -f $store.done ]] || continue
      rm -rf "$store"
      mkdir -p "$out/bytes"
      "$java" "${flags[@]}" -Xmx3g -cp "$out/$arm.jar" --source 25 "$out/HotLeafStores.java" \
        json "$store" "$records" 4 "$changes" > "$store.log" 2>&1 || die "no store $store, see $store.log"
      touch "$store.done"
    done
  done
  {
    if [[ -d $out/temporal-aggregate/stores-candidate/sh1 ]]; then
      compare_bytes "Supply History 1" "$out"/temporal-aggregate/stores-{baseline,candidate}/sh1
    else
      echo "Supply History 1: not there, run count-temporal-aggregate first"
    fi
    compare_bytes "$records orders in one commit, then four commits of one order" "$out"/bytes/{baseline,candidate}-1
    for changes in 1 200 5000; do
      compare_bytes "A commit of $changes orders" --last 4 "$out"/bytes/{baseline,candidate}-"$changes"
    done
  } | tee "$out/bytes.txt"
}

# A kit that starts and is then refused by the ledger leaves a directory that blocks its next start, so
# the driver asks before the first one.
require_conditions() {
  local record=${SIRIX_BENCH_CONDITIONS:-$root/docs/bench/CONDITIONS.md} fingerprint
  # The ledger accepts a hosted runner by its class.
  [[ ${RUNNER:-} != *kind=hosted* ]] || return 0
  fingerprint=$(python3 "$scripts/../../sirix-query/bench/common/bench_ledger.py" fingerprint \
    ${RUNNER:+--runner "$RUNNER"} | head -1)
  grep -q "$fingerprint" "$record" ||
    die "timed stages need an entry of this machine in $record; its fingerprint is $fingerprint (CONV-303)"
}
for stage in "${stages[@]}"; do
  case $stage in warm* | cold* | write* | checksums) require_conditions && break ;; esac
done

# The commit that added the checksums against its parent, with the driver and the kits of that commit, so that
# nothing but the checksums differs: the commits behind it change the same reads and commits.
checksums() {
  local before=${BEFORE_CHECKSUMS:-} added kit chosen=() parts=() tree=$out/checksums-driver
  added=$(git -C "$root" log --diff-filter=A --format=%H "$candidate" -- \
    bundles/sirix-core/src/main/java/io/sirix/page/OverflowReferences.java | tail -1)
  [[ -n $added ]] || die "$candidate has no checksums of FMT-249"
  [[ -n $before ]] || before=$added^
  for kit in hot-leaf projection-forms node-history parent-page; do
    [[ " ${kits[*]} " == *" $kit "* ]] || continue
    chosen+=("$kit")
    parts+=("count-$kit" "cold-$kit")
  done
  for kit in hot-leaf projection-forms; do
    [[ " ${chosen[*]} " != *" $kit "* ]] || parts+=("write-$kit")
  done
  ((${#parts[@]})) || die "none of the kits ${kits[*]} reads what FMT-249 changes"
  if [[ ! -d $tree ]]; then
    git clone --quiet --shared --no-checkout "$root" "$tree"
    git -C "$tree" checkout --quiet --detach "$added"
  fi
  (cd "$tree" && env -u BEFORE_CHECKSUMS BASELINE="$before" CANDIDATE="$added" KITS="${chosen[*]}" \
    bundles/sirix-benchmarks/scripts/format-integration-timing.sh "$out/checksums" "${parts[@]}")
}

failed=()
run() { # <stage> <command...>: a stage in a process of its own, so that it can fail alone
  local stage=$1 started=$SECONDS state=done
  shift
  log "== $stage"
  # A subshell in a condition would run without `set -e`.
  set +e
  trap - ERR
  (
    set -Ee
    trap 'die "a command failed in line $LINENO"' ERR
    "$@"
  )
  (($? == 0)) || { state=FAILED; failed+=("$stage"); }
  set -e
  trap 'die "a command failed in line $LINENO"' ERR
  log "== $stage $state after $((SECONDS - started)) s"
  echo "$stage $state $((SECONDS - started)) s" >> "$out/durations.txt"
}

run_stage() { # <phase>-<kit>
  local kit=${1#*-}
  # Nothing is timed before both builds gave the same answers: most kits refuse it otherwise.
  case $1 in
    count-bytes) run "$1" count_bytes ;;
    count-parent-page) run "$1" run_kit "$kit" count ;;
    count-*) run "$1" run_kit "$kit" build stores answers count ;;
    warm-change-log) run "$1" run_kit "$kit" build stores answers steps reads ;;
    warm-projection-forms) run "$1" run_kit "$kit" build stores lane warm ;;
    warm-hot-leaf) run "$1" run_kit "$kit" build stores answers warm page ;;
    warm-parent-page) run "$1" run_kit "$kit" warm ;;
    warm-*) run "$1" run_kit "$kit" build stores answers warm ;;
    cold-parent-page) run "$1" run_kit "$kit" cold ;;
    cold-*) run "$1" run_kit "$kit" build stores answers cold ;;
    write-change-log) run "$1" run_kit "$kit" build stores answers writes ;;
    write-temporal-aggregate) run "$1" run_kit "$kit" build stores answers write ;;
    write-node-history) run "$1" run_kit "$kit" build stores commit ;;
    write-*) run "$1" run_kit "$kit" build stores answers commit load ;;
  esac
}

for stage in "${stages[@]}"; do
  case $stage in
    build) run build build ;;
    checksums) run checksums checksums ;;
    count | warm | cold | write)
      for kit in "${kits[@]}"; do
        [[ $stage-$kit == write-parent-page ]] || run_stage "$stage-$kit"
      done
      [[ $stage != count ]] || run_stage count-bytes
      ;;
    *) run_stage "$stage" ;;
  esac
done
((${#failed[@]} == 0)) || die "these stages failed or found a regression: ${failed[*]}"
