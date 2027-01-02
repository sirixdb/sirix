#!/usr/bin/env bash
# The key lists of the secondary indexes as packed gaps (FMT-290, FMT-291) against the form before: the
# same cases on a build of each side, one table at the end. The cases, and what has to hold before the
# format is fixed, are in docs/PACKED_GAPS.md#the-measurement-that-decides.
#
#   packed-gaps-timing.sh <directory> [stage...]
#
# Without a stage all three run, in this order; what an earlier run left is kept:
#
#   build   a benchmark jar of each side, both with the cases of this checkout
#   count   two processes a side: one with fixed work whose garbage is never collected, for the
#           allocated bytes, and one for page reads, bytes written and the answers, which have to be
#           the same. Needs no quiet machine
#   time    pairs of processes, before and after in turn, until CONV-302 allows a verdict: 10 to 20
#           pairs. Run it alone on a quiet machine, with an entry in docs/bench/CONDITIONS.md (CONV-303)
#
# The exit status is 0 when nothing takes more than 4 % longer and nothing allocates or reads more. The
# table is also in <directory>/table.txt. A case whose times scatter too much is named `unstable`: it was
# not judged, and that is no pass.
#
# Everything is written below <directory>: two clones, Gradle's home, the stores, the results and, unless
# SIRIX_BENCH_LEDGER names the durable one, the ledger. It must be outside the checkout and on the device
# that is of interest. This is a measurement: it never runs in CI.
#
# Environment:
#   BASELINE, CANDIDATE  the two commits; default: the last one of the joined format without packed gaps,
#                        and HEAD. Fixed by the first run in <directory>
#   RECORDS              records of the store, default 200000; LOADED: of the two load cases, a quarter
#                        of that
#   SCALE                percent of the usual rounds of a timed process, default 100
#   HEAP                 of a timed process, default 4g; COUNT_HEAP: of the process that collects nothing,
#                        default 6g
#   CPUS                 a list for taskset; default: no pinning
#   MAX_BUSY_PERCENT     a pair that finds the machine busier is rejected and replaced, default 5
#   MAX_ATTEMPTS         pairs at most, rejected ones included, default 40
#   PAIRS                a fixed number of pairs: a control run without verdicts, for trying the kit
#   SMALL=1              small stores and two such pairs, a few minutes after the build
#   JAVA_HOME            the JDK the build targets; GRADLE_ARGS: more arguments for the two builds
#   RUNNER               passed to the ledger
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
((${#stages[@]})) || stages=(build count time)
for stage in "${stages[@]}"; do
  case $stage in build | count | time) ;; *) die "there is no stage '$stage'" ;; esac
done

if [[ -n ${SMALL:-} ]]; then
  : "${RECORDS:=5000}" "${SCALE:=10}" "${PAIRS:=2}" "${HEAP:=2g}" "${COUNT_HEAP:=3g}"
fi
records=${RECORDS:-200000}
loaded=${LOADED:-$((records / 4))}
scale=${SCALE:-100}
heap=${HEAP:-4g}
max_busy=${MAX_BUSY_PERCENT:-5}
limit=${PAIRS:-${MAX_ATTEMPTS:-40}}
pinned=()
if [[ -n ${CPUS:-} ]]; then
  need_cmd taskset
  pinned=(taskset -c "$CPUS")
fi
for number in "$records" "$loaded" "$scale" "$limit" "$max_busy"; do
  [[ $number =~ ^[0-9]+$ ]] || die "'$number' is no number"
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
ledger=(python3 "$scripts/../../sirix-query/bench/common/bench_ledger.py")
# The ledger refuses a machine that the record of conditions does not know, a hosted class apart. Say so before the
# build and the counts, not after them.
conditions=${SIRIX_BENCH_CONDITIONS:-$root/docs/bench/CONDITIONS.md}
if [[ " ${stages[*]} " == *" time "* && -z ${RUNNER:-} ]]; then
  fingerprint=$("${ledger[@]}" fingerprint | head -1)
  grep -qF "$fingerprint" "$conditions" || die "no entry of $conditions has the fingerprint $fingerprint of this" \
    "machine (CONV-303). Add one, or run the stages that need none: $0 $out build count"
fi
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED)

if [[ ! -f $out/commits ]]; then
  for name in "${BASELINE:-4e8aabf6d71306007fc7a69b9ca868364247ef44}" "${CANDIDATE:-HEAD}"; do
    git -C "$root" rev-parse --verify --quiet "$name^{commit}" || die "there is no commit $name here"
  done | paste -sd' ' > "$out/commits.part"
  mv "$out/commits.part" "$out/commits"
fi
read -r baseline candidate < "$out/commits"
[[ $baseline != "$candidate" ]] || die "both sides are commit $candidate"
log "before: $baseline, after: $candidate"

benchmark=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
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
  cp "$root/$benchmark"/{PackedGapsKitMain,BenchLogging}.java "$tree/$benchmark/"
  log "building $arm, commit $2"
  # shellcheck disable=SC2086
  GRADLE_USER_HOME=$home "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} \
    :sirix-benchmarks:jmhJar > "$out/build-$arm.log" 2>&1 || die "the build of $arm failed, see $out/build-$arm.log"
  jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
  cp "${jars[0]}" "$out/$arm.jar.part"
  mv "$out/$arm.jar.part" "$out/$arm.jar"
}

kit() { # <arm> <result> <store|run> <JVM options...> -- [scale, records to load]
  local arm=$1 result=$2 action=$3 options=()
  shift 3
  while [[ $1 != -- ]]; do
    options+=("$1")
    shift
  done
  shift
  "${pinned[@]}" "$java" "${flags[@]}" "${options[@]}" -cp "$out/$arm.jar" io.sirix.benchmark.PackedGapsKitMain \
    "$action" "$out/stores/$records-$arm" "$records" "$@" > "$result.log" 2>&1 || die "a process failed, see $result.log"
  grep -P '^(CASE|ANSWER)\t' "$result.log" > "$result.tsv" || [[ $action == store ]] || die "no results in $result.log"
}

stores() {
  local arm place
  for arm in baseline candidate; do
    place=$out/stores/$records-$arm
    [[ ! -f $place/complete ]] || continue
    rm -rf "$place"
    mkdir -p "$place"
    kit "$arm" "$place/store" store "-Xmx$heap" --
    touch "$place/complete"
  done
}

count() {
  local arm
  build
  stores
  mkdir -p "$out/count"
  for arm in baseline candidate; do
    # The allocation leg of CONV-302: as the code writes it, with fixed work and nothing collected.
    # A load allocates gigabytes, so that it is a tenth of the size here.
    kit "$arm" "$out/count/$arm-allocation" run -XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC \
      "-Xmx${COUNT_HEAP:-6g}" -XX:-DoEscapeAnalysis -XX:-UseJVMCICompiler -- 5 "$((loaded / 10))"
    kit "$arm" "$out/count/$arm-work" run "-Xmx$heap" -- 30 "$loaded"
  done
  log "counted"
}

build() {
  build_arm baseline "$baseline"
  build_arm candidate "$candidate"
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
}

record() { # <arm> <pair> <position> [--rejected <reason>]
  local arm=$1 pair=$2 position=$3 kind name rest nanoseconds
  shift 3
  while IFS=$'\t' read -r kind name _ nanoseconds rest; do
    [[ $kind == CASE ]] || continue
    "${ledger[@]}" record --run "$run" --benchmark "$name" --param records="$records" --metric ns_per_op --unit ns/op \
      --value "$nanoseconds" --arm "$arm" --pair "$pair" --position "$position" --process "$pair" "$@" \
      > /dev/null
  done < "$run/$pair-$arm.tsv"
}

pairs() {
  local pair first second load rejected tier=gate
  build
  stores
  [[ -z ${PAIRS:-} ]] || tier=control
  run=$out/time
  # Results are never mixed: those of an earlier run move aside.
  [[ ! -e $run ]] || mv "$run" "$run-$(date +%Y%m%d-%H%M%S)"
  mkdir "$run"
  "${ledger[@]}" begin --out "$run" --tier "$tier" --kit packed-gaps ${RUNNER:+--runner "$RUNNER"} \
    --arm "baseline,commit=$baseline,binary=jvm,java=$java" --arm "candidate,commit=$candidate,binary=jvm,java=$java"
  : > "$run/accepted"
  for ((pair = 1; pair <= limit; pair++)); do
    if ((pair % 2)); then first=baseline second=candidate; else first=candidate second=baseline; fi
    rejected=()
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the first process")
    kit "$first" "$run/$pair-$first" run "-Xms$heap" "-Xmx$heap" -- "$scale" "$loaded"
    load=$(busy)
    ((load <= max_busy)) || rejected=(--rejected "machine $load % busy before the second process")
    kit "$second" "$run/$pair-$second" run "-Xms$heap" "-Xmx$heap" -- "$scale" "$loaded"
    record "$first" "$pair" 1 "${rejected[@]}"
    record "$second" "$pair" 2 "${rejected[@]}"
    ((${#rejected[@]})) || echo "$pair" >> "$run/accepted"
    log "pair $pair done${rejected[1]:+, rejected: ${rejected[1]}}"
    if [[ $tier == gate && $("${ledger[@]}" stop --run "$run" | tail -1) == stop ]]; then
      touch "$run/judged"
      break
    fi
  done
  if [[ $tier == gate ]]; then
    # A run that did not reach its stop point is refused here, and the table then has no verdict either.
    "${ledger[@]}" judge --run "$run" > "$run/verdict.txt" || status=$?
  else
    "${ledger[@]}" commit --run "$run"
  fi
}

status=0
for stage in "${stages[@]}"; do
  started=$SECONDS
  log "stage $stage"
  case $stage in time) pairs ;; *) "$stage" ;; esac
  log "stage $stage took $((SECONDS - started)) s"
done
if [[ -d $out/count || -d $out/time ]]; then
  set +e
  trap - ERR
  python3 "$scripts/packed_gaps_table.py" "$out" | tee "$out/table.txt"
  table=${PIPESTATUS[0]}
  ((table == 0)) || status=$table
fi
exit "$status"
