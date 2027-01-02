#!/usr/bin/env bash
# Paired cold and warm timing of the stored form of child references (issue 1395): the fixed-width
# form against the compact reference block (FMT-228). The plan, the cases and the decision rule are
# in docs/COMPACT_REFERENCE_BLOCK.md#timing-plan; the verdicts follow CONV-302.
#
#   parent-page-timing.sh <baseline commit> <candidate commit> <output directory>
#
# Both commits are full SHAs. Each arm is built in a git work tree of its commit under the output
# directory (remove them afterwards with `git worktree remove`); the two benchmark sources are taken
# from the candidate, so both arms run the same benchmark code. Each arm builds
# its own stores, because the two forms cannot read each other's files. The output directory must
# be on the device whose cold reads are of interest and holds the stores, the JMH results and two
# ledger runs, `cold` and `warm`.
#
# This is a latency measurement, not a test: it never runs in CI or in a test suite. Run it alone
# on a quiet machine. A pair whose machine was busy before either of its processes is recorded as
# rejected and replaced.
#
# Results go into the ledger named by SIRIX_BENCH_LEDGER, and the machine needs an entry in
# docs/bench/CONDITIONS.md (CONV-303); RUNNER, when set, is passed to the ledger as `--runner`.
#
# Environment: OBJECTS (default 360000), WINDOWS (default "3 32"), HEAP (default 4g, both arms),
# MAX_BUSY_PERCENT (default 5), MAX_ATTEMPTS (default 40 pairs per campaign), CAMPAIGNS (default
# "cold warm"), PAIRS (a fixed number of pairs: a control run without verdicts, for trying the kit out),
# GRADLE_ARGS (extra arguments of the two builds). JAVA_HOME, when set, has to be the
# JDK the build targets: the benchmark processes run on it.
set -euo pipefail

if (($# != 3)); then
  sed -n '2,26p' "$0"
  exit 2
fi
: "${SIRIX_BENCH_LEDGER:?name the results ledger (bundles/sirix-query/bench/common/README.md)}"
old=$1
new=$2
out=$(mkdir -p "$3" && cd "$3" && pwd)
root=$(git rev-parse --show-toplevel)
objects=${OBJECTS:-360000}
read -r -a windows <<< "${WINDOWS:-3 32}"
max_busy=${MAX_BUSY_PERCENT:-5}
pairs=${PAIRS:-}
max_attempts=${pairs:-${MAX_ATTEMPTS:-40}}
heap=${HEAP:-4g}
window_list=$(IFS=,; echo "${windows[*]}")
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
ledger=(python3 "$root/bundles/sirix-query/bench/common/bench_ledger.py")
evict=(python3 "$root/bundles/sirix-query/bench/common/evict.py")
sources=bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark
flags=(--enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED)

build() { # <arm> <commit>
  local tree=$out/src-$1
  if [[ ! -f $out/$1.jar ]]; then
    # A work tree, not an archive: the build asks git for the commit it is built from.
    [[ -d $tree ]] && git -C "$root" worktree remove --force "$tree"
    git -C "$root" worktree add --quiet --detach "$tree" "$2"
    git -C "$tree" checkout --quiet "$new" -- "$sources/ParentPageReadBenchmark.java" \
      "$sources/FragmentKeys.java" "$sources/IndirectPageReadBenchmark.java" "$sources/IndirectPageDecodeAllocationMain.java"
    # shellcheck disable=SC2086
    "$tree/gradlew" -p "$tree" --no-daemon --quiet ${GRADLE_ARGS:-} :sirix-benchmarks:jmhJar
    local jars=("$tree"/bundles/sirix-benchmarks/build/libs/*-jmh.jar)
    cp "${jars[0]}" "$out/$1.jar"
  fi
}

jmh() { # <arm> <result file> <jmh arguments...>
  local arm=$1 result=$2
  shift 2
  "$java" "${flags[@]}" -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true \
    -jvmArgsAppend "${flags[*]} -Xms$heap -Xmx$heap -Dsirix.parentBench.dir=$out/stores-$arm" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1
}

allocation() { # <arm> <result file> <jmh arguments...>: the allocation-leg settings of CONV-302
  local arm=$1 result=$2
  shift 2
  "$java" "${flags[@]}" -jar "$out/$arm.jar" "$@" -f 1 -t 1 -foe true -bm ss -bs 100000 -wi 3 -i 3 -prof gc \
    -jvmArgsAppend "${flags[*]} -Xmx3g -XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC -XX:-DoEscapeAnalysis \
-XX:-UseJVMCICompiler -Dsirix.parentBench.dir=$out/stores-$arm" \
    -rf json -rff "$result" > "${result%.json}.log" 2>&1
}

busy() { # percent of processor time in use over two seconds
  local a b
  a=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  sleep 2
  b=$(awk '/^cpu /{print $2+$3+$4+$7+$8+$9, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat)
  awk -v a="$a" -v b="$b" 'BEGIN{split(a,x," ");split(b,y," ");printf "%d", 100*(y[1]-x[1])/(y[2]-x[2]+1)}'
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

measure() { # <campaign> <arm> <pair>: one arm's processes of one pair, into $run/<pair>-<arm>.json
  local campaign=$1 arm=$2 pair=$3 window parts=()
  if [[ $campaign == cold ]]; then
    # One process per restore window, each behind an eviction of that arm's stores.
    for window in "${windows[@]}"; do
      "${evict[@]}" --verify "$out/stores-$arm" > "$run/$pair-$arm-w$window.evict" 2>&1
      jmh "$arm" "$run/$pair-$arm-w$window.json" 'ParentPageReadBenchmark.coldOpenPointRead$' \
        -p objects="$objects" -p window="$window"
      parts+=("$run/$pair-$arm-w$window.json")
    done
  else
    jmh "$arm" "$run/$pair-$arm-store.json" 'ParentPageReadBenchmark.(warmPointRead|uncachedPointRead|commit)$' \
      -p objects="$objects" -p window="$window_list"
    jmh "$arm" "$run/$pair-$arm-page.json" 'IndirectPageReadBenchmark.(decode|encode)$' \
      -p references=1024 -p fragments=2,31
    parts=("$run/$pair-$arm-store.json" "$run/$pair-$arm-page.json")
  fi
  merge "$run/$pair-$arm.json" "${parts[@]}"
}

campaign() { # <cold|warm>
  local name=$1 pair first second load rejected
  run=$out/$name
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
  if [[ $name == warm ]]; then
    # The allocation legs: one fresh process per arm and benchmark with the allocation profiler and no
    # timing, for the two paths that allocate nothing per operation.
    local arm
    for arm in baseline candidate; do
      allocation "$arm" "$run/alloc-$arm-store.json" 'ParentPageReadBenchmark.warmPointRead$' \
        -p objects="$objects" -p window="$window_list"
      allocation "$arm" "$run/alloc-$arm-page.json" 'IndirectPageReadBenchmark.encode$' \
        -p references=1024 -p fragments=2,31
      merge "$run/alloc-$arm.json" "$run/alloc-$arm-store.json" "$run/alloc-$arm-page.json"
      "${ledger[@]}" import-jmh --run "$run" --json "$run/alloc-$arm.json" --arm "$arm" --process 1 --allocation-leg
    done
  fi
  if [[ -n $pairs ]]; then
    "${ledger[@]}" commit --run "$run"
    return
  fi
  # A regression, or a run the ledger refuses to judge, fails the script after both campaigns ran.
  "${ledger[@]}" judge --run "$run" || status=$?
}

build baseline "$old"
build candidate "$new"
# Build each arm's stores once, outside every measurement.
for arm in baseline candidate; do
  for window in "${windows[@]}"; do
    jmh "$arm" "$out/build-$arm-w$window.json" 'ParentPageReadBenchmark.coldOpenPointRead$' \
      -p objects="$objects" -p window="$window"
  done
done
status=0
# Decoding allocates the decoded page, so it has no allocation leg. Its bytes per decode are counted
# exactly, outside the ledger; the candidate must not allocate more than the baseline.
for arm in baseline candidate; do
  "$java" "${flags[@]}" -XX:TieredStopAtLevel=1 -cp "$out/$arm.jar" \
    io.sirix.benchmark.IndirectPageDecodeAllocationMain 2> /dev/null | grep '^decode ' > "$out/decode-allocation-$arm.txt"
done
python3 - "$out" <<'PY' || status=$?
import sys
from pathlib import Path
figures = {}
for arm in ('baseline', 'candidate'):
    for line in (Path(sys.argv[1]) / f'decode-allocation-{arm}.txt').read_text().splitlines():
        fields = dict(field.split('=') for field in line.split()[1:])
        figures.setdefault((int(fields['references']), int(fields['fragments'])), {})[arm] = (
            int(fields['allocated']), int(fields['image']))
more = False
for (references, fragments), arms in sorted(figures.items()):
    (old, old_image), (new, new_image) = arms['baseline'], arms['candidate']
    print(f'decode of {references} references with {fragments} fragments: image {old_image} -> {new_image} bytes, '
          f'allocated {old} -> {new} bytes')
    more |= new > old
if more:
    print('FAIL: the candidate allocates more per decode than the baseline')
sys.exit(1 if more else 0)
PY
for name in ${CAMPAIGNS:-cold warm}; do
  campaign "$name"
done
exit "$status"
