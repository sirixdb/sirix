#!/bin/bash
# Counts what reads and commits execute, in a base revision and in the working tree, side by side.
#
#   CP=<test runtime class path of sirix-core> docs/model-checking/cost/count.sh <base revision>
#
# The working tree has to be compiled (./gradlew :sirix-core:compileTestJava). The files of the base that
# differ are compiled into a temporary directory that goes before the class path. A few minutes.
# SCOPE=all also counts the libraries, streams and fork/join tasks, which a comparison needs when code moves between them.
set -eu
cd "$(dirname "$0")/../../.."
base=${1:?base revision}; work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
main=bundles/sirix-core/src/main/java
mkdir -p "$work"/{src,base,tool,before,after}
git diff --name-only --diff-filter=MD "$base" -- $main | xargs git archive "$base" | tar x -C "$work/src"
modules=(--add-modules jdk.incubator.vector)
find "$work/src" -name '*.java' -print0 | xargs -0 javac -nowarn -proc:none "${modules[@]}" -cp "$CP" -d "$work/base" 2>/dev/null
javac -nowarn "${modules[@]}" -cp "$CP" -d "$work/tool" docs/model-checking/cost/*.java
printf 'Premain-Class: cost.Counter\nCan-Retransform-Classes: true\nBoot-Class-Path: counter.jar\n' > "$work/manifest"
jar cfm "$work/counter.jar" "$work/manifest" -C "$work/tool" cost/Counter.class -C "$work/tool" "cost/Counter\$1.class"
run() {
  java -Xmx2g -Xss8m "${modules[@]}" --enable-native-access=ALL-UNNAMED -javaagent:"$work/counter.jar=${SCOPE:-product}" \
    -cp "$1$CP:$work/tool" cost.Operations "$work/$2" > "$work/$2.tsv" 2> "$work/$2.err" \
    || { tail -5 "$work/$2.err"; return 1; }
  grep '^not counted' "$work/$2.err" || true
}
run "$work/base:" before & first=$!
run "" after
wait $first
python3 - "$work" <<'PY'
import sys
def rows(name):
    return [line.rstrip('\n').split('\t') for line in open(f'{sys.argv[1]}/{name}.tsv') if '\t' in line]
before, after = rows('before'), rows('after')
print('| ' + ' | '.join(before[0]) + ' |\n|' + '---|' * len(before[0]))
for old, new in zip(before[1:], after[1:], strict=True):
    print(f'| {old[0]} | ' + ' | '.join(
        f'{int(x):,}' if x == y else f'{int(x):,} → {int(y):,}' for x, y in zip(old[1:], new[1:])) + ' |')
PY
