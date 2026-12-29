#!/usr/bin/env bash
# Runs the first program of the documentation the way a stranger does: a copy of the directory,
# outside this repository, started once with Maven and once with Gradle.
#
#   first-program.sh release                 the copy unchanged, against the release it names
#   first-program.sh build VERSION DIRECTORY against jars that
#                                            `./gradlew publishToMavenLocal -Pversion=VERSION
#                                            -Dmaven.repo.local=DIRECTORY` put into DIRECTORY
#
# `build` also removes the lines that the project marks as needed by old releases only. What is left
# names sirix-query alone and says nothing about logging, which is what JAPI-116 and JAPI-117
# promise. Needs JDK 25 in JAVA_HOME and mvn; the project brings Gradle.
set -euo pipefail

usage() {
  sed -n '2,13s/^# \{0,1\}//p' "$0" >&2
  exit 2
}

source_directory="$(cd "$(dirname "$0")/../../docs/examples/first-program" && pwd)"
mode="${1:-}"
case "$mode" in
  release) [ $# -eq 1 ] || usage ;;
  build) [ $# -eq 3 ] || usage ;;
  *) usage ;;
esac

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
project="$work/first-program"
mkdir "$project"
# Only what is under version control: a stranger has no build directories.
(cd "$source_directory" && cp -R pom.xml build.gradle.kts settings.gradle.kts gradlew gradle src "$project")

maven=(mvn --batch-mode --quiet -f "$project/pom.xml")
gradle=("$project/gradlew" --quiet --console=plain -p "$project")

if [ "$mode" = build ]; then
  version="$2"
  repository="$(cd "$3" && pwd)"
  [ -f "$repository/io/sirix/sirix-query/$version/sirix-query-$version.jar" ] || {
    echo "no sirix-query $version in $repository" >&2
    exit 1
  }
  python3 - "$project" <<'PYTHON'
import re
import sys
from pathlib import Path

project = Path(sys.argv[1])
MARK = 'Only 1.0.0-beta7 and older'
for name, after in (('pom.xml', r'(?:\s*<dependency>.*?</dependency>|\s*<argument>[^<]*</argument>)'),
                    ('build.gradle.kts', r'\n[^\n]*')):
    path = project / name
    comment = r'\n[ ]*(?:<!--|//) ' + re.escape(MARK) + (r'[^\n]*-->' if name == 'pom.xml' else r'[^\n]*')
    text, count = re.subn(comment + after, '', path.read_text(encoding='utf-8'), flags=re.S)
    if count != 2 or MARK in text or 'sirix-core' in text or 'logback' in text:
        sys.exit(f'{name}: expected two entries for old releases, removed {count}')
    path.write_text(text, encoding='utf-8')
PYTHON
  cat >"$work/settings.xml" <<XML
<settings><profiles><profile><id>build</id><activation><activeByDefault>true</activeByDefault></activation>
<repositories><repository><id>build</id><url>file://$repository</url></repository></repositories>
</profile></profiles></settings>
XML
  cat >"$work/build.init.gradle" <<GRADLE
allprojects { repositories { maven { url = uri('file://$repository') } } }
GRADLE
  maven+=(--global-settings "$work/settings.xml" "-Dsirix.version=$version")
  gradle+=(--init-script "$work/build.init.gradle" "-PsirixVersion=$version")
fi

# What each program prints, without what differs between runs: instants, the folder and the trailer
# that 1.0.0-beta7 prints when the JVM ends.
normalise() {
  sed -E -e 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<instant>/g' \
    -e 's/(The database is in ).*/\1<folder>/' -e '/^# \[StorageProfile\] dump called/d'
}

cat >"$work/OrderHistory.expected" <<'TEXT'
What changed between revision 1 and 3:
{"database":"shop","resource":"orders","old-revision":1,"new-revision":3,"diffs":[{"update":{"nodeKey":4,"path":"/[0]/price","type":"number","value":95}},{"update":{"nodeKey":5,"path":"/[0]/status","type":"string","value":"shipped"}}]}

The price in each revision:
{"revision":1,"price":100} {"revision":2,"price":95} {"revision":3,"price":95}

The price on 10 January
  as we knew it before the correction: 100
  as we know it now:                   95

The database is in <folder>
TEXT
cat >"$work/LawHistory.expected" <<'TEXT'
Revision 1, <instant>: Shops close at 20:00.
Revision 2, <instant>: Shops close at 22:00.

At <instant> the law said: Shops close at 20:00.

The database is in <folder>
TEXT

cat >"$work/LawInForce.expected" <<'TEXT'
What changed between revision 1 and 2:
let $doc := xn:doc('laws','opening-hours', 1)
return (
  replace value of node sdb:select-item($doc, 6) with "Shops close at 22:00."
)

The law in force on 1 July 2026
  as we knew it before the correction: Shops close at 20:00.
  as we know it now:                   Shops close at 22:00.

The database is in <folder>
TEXT

failures=0
check() { # tool program command...
  local tool="$1" program="$2" started=$SECONDS
  shift 2
  if ! "$@" >"$work/out" 2>"$work/err"; then
    echo "FAIL $tool $program: exit status not 0" >&2
    cat "$work/out" "$work/err" >&2
    failures=$((failures + 1))
  elif ! diff -u "$work/$program.expected" <(normalise <"$work/out") >&2; then
    echo "FAIL $tool $program: other output" >&2
    failures=$((failures + 1))
  else
    echo "ok   $tool $program ($((SECONDS - started)) s)"
  fi
}

programs=(OrderHistory LawHistory)
# The dates and the difference of XML are newer than the release the project names.
[ "$mode" = release ] || programs+=(LawInForce)
for program in "${programs[@]}"; do
  check maven "$program" "${maven[@]}" compile exec:exec "-Dexample=$program"
  check gradle "$program" "${gradle[@]}" run "-Pexample=$program"
done
[ "$failures" -eq 0 ]
