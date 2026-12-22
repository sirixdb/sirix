#!/usr/bin/env bash
# Smoke test of one published artifact (spec: OPS-104).
#
#   smoke.sh FILE.tar.gz      native archive of sirix-cli or sirix-rest-api
#   smoke.sh FILE.jar         REST server fat jar, run with `java`
#   smoke.sh image:REFERENCE  REST server container image
#   smoke.sh maven:VERSION    every jar of a release, resolved like a user's build resolves it
#
# Every artifact stores a resource, queries it, diffs two revisions, reverts, shuts down and
# reads everything back after a restart. Each output must equal the text below exactly; only
# commit timestamps may vary. Exit 0: all steps held. Exit 1: a step failed, named on stderr.
# Exit 2: wrong usage.
#
# Environment:
#   SMOKE_TIMEOUT           seconds one step may take (default 60)
#   SMOKE_STOP_TIMEOUT      seconds a server may take to stop after SIGTERM (default 30)
#   SMOKE_REPOSITORY        repository with the jars under test (default: Maven Central)
#   SMOKE_REPOSITORY_TOKEN  bearer token for that repository, if it needs one
#   SMOKE_EXTRA_REPOSITORY  one more repository for dependencies; a release never sets it
set -euo pipefail

usage() {
  sed -n '4,7s/^# *//p' "${BASH_SOURCE[0]}" >&2
  exit 2
}
[[ $# -eq 1 && -n "$1" ]] || usage
artifact=$1
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
step_timeout=${SMOKE_TIMEOUT:-60}
stop_timeout=${SMOKE_STOP_TIMEOUT:-30}
[[ "$step_timeout" =~ ^[1-9][0-9]*$ && "$stop_timeout" =~ ^[1-9][0-9]*$ ]] || {
  echo 'SMOKE_TIMEOUT and SMOKE_STOP_TIMEOUT must be positive seconds' >&2
  exit 2
}

work=$(mktemp -d)
subject=$artifact
server_pid=
container=
graceful='Graceful shutdown complete'
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "$server_pid" ]]; then
    kill -KILL "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  [[ -z "$container" ]] || docker rm -f "$container" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() { # step, message
  echo "FAIL: $subject: $1: $2" >&2
  if [[ -s "$work/server.log" ]]; then
    echo '--- last lines of the server log' >&2
    tail -n 40 "$work/server.log" >&2
  fi
  exit 1
}
passed() { echo "ok: $subject: $1"; }

# --- Expected results ----------------------------------------------------------------------------

keyboard='{"id":1,"name":"keyboard","price":49.9}'
mouse='{"id":2,"name":"mouse","price":19.9}'
monitor='{"id":3,"name":"monitor","price":199}'
original="[$keyboard,$mouse]"
# The change of revision 2 when the monitor is put in front, as every diff but the server's reports it.
diff_at_front='{"database":"shop","resource":"products","old-revision":1,"new-revision":2,"diffs":[{"insert":{"nodeKey":10,"insertPositionNodeKey":1,"insertPosition":"asFirstChild","path":"/[0]","type":"jsonFragment","data":"{\"id\":3,\"name\":\"monitor\",\"price\":199}"}}]}'
instant='"revisionTimestamp":"<instant>"'

# Replaces well-formed UTC instants, and nothing else, so that the rest compares byte for byte.
mask_instants() {
  sed -E 's/"(revisionTimestamp|timestamp)":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]{1,9})?)?Z"/"\1":"<instant>"/g'
}

expect() { # step, expected text, file with the actual output
  mask_instants <"$3" >"$work/masked"
  printf '%s' "$2" >"$work/expected"
  if ! cmp -s "$work/expected" "$work/masked"; then
    fail "$1" "$(printf 'unexpected output\n--- expected\n%s\n--- actual\n%s' "$2" "$(cat "$3")")"
  fi
}

# History lists the newest revision first; each must be strictly later than the next.
expect_increasing_instants() { # step, file with a history that has the expected text
  local -a keys=()
  local value seconds fraction later=
  while IFS= read -r value; do
    seconds=${value%Z}
    fraction=
    [[ "$seconds" != *.* ]] || fraction=${seconds#*.}
    seconds=${seconds%%.*}
    [[ ${#seconds} -eq 19 ]] || seconds="$seconds:00"
    fraction=${fraction}000000000
    keys+=("$seconds.${fraction:0:9}")
  done < <(grep -oE '"(revisionTimestamp|timestamp)":"[^"]*"' "$2" | cut -d'"' -f4)
  for value in "${keys[@]}"; do
    [[ -z "$later" || "$later" > "$value" ]] || fail "$1" "commit timestamps do not increase: $(cat "$2")"
    later=$value
  done
}

# --- Command-line tool ---------------------------------------------------------------------------

cli_step() { # step, expected stdout, arguments after the database location
  local step=$1 expected=$2 status=0
  shift 2
  timeout --kill-after=5 "$step_timeout" "${cli[@]}" -l "$database" "$@" \
    >"$work/stdout" 2>"$work/stderr" </dev/null || status=$?
  if [[ "$status" -ne 0 ]]; then
    [[ "$status" -ne 124 && "$status" -ne 137 ]] || fail "$step" "no result within $step_timeout seconds"
    fail "$step" "$(printf 'exit status %s\n--- stderr\n%s' "$status" "$(tail -n 40 "$work/stderr")")"
  fi
  expect "$step" "$expected" "$work/stdout"
  passed "$step"
}

cli_round_trip() { # the command that runs the tool
  local -a cli=("$@")
  local database="$work/cli/shop" nl=$'\n'
  local updated='[
  {
    "id": 3,
    "name": "monitor",
    "price": 199
  },
  {
    "id": 1,
    "name": "keyboard",
    "price": 49.9
  },
  {
    "id": 2,
    "name": "mouse",
    "price": 19.9
  }
]'
  rm -rf "$work/cli"
  mkdir -p "$work/cli"
  cli_step store '' create json -r products -d "$original"
  cli_step read "$original$nl" query -r products
  # shellcheck disable=SC2016 # $p and $$ are JSONiq
  cli_step query "{\"rest\":[{\"revisionNumber\":1,$instant,\"revision\":{\"name\":\"mouse\"}}]}$nl" \
    query -r products 'for $p in $$[] where $p.price lt 30 return $p.name'
  cli_step change "$updated$nl" update -r products "$monitor" -im as-first-child
  cli_step diff "{\"rest\":[$diff_at_front]}$nl" \
    query -r products "jn:diff('$database','products',1,2)"
  # shellcheck disable=SC2016 # $$ is JSONiq
  cli_step revert "{\"rest\":[3]}$nl" query -r products -rev 1 'sdb:commit($$, "undo")'
  # Every command is its own process, so these reads are reads after a restart.
  cli_step 'read the head after the revert' "$original$nl" query -r products
  cli_step 'read revision 1' "$original$nl" query -r products -rev 1
  cli_step 'read revision 2' "[$monitor,$keyboard,$mouse]$nl" query -r products -rev 2
  cli_step history "{\"history\":[{\"revision\":3,$instant,\"author\":\"admin\",\"commitMessage\":\"undo\"},{\"revision\":2,$instant,\"author\":\"admin\",\"commitMessage\":\"\"},{\"revision\":1,$instant,\"author\":\"admin\",\"commitMessage\":\"\"}]}$nl" \
    resource-history products
  expect_increasing_instants history "$work/stdout"
}

# --- REST server ---------------------------------------------------------------------------------

http_step() { # step, expected status, expected body, curl arguments
  local step=$1 want=$2 expected=$3 status
  shift 3
  : >"$work/body"
  status=$(curl --silent --show-error --max-time "$step_timeout" -o "$work/body" -w '%{http_code}' "$@" \
    2>"$work/curl.err") || fail "$step" "request failed: $(cat "$work/curl.err")"
  [[ "$status" == "$want" ]] || fail "$step" "expected status $want, got $status: $(cat "$work/body")"
  expect "$step" "$expected" "$work/body"
  passed "$step"
}

server_alive() {
  if [[ -n "$container" ]]; then
    [[ "$(docker inspect -f '{{.State.Running}}' "$container")" == true ]]
  else
    kill -0 "$server_pid" 2>/dev/null
  fi
}

await_start() {
  local deadline=$((SECONDS + step_timeout))
  until curl --silent --fail --max-time 5 -o /dev/null "$base/health" 2>/dev/null; do
    server_alive || { collect_log; fail start 'the server ended before it answered'; }
    ((SECONDS < deadline)) || { collect_log; fail start "no answer within $step_timeout seconds"; }
    sleep 0.2
  done
  http_step start 200 '{"status":"UP"}' "$base/health"
}

collect_log() {
  [[ -z "$container" ]] || docker logs --since "$started_at" "$container" >"$work/server.log" 2>&1 || true
}

start_server() {
  : >"$work/server.log"
  if [[ -n "$image" ]]; then
    started_at=$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)
    if [[ -z "$container" ]]; then
      container=$(docker create -e SIRIX_AUTH_MODE=none -p 127.0.0.1::9443 "$image") ||
        fail start 'the image cannot be run'
    fi
    docker start "$container" >/dev/null 2>"$work/server.log" || fail start 'the container does not start'
    # A container that ended has no port; await_start then reports the end and the log.
    base=http://$(docker port "$container" 9443/tcp 2>/dev/null | head -n 1) || base=http://127.0.0.1:9
  else
    "${server[@]}" >"$work/server.log" 2>&1 </dev/null &
    server_pid=$!
  fi
  await_start
}

stop_server() {
  local status=0 deadline=$((SECONDS + stop_timeout))
  if [[ -n "$container" ]]; then
    # Not `docker stop`: it would hide a server that has to be killed.
    docker kill --signal TERM "$container" >/dev/null
  else
    kill -TERM "$server_pid"
  fi
  while server_alive; do
    ((SECONDS < deadline)) || { collect_log; fail stop "still running $stop_timeout seconds after SIGTERM"; }
    sleep 0.1
  done
  if [[ -n "$container" ]]; then
    status=$(docker inspect -f '{{.State.ExitCode}}' "$container")
    collect_log
  else
    wait "$server_pid" || status=$?
    server_pid=
  fi
  [[ "$status" -eq 143 ]] || fail stop "expected exit status 143 after SIGTERM, got $status"
  grep -q "$graceful" "$work/server.log" || fail stop 'the server did not report a graceful shutdown'
  passed stop
}

read_revisions() {
  local resource=$base/shop/products
  http_step 'read the head after the revert' 200 "$original" "$resource"
  http_step 'read revision 1' 200 "$original" "$resource?revision=1"
  http_step 'read revision 2' 200 "[$keyboard,$mouse,$monitor]" "$resource?revision=2"
  http_step history 200 "{\"history\":[{\"revision\":3,$instant,\"author\":\"admin\",\"commitMessage\":\"undo\"},{\"revision\":2,$instant,\"author\":\"admin\",\"commitMessage\":\"\"},{\"revision\":1,$instant,\"author\":\"admin\",\"commitMessage\":\"\"}]}" \
    "$resource/history"
  expect_increasing_instants history "$work/body"
}

free_port() {
  local port
  for _ in $(seq 50); do
    port=$((20000 + RANDOM % 12000))
    # A refused connection means that nobody listens there.
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null || { echo "$port"; return; }
  done
  fail start 'no free port'
}

rest_round_trip() { # the command that runs the server; none for a container
  local -a server=("$@")
  local json='Content-Type: application/json' base='' started_at='' port
  local inserted='{"insert":{"nodeKey":10,"insertPositionNodeKey":6,"insertPosition":"asRightSibling","path":"/[2]","type":"jsonFragment"}}'
  if [[ -z "$image" ]]; then
    port=$(free_port)
    base=http://127.0.0.1:$port
    rm -rf "$work/rest"
    mkdir -p "$work/rest"
    printf '{"port":%s,"use.http":true,"auth.mode":"none"}' "$port" >"$work/rest/conf.json"
    server+=(-conf "$work/rest/conf.json")
  fi
  graceful='Graceful shutdown complete'
  start_server
  http_step store 201 "$original" -X PUT -H "$json" -d "$original" "$base/shop/products"
  # shellcheck disable=SC2016 # $p is JSONiq
  http_step query 200 "{\"rest\":[{\"revisionNumber\":1,$instant,\"revision\":{\"name\":\"mouse\"}}]}" \
    -H "$json" -d '{"query":"for $p in jn:doc('"'shop','products'"')[] where $p.price lt 30 return $p.name"}' "$base/"
  http_step change 200 '{"rest":[]}' -H "$json" \
    -d '{"query":"insert json {\"id\":3,\"name\":\"monitor\",\"price\":199} into jn:doc('"'shop','products'"')"}' "$base/"
  http_step diff 200 "{\"database\":\"shop\",\"resource\":\"products\",\"old-revision\":1,\"new-revision\":2,\"diffs\":[$inserted]}" \
    "$base/shop/products/diff?first-revision=1&second-revision=2"
  http_step revert 201 '{"revision":3,"previousHead":2}' -H "$json" \
    -d '{"targetRevision":1,"expectedHead":2,"message":"undo"}' "$base/shop/products/revert"
  read_revisions
  cp "$work/body" "$work/history-before"
  stop_server
  start_server
  read_revisions
  cmp -s "$work/history-before" "$work/body" || fail history 'the history changed over the restart'
  stop_server
}

# --- Artifacts -----------------------------------------------------------------------------------

# The flags the documentation tells a user of the jars to pass (docs/QUICKSTART.md).
jvm=(java -Xmx2g -XX:MaxDirectMemorySize=2g --enable-preview --enable-native-access=ALL-UNNAMED
  --add-modules=jdk.incubator.vector
  --add-exports=java.base/jdk.internal.ref=ALL-UNNAMED --add-exports=java.base/sun.nio.ch=ALL-UNNAMED
  --add-exports=jdk.unsupported/sun.misc=ALL-UNNAMED
  --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED)
image=

smoke_archive() {
  local root
  tar -xzf "$artifact" -C "$work" || fail unpack 'not a readable archive'
  root=$work/$(basename "$artifact" .tar.gz)
  if [[ -x "$root/sirix-cli" ]]; then
    cli_round_trip "$root/sirix-cli"
  elif [[ -x "$root/sirix-rest-api" ]]; then
    # user.home decides where the server keeps its data.
    rest_round_trip "$root/sirix-rest-api" "-Duser.home=$work/rest" io.sirix.rest.SirixVerticle
  else
    fail unpack "no executable sirix-cli or sirix-rest-api in $(basename "$root")/"
  fi
}

smoke_fat_jar() { # jar
  rest_round_trip "${jvm[@]}" "-Duser.home=$work/rest" -jar "$1"
}

smoke_image() {
  image=${artifact#image:}
  docker image inspect "$image" >/dev/null 2>&1 || docker pull --quiet "$image" >/dev/null ||
    fail start 'the image cannot be pulled'
  rest_round_trip
  docker rm "$container" >/dev/null
  container=
}

java_step() { # step, expected stdout, java arguments
  local step=$1 expected=$2 status=0
  shift 2
  timeout --kill-after=5 "$step_timeout" "${jvm[@]}" "$@" >"$work/stdout" 2>"$work/stderr" </dev/null || status=$?
  [[ "$status" -eq 0 ]] ||
    fail "$step" "$(printf 'exit status %s\n--- stderr\n%s' "$status" "$(tail -n 40 "$work/stderr")")"
  expect "$step" "$expected" "$work/stdout"
  passed "$step"
}

# shellcheck source=tests/release/smoke-jars.sh
source "$here/smoke-jars.sh"

case "$artifact" in
  image:?*) smoke_image ;;
  maven:?*) smoke_jars "${artifact#maven:}" ;;
  image: | maven:) usage ;;
  *)
    [[ -f "$artifact" ]] || { echo "No such artifact: $artifact" >&2; exit 2; }
    artifact=$(realpath "$artifact")
    subject=$(basename "$artifact")
    case "$artifact" in
      *.tar.gz) smoke_archive ;;
      *.jar) smoke_fat_jar "$artifact" ;;
      *) usage ;;
    esac
    ;;
esac
echo "PASS: $artifact"
