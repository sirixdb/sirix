#!/usr/bin/env bash
# Collects the profile of a release binary (spec: OPS-103). The workload is described in
# docs/NATIVE_IMAGE.md, "Release binaries"; keep the two in step.
#
#   train-profile.sh EXECUTABLE OUTPUT_DIR
#
# EXECUTABLE is sirix-cli or sirix-rest-api, built with -Ppgo-instrument. Prints the value for
# -Ppgo: the profiles written to OUTPUT_DIR, separated by commas. Any failing step fails the run.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=tests/release/free-port.sh
source "$here/free-port.sh"

[[ $# -eq 2 ]] || { echo 'Usage: train-profile.sh EXECUTABLE OUTPUT_DIR' >&2; exit 2; }
[[ -x "$1" ]] || { echo "Not executable: $1" >&2; exit 2; }
executable=$(realpath "$1")
mkdir -p "$2"
output=$(cd "$2" && pwd)
[[ -z "$(find "$output" -name '*.iprof' -print -quit)" ]] || {
  echo "$output holds profiles already; a release collects its own" >&2
  exit 2
}
records=${TRAIN_RECORDS:-20000}
rounds=${TRAIN_ROUNDS:-20}
[[ "$records" =~ ^[1-9][0-9]*$ && "$rounds" =~ ^[1-9][0-9]*$ ]] || {
  echo 'TRAIN_RECORDS and TRAIN_ROUNDS must be positive' >&2
  exit 2
}

work=$(mktemp -d)
server=
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "$server" ]]; then
    kill -KILL "$server" 2>/dev/null || true
    wait "$server" 2>/dev/null || true
  fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT

die() {
  echo "Training failed: $1" >&2
  exit 1
}

# Products with a skewed category, a nested object, an array and optional members: the shapes the
# shredder, the path summary and the predicates tell apart. The same input on every run.
generate_json() {
  awk -v records="$records" 'BEGIN {
    split("keyboard mouse monitor cable stand lamp", names, " ")
    split("office office office home home outlet", categories, " ")
    printf "["
    for (i = 1; i <= records; i++) {
      kind = (i * 7919) % 6 + 1
      printf "%s{\"id\":%d,\"name\":\"%s-%d\",\"category\":\"%s\",\"price\":%d.%02d,\"stock\":{\"count\":%d,\"open\":%s},\"tags\":[\"t%d\",\"t%d\"]", \
        (i > 1 ? "," : ""), i, names[kind], i, categories[kind], (i * 31) % 500, (i * 17) % 100, \
        (i * 13) % 200, (i % 3 ? "true" : "false"), i % 11, i % 23
      if (i % 5 == 0) printf ",\"note\":\"limited \\u00e9dition %d\"", i
      printf "}"
    }
    printf "]"
  }'
}

generate_xml() {
  awk -v records="$((records / 10 + 1))" 'BEGIN {
    printf "<products>"
    for (i = 1; i <= records; i++)
      printf "<product id=\"%d\"><name>item-%d</name><price>%d</price></product>", i, i, (i * 31) % 500
    printf "</products>"
  }'
}

added='{"id":0,"name":"added","category":"office","price":1.5,"stock":{"count":1,"open":true},"tags":[]}'
# Filter, projection, aggregates, grouping, ordering, nested access and a full scan. DOC is the
# document: the context item of the command-line tool, or jn:doc(...) on the server.
# shellcheck disable=SC2016 # JSONiq variables
queries=(
  'for $p in DOC[] where $p.price lt 20 return $p.name'
  'for $p in DOC[] where $p.category eq "home" and $p.stock.count gt 150 return {"id":$p.id,"tags":$p.tags}'
  'count(for $p in DOC[] where $p.stock.open return $p)'
  'sum(for $p in DOC[] return $p.price)'
  'for $p in DOC[] let $c := $p.category group by $c return {"category":$c,"count":count($p)}'
  'for $p in DOC[] where $p.id le 200 order by $p.price descending return $p.id'
  'for $p in DOC[] where $p.tags[0] eq "t3" return $p.note'
)

train_cli() {
  local database=$work/shop xml=$work/shop-xml run=0 query
  cli() { # arguments after the database location
    local location=$1
    shift
    run=$((run + 1))
    timeout 300 "$executable" "-XX:ProfilesDumpFile=$output/cli-$run.iprof" -l "$location" "$@" \
      >"$work/out" 2>"$work/err" </dev/null || die "$* ended with $?: $(tail -n 20 "$work/err")"
  }
  cli "$database" create json -r products -df "$work/products.json"
  for query in "${queries[@]}"; do
    # shellcheck disable=SC2016 # $$ is JSONiq
    cli "$database" query -r products "${query/DOC/'$$'}"
  done
  cli "$database" query -r products
  cli "$database" update -r products "$added" -im as-first-child
  cli "$database" query -r products "jn:diff('$database','products',1,2)"
  # shellcheck disable=SC2016 # $$ is JSONiq
  cli "$database" query -r products -rev 1 'sdb:commit($$, "training")'
  cli "$database" query -r products -rev 2 -pp
  cli "$database" resource-history products
  cli "$xml" create xml -r products -df "$work/products.xml"
  # shellcheck disable=SC2016 # $$ and $p are JSONiq
  cli "$xml" query -r products 'for $p in $$/product where $p/price < 20 return $p/name'
  cli "$xml" query -r products
}

request() { # curl arguments
  curl --silent --show-error --fail --max-time 300 -o "$work/out" "$@" 2>"$work/err" ||
    die "request ${*: -1}: $(cat "$work/err")"
}

train_rest() {
  local json='Content-Type: application/json' base port deadline status=0 round query
  port=$(free_port) || die 'no free port'
  base=http://127.0.0.1:$port
  printf '{"port":%s,"use.http":true,"auth.mode":"none"}' "$port" >"$work/conf.json"
  "$executable" "-XX:ProfilesDumpFile=$output/rest.iprof" "-Duser.home=$work" io.sirix.rest.SirixVerticle \
    -conf "$work/conf.json" >"$work/server.log" 2>&1 </dev/null &
  server=$!
  deadline=$((SECONDS + 60))
  until curl --silent --fail -o /dev/null "$base/health"; do
    kill -0 "$server" 2>/dev/null || die "the server ended: $(tail -n 20 "$work/server.log")"
    ((SECONDS < deadline)) || die 'the server does not answer'
    sleep 0.2
  done
  request -X PUT -H "$json" -T "$work/products.json" "$base/shop/products"
  request -X PUT -H 'Content-Type: application/xml' -T "$work/products.xml" "$base/shop-xml/products"
  for ((round = 1; round <= rounds; round++)); do
    for query in "${queries[@]}"; do
      query=${query/DOC/"jn:doc('shop','products')"}
      request -H "$json" -d "{\"query\":\"${query//\"/\\\"}\"}" "$base/"
    done
    request -H "$json" -d "{\"query\":\"insert json ${added//\"/\\\"} into jn:doc('shop','products')\"}" "$base/"
    request "$base/shop/products/diff?first-revision=$round&second-revision=$((round + 1))"
    request "$base/shop/products?revision=$round&maxLevel=3"
    request "$base/shop/products/history"
    request "$base/shop-xml/products"
  done
  request -H "$json" -d '{"targetRevision":1,"message":"training"}' "$base/shop/products/revert"
  request "$base/shop/products"
  kill -TERM "$server"
  wait "$server" || status=$?
  server=
  [[ "$status" -eq 143 ]] || die "the server ended with status $status: $(tail -n 20 "$work/server.log")"
}

generate_json >"$work/products.json"
generate_xml >"$work/products.xml"
case "$(basename "$executable")" in
  sirix-cli) train_cli ;;
  sirix-rest-api) train_rest ;;
  *) die "no workload for $(basename "$executable")" ;;
esac

mapfile -t profiles < <(find "$output" -name '*.iprof' -size +0 | sort -V)
[[ ${#profiles[@]} -gt 0 ]] || die "$executable wrote no profile; was it built with -Ppgo-instrument?"
(IFS=,; echo "${profiles[*]}")
