# shellcheck shell=bash
# The jars of a release, resolved the way a user's build resolves them. Sourced by smoke.sh, which
# defines the helpers and variables used here (work, here, jvm, fail, passed, java_step, ...).
# shellcheck disable=SC2154,SC2034

# Every module the release publishes; release_build_contract.py compares this list with the build.
published_modules=(sirix-core sirix-query sirix-kotlin-api sirix-kotlin-cli sirix-rest-api sirix-mcp
  sirix-example sirix-benchmarks)

resolve_jars() { # version
  local status=0
  # One resolution per module: what one module brings along must not hide what another forgets.
  "$here/../../gradlew" -p "$here/consumer" --no-daemon --quiet -Dorg.gradle.jvmargs=-Xmx1g \
    --project-cache-dir "$work/gradle" "-PsmokeVersion=$1" "-PsmokeOutput=$work/jars" \
    "-PsmokeModules=$(IFS=,; echo "${published_modules[*]}")" writeClasspaths >"$work/resolve.log" 2>&1 || status=$?
  [[ "$status" -eq 0 ]] || fail resolve "$(tail -n 40 "$work/resolve.log")"
  passed resolve
}

classpath_of() { cat "$work/jars/$1.classpath"; }

compile_program() { # module whose class path it needs, program
  mkdir -p "$work/programs"
  javac -proc:none -d "$work/programs" -cp "$(classpath_of "$1")" "$here/consumer/$2.java" >"$work/javac.log" 2>&1 ||
    fail "compile $2" "$(cat "$work/javac.log")"
}

embedded_round_trip() { # module, program, expected output, arguments
  local module=$1 program=$2 expected=$3
  shift 3
  subject="$artifact $module"
  rm -rf "$work/embedded"
  mkdir -p "$work/embedded"
  compile_program "$module" "$program"
  java_step 'embedded round trip' "$expected" \
    -cp "$work/programs:$(classpath_of "$module")" "$program" "$work/embedded/shop" "$@"
}

core_output="store: revision 1
query: mouse
change: revision 2
diff: $diff_at_front
revert: revision 3
reopen: 1 $original
reopen: 2 [$monitor,$keyboard,$mouse]
reopen: 3 $original
"
empty= # keeps the trailing blanks below visible
query_output="store: ${empty}
query: {\"rest\":[{\"revisionNumber\":1,$instant,\"revision\":{\"name\":\"mouse\"}}]}
change: ${empty}
diff: {\"rest\":[$diff_at_front]}
revert: {\"rest\":[3]}
reopen: {\"rest\":[{\"revisionNumber\":1,$instant,\"revision\":$original}]}
reopen: {\"rest\":[{\"revisionNumber\":2,$instant,\"revision\":[$monitor,$keyboard,$mouse]}]}
reopen: {\"rest\":[{\"revisionNumber\":3,$instant,\"revision\":$original}]}
"

# --- MCP server ----------------------------------------------------------------------------------

mcp_request() { # step, method, parameters; leaves the response line in $work/response
  local step=$1 line
  mcp_id=$((mcp_id + 1))
  printf '{"jsonrpc":"2.0","id":%s,"method":"%s","params":%s}\n' "$mcp_id" "$2" "$3" >&"${mcp[1]}" ||
    fail "$step" 'the server closed its input'
  while IFS= read -r -t "$step_timeout" line <&"${mcp[0]}"; do
    # Notifications may come between a request and its response.
    [[ "$line" == *"\"id\":$mcp_id"[,"}"]* ]] || continue
    printf '%s' "$line" >"$work/response"
    return
  done
  fail "$step" "no response within $step_timeout seconds"
}

mcp_step() { # step, expected text of the result, tool, arguments
  mcp_request "$1" tools/call "{\"name\":\"$3\",\"arguments\":$4}"
  python3 -I "$here/mcp_text.py" <"$work/response" >"$work/stdout" 2>"$work/stderr" ||
    fail "$1" "$(cat "$work/stderr")"
  expect "$1" "$2" "$work/stdout"
  passed "$1"
}

mcp_start() {
  coproc mcp { exec "${jvm[@]}" -cp "$(classpath_of sirix-mcp)" io.sirix.mcp.SirixMcpServer \
    --database-path "$work/mcp" --read-write 2>"$work/server.log"; }
  # shellcheck disable=SC2154 # set by coproc
  server_pid=$mcp_PID
  mcp_id=0
  mcp_request start initialize \
    '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"smoke","version":"1"}}'
  grep -q '"serverInfo":{"name":"sirixdb-mcp"' "$work/response" || fail start "$(cat "$work/response")"
  printf '{"jsonrpc":"2.0","method":"notifications/initialized"}\n' >&"${mcp[1]}"
  passed start
}

mcp_items() { # JSON text of the one item, further members of the result
  local text=${1//\"/\\\"}
  printf '{"items":["<database-content>\\n%s\\n</database-content>"],%s"truncated":false}' "$text" "${2:-}"
}

mcp_round_trip() {
  local where='"database":"shop","resource":"products"' mcp_id=0
  # Node 9 is the price of the mouse.
  local changed='{"update":{"nodeKey":9,"path":"/[1]/price","type":"number","value":24.9}}'
  subject="$artifact sirix-mcp"
  graceful='Shutting down SirixDB MCP server'
  rm -rf "$work/mcp"
  mkdir -p "$work/mcp"
  mcp_start
  mcp_step store '{"database":"shop","resource":"products","revision":1}' sirix_create_resource \
    "{$where,\"data\":\"${original//\"/\\\"}\"}"
  # shellcheck disable=SC2016 # $p and $$ are JSONiq
  mcp_step query "$(mcp_items '"mouse"')" sirix_query \
    "{$where"',"query":"for $p in $$[] where $p.price lt 30 return $p.name"}'
  mcp_step change 'Update completed (revision 2)' sirix_update "{$where,\"nodeKey\":9,\"value\":\"24.9\"}"
  mcp_step diff "<database-content>
{$where,\"old-revision\":1,\"new-revision\":2,\"diffs\":[$changed],\"truncated\":false}
</database-content>" sirix_diff "{$where,\"from_revision\":1,\"to_revision\":2}"
  mcp_step revert '{"message":"Reverted to revision 1","previousHead":2,"revision":3,"targetRevision":1}' \
    sirix_revert "{$where,\"revision\":1,\"expected_head\":2,\"message\":\"undo\"}"
  mcp_read_revisions
  cp "$work/stdout" "$work/history-before"
  stop_server
  mcp_start
  mcp_read_revisions
  cmp -s "$work/history-before" "$work/stdout" || fail history 'the history changed over the restart'
  stop_server
}

mcp_read_revisions() {
  # shellcheck disable=SC2016 # $$ is JSONiq
  local document='"query":"$$"'
  mcp_step 'read the head after the revert' "$(mcp_items "$original")" sirix_query "{$where,$document}"
  mcp_step 'read revision 1' "$(mcp_items "$original" '"revision":1,')" sirix_query "{$where,\"revision\":1,$document}"
  mcp_step 'read revision 2' "$(mcp_items "[$keyboard,${mouse/19.9/24.9}]" '"revision":2,')" \
    sirix_query "{$where,\"revision\":2,$document}"
  mcp_step history '[{"message":"undo","revision":3,"timestamp":"<instant>","user":"admin"},{"revision":2,"timestamp":"<instant>","user":"admin"},{"revision":1,"timestamp":"<instant>","user":"admin"}]' \
    sirix_history "{$where}"
  expect_increasing_instants history "$work/stdout"
}

# --- All jars ------------------------------------------------------------------------------------

smoke_jars() { # version
  local module
  # Up to 1.0.0-beta7 two of the jars carry a logback.xml; without this logback reports the
  # duplicate on stdout.
  jvm+=(-Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener)
  resolve_jars "$1"
  compile_program sirix-core LinkCheck
  for module in "${published_modules[@]}"; do
    subject="$artifact $module"
    java_step 'load every class' $'every class loads\n' \
      -cp "$work/programs:$(classpath_of "$module")" LinkCheck "$(cat "$work/jars/$module.jar.path")"
  done
  embedded_round_trip sirix-core CoreSmoke "$core_output"
  embedded_round_trip sirix-kotlin-api CoreSmoke "$core_output" io.sirix.axis.CoroutineDescendantAxis
  embedded_round_trip sirix-query QuerySmoke "$query_output"
  subject="$artifact sirix-kotlin-cli"
  cli_round_trip "${jvm[@]}" -cp "$(classpath_of sirix-kotlin-cli)" io.sirix.cli.MainKt
  subject="$artifact sirix-rest-api"
  rest_round_trip "${jvm[@]}" "-Duser.home=$work/rest" -cp "$(classpath_of sirix-rest-api)" \
    io.vertx.launcher.application.VertxApplication io.sirix.rest.SirixVerticle
  subject="$artifact sirix-rest-api:fat"
  smoke_fat_jar "$(cat "$work/jars/fat.jar.path")"
  mcp_round_trip
}
