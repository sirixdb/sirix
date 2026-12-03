#!/usr/bin/env bash
# Consumes the C caller's stdout and GraalVM's teardown diagnostics (SMOKE.md).
set -euo pipefail
profile=${1:?Missing profile}
status=${2:?Missing exit status}
run=${3:?Missing evidence directory}
if [[ "$status" != 137 && "$status" != 134 ]] || ! grep -qx 'core_answer=42' "$run/stdout.log" ||
    ! grep -qx 'teardown_begin' "$run/stdout.log" ||
    ! grep -qx 'Teardown is taking too long' "$run/stderr.log" ||
    ! grep -q '^  0x[[:xdigit:]]* STATUS_.*"sirix-snapshot-append-' "$run/stderr.log"; then
  echo "Missing shutdown hook did not reproduce snapshot-worker teardown failure: $run (status=$status)" >&2
  exit 1
fi
if [[ "$profile" == query ]] && ! grep -qx 'query_answer=42' "$run/stdout.log"; then
  echo 'Query failed before the teardown mutation' >&2; exit 1
fi
echo 'KILLED: omitted snapshot shutdown hook (native teardown failure and laggard record)'
