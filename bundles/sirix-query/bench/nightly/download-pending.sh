#!/usr/bin/env bash
# Download the artifacts of the latest completed runs of the nightly workflow on the default branch into
# DIR, one directory per run, for `nightly_publish.py gather-pending` (spec/CONV-conventions.md, CONV-304
# Window: the nights the reserved window deferred). A run whose artifact expired or that has none is
# skipped. A listing that fails is a warning, never an error: the night being recorded must not be lost
# for it, and the next run gathers again. Nothing here publishes anything.
#
#   download-pending.sh DIR [RUNS]     RUNS: how many of the latest completed runs, default 20
set -euo pipefail

dir="${1:?usage: download-pending.sh DIR [RUNS]}"
runs="${2:-20}"
repository="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
[[ "$runs" =~ ^[1-9][0-9]*$ ]] || { echo "download-pending.sh: RUNS must be a positive number, got '$runs'" >&2; exit 2; }
mkdir -p "$dir"

if ! ids="$(gh run list --repo "$repository" --workflow nightly-bench.yml --branch main --status completed \
    --limit "$runs" --json databaseId,event \
    --jq '.[] | select(.event == "schedule" or .event == "workflow_dispatch") | .databaseId')"; then
  echo "::warning title=Deferred nights not gathered::the runs of nightly-bench.yml could not be listed; a later run gathers them"
  exit 0
fi

count=0
while read -r id; do
  [[ "$id" =~ ^[0-9]+$ ]] || continue
  if gh run download "$id" --repo "$repository" --pattern 'nightly-*' --dir "$dir/$id" >/dev/null 2>&1; then
    count=$((count + 1))
  else
    echo "run $id: no artifact to merge (expired or none)"
  fi
done <<< "$ids"
echo "downloaded the artifacts of $count of the latest completed nightly runs into $dir"
