#!/usr/bin/env bash
set -euo pipefail

: "${DUCKFLEET_TOKEN:?set the named analyst token}" "${DUCKFLEET_URL:?set the gateway URL}"
: "${DUCKFLEET_SCHEMA:?set a fresh fan-out schema}"

DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING=1 ./fanout
python3 ci/fanout_timing.py
summary=$(mktemp target/.fanout-summary.XXXXXXXX)
trap 'rm -f "$summary"' EXIT
python3 ci/fanout_timing_report.py target > "$summary"
mv "$summary" target/verified-fanout-summary.json
jq -e 'all(.nodes[]; .missing == [])' target/verified-fanout-summary.json >/dev/null ||
  { echo 'Missing client timing observations. See missing in each model summary.' >&2; exit 1; }
