#!/usr/bin/env bash
set -euo pipefail

dest=${1:?pass a directory for the verified dbt binary}
mkdir -p "$dest" target
gh api repos/athvin/dbt/actions/runs/46441764576 |
  jq -e 'select(.head_repository.full_name=="athvin/dbt" and .head_sha=="adb72b8b747102bb2fa344cd9a60f7300849c234" and
    .path==".github/workflows/duckfleet-release.yml" and .event=="workflow_dispatch" and .conclusion=="success") |
    {head_sha,html_url,path,event}' > target/verified-fanout-client.json
gh api repos/athvin/dbt/actions/artifacts/15390908491/zip > "$dest/build.zip"
(
  cd "$dest"
  echo '3c4e551bb6cd0bf4cfb0f69456aaa87f51dc0f575f6ebcefc214251b11c8993a  build.zip' | sha256sum --check
  unzip -q build.zip
  sha256sum --check dbt-linux-x86_64.tar.gz.sha256
  tar -xzf dbt-linux-x86_64.tar.gz dbt
)
