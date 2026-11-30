"""Run sixteen independent 3-CPU models and verify results and physical teardown."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from gateway import check_pods, history
from placement_report import report, show


def main():
    if len(sys.argv) != 1:
        sys.exit("usage: ./fanout")
    names = [f"fan_{i:02d}" for i in range(1, 17)]
    ids = {"model.duckfleet_demo." + name for name in names}
    token = os.environ["DUCKFLEET_TOKEN"]
    dbt = ["dbt", "--profiles-dir", "."]
    variables = '{"enable_fanout": true}'
    started = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=1)
    subprocess.run([*dbt, "deps"], check=True)
    begin = time.monotonic()
    command = [*dbt, "run", "--select", "+tag:fanout", "--threads", "16", "--vars", variables]
    if os.environ.get("DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING") == "1":
        command.extend(["--otel-file-name", "fanout-timing.jsonl", "--show", "taskdispatch"])
    subprocess.run(command, check=True)
    elapsed = round(time.monotonic() - begin, 2)
    artifact = json.loads(Path("target/run_results.json").read_text())
    invocation = artifact["metadata"]["invocation_id"]
    successful = {r["unique_id"] for r in artifact["results"] if r["status"] == "success"}
    if successful != ids | {"model.duckfleet_demo.raw_events"}:
        raise ValueError(f"unexpected fan-out results: {sorted(successful)}")
    actual = " union all ".join("select * from {{ ref('" + name + "') }}" for name in names)
    sql = ("with actual as (" + actual + """), expected as (
        select channel, count(*) as orders, sum(amount) as revenue, event_id%16+1 as shard
        from {{ ref('raw_events') }} group by all), diff as (
        (select * from actual except all select * from expected) union all
        (select * from expected except all select * from actual)) select count(*) as differences from diff""")
    output = subprocess.run([*dbt, "show", "--inline", sql, "--output", "json", "--vars", variables,
                             "--target-path", "target/fanout-check"], check=True, capture_output=True, text=True)
    checked = [json.loads(line) for line in output.stdout.splitlines() if line.startswith("[{")]
    if len(checked) != 1 or int(checked[0][0]["differences"]) != 0:
        raise ValueError(f"fan-out aggregates differ from the raw data: {checked}")
    statements = history(token, invocation)
    fan_pods = {row["worker_id"] for row in statements if row.get("model_id") in ids}
    if len(fan_pods) != 16:
        raise ValueError(f"expected 16 distinct shard pods, observed {len(fan_pods)}")
    all_pods = {r["worker_id"] for r in statements if r.get("selected_mode") == "isolated"}
    errors = []
    check_pods(token, started, {"fanout": {"invocation": invocation, "pods": sorted(all_pods)}}, errors)
    measured = report(started, dt.datetime.now(dt.timezone.utc), invocation, artifact)
    shards = [r for r in measured["rows"] if r["model_id"] in ids]
    if len(shards) != 16:
        errors.append(f"expected 16 shard executions, observed {len(shards)}")
    for row in shards:
        shape = [row.get(k) for k in ("selected_cpu", "selected_memory_bytes", "selected_disk_bytes")]
        if row.get("selected_mode") != "isolated" or list(map(str, shape)) != ["3", str(4<<30), str(2<<30)]:
            errors.append(f"{row['model_id']} had unexpected placement {shape}")
        if row.get("session_pod_ready_wait_ms") is None:
            errors.append(f"{row['model_id']} has no observed provisioning wait")
    show(measured)
    evidence = {"invocation": invocation, "wall_seconds": elapsed, "source_differences": 0,
                "shards": shards, "physical_pods": sorted(all_pods), "differences": errors}
    Path("target/verified-fanout.json").write_text(json.dumps(evidence, indent=2) + "\n")
    if errors:
        raise ValueError("\n".join(errors))
    print(f"Verified 16 shards in {elapsed}s. All invocation pods have terminated.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.exit(f"fanout: {error}")
