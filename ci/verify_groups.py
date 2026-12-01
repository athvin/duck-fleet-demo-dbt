"""Compare two independent and two grouped generic tests against the built demo."""
import copy
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

import yaml

from verify_demo import analyst, api


def utc():
    return dt.datetime.now(dt.timezone.utc)


def instant(value):
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def compare(token, project, config, grouped):
    shape = {"cpu": 2, "memory": "1Gi", "disk": "2Gi"}
    settings = copy.deepcopy(config)
    settings.setdefault("vars", {}).setdefault("duckfleet_compute_groups", {})["customer_checks"] = shape
    platform = settings["data_tests"]["duckfleet_demo"]["+meta"]["platform"]
    platform.update({"group": "customer_checks"} if grouped else shape)
    (project / "dbt_project.yml").write_text(yaml.safe_dump(settings, sort_keys=False))
    started = utc()
    begin = time.monotonic()
    subprocess.run(
        ["dbt", "--profiles-dir", ".", "test", "--threads", "2", "--select",
         "not_null_stg_customers_customer_id", "unique_stg_customers_customer_id"],
        cwd=project, env={**os.environ, "DUCKFLEET_TOKEN": token}, check=True,
    )
    wall = time.monotonic() - begin
    exited = utc()
    result = json.loads((project / "target/run_results.json").read_text())
    invocation = result["metadata"]["invocation_id"]
    nodes = {r["unique_id"] for r in result["results"]}
    assert len(nodes) == 2 and all(r["status"] == "pass" for r in result["results"])
    statements = api(token, "/v1/queries?limit=200&invocation_id=" + invocation)["queries"]
    members = [r for r in statements if r["model_id"] in nodes]
    sessions = {r["session_id"] for r in members}
    pods = {r["worker_id"] for r in members}
    assert len(sessions) == 2 and {r["model_id"] for r in members} == nodes
    assert all(r["selected_mode"] == "isolated" and r["tags"]["team"] == "demo" for r in members)
    assert len(pods) == (1 if grouped else 2)

    def query(sql):
        bounds = [(started - dt.timedelta(minutes=1)).isoformat(timespec="microseconds"),
                  (utc() + dt.timedelta(minutes=1)).isoformat(timespec="microseconds"), invocation]
        return api(token, "/v1/system/query", {"sql": sql, "parameters": bounds})["rows"]

    deadline = time.monotonic() + 120
    while True:
        allocations = query("""SELECT pod_name, group_name, group_members, started_at, ready_at, ended_at, state, failure_kind
            FROM duckfleet_system.compute_history
            WHERE requested_at >= $1 AND requested_at < $2 AND invocation_id = $3""")
        usage = query("""SELECT worker_id, quantity, amount_micro_usd FROM duckfleet_system.usage
            WHERE observed_at >= $1 AND observed_at < $2 AND invocation_id = $3
            AND meter_name = 'isolated_reserved'""")
        history = [r for r in allocations if r[3] is not None]
        unstarted = [r for r in allocations if r[3] is None]
        if (pods == {r[0] for r in history} == {r[0] for r in usage}
                and all(r[5] for r in history)
                and all(r[4] is None and r[5] and r[6] == "failed" and r[7] for r in unstarted)):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"unsettled compute history or usage for {invocation}: {allocations}, {usage}")
        time.sleep(1)
    assert len(history) == len(usage) == len(pods)
    charges = {r[0]: int(r[1]) for r in usage}
    for pod, group, recorded_members, start, ready, ended, state, failure in history:
        assert start and ready and ended and state == "terminated" and failure is None
        assert abs((instant(ended) - instant(start)).total_seconds() * 1000 - charges[pod]) <= 1000
        if grouped:
            assert group == "customer_checks"
            assert {member["model_id"] for member in json.loads(recorded_members)} == nodes
            assert (instant(ended) - exited).total_seconds() < 30, "normal exit waited for idle expiry"
    return {"invocation": invocation, "wall_seconds": wall, "caller_exited": exited.isoformat(),
            "physical_history": history, "unstarted_attempts": unstarted, "reserved_usage": usage,
            "statements": [{key: row[key] for key in ("model_id", "session_id", "worker_id")} for row in members]}


def main():
    with tempfile.TemporaryDirectory() as directory, analyst() as token:
        project = Path(directory)
        for name in ["models", "snapshots", "macros", "seeds", "dbt_packages", "profiles.yml", "packages.yml", "package-lock.yml"]:
            src = Path(name)
            if src.is_dir():
                shutil.copytree(src, project / name)
            else:
                shutil.copy(src, project / name)
        config = yaml.safe_load(Path("dbt_project.yml").read_text())
        results = {mode: compare(token, project, config, mode == "grouped") for mode in ("ungrouped", "grouped")}
    Path("target/verified-groups.json").write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps(results), flush=True)


if __name__ == "__main__":
    main()
