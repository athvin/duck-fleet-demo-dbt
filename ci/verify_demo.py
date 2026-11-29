"""Build on a disposable gateway with the documented analyst policy."""
from collections import Counter
from contextlib import contextmanager
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import urllib.parse
import urllib.request
import uuid

import verify_contract
import verify_unit_tests
import verify_incremental


def api(token, path, body=None, method=None):
    request = urllib.request.Request(
        os.environ["DUCKFLEET_URL"] + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)


def history(token, invocation, **extra_filters):
    filters = {"invocation_id": invocation, "limit": 100, **extra_filters}
    rows = []
    while True:
        page = api(token, "/v1/queries?" + urllib.parse.urlencode(filters))
        rows.extend(page["queries"])
        if not page.get("next_before"):
            break
        filters["before"] = page["next_before"]
    return rows


def verify(token, started, env):
    results = json.loads(Path("target/run_results.json").read_text())
    manifest = json.loads(Path("target/manifest.json").read_text())
    invocation = results["metadata"]["invocation_id"]
    ids = {node["unique_id"] for node in results["results"]}
    assert ids and all(node["status"] in {"success", "pass"} for node in results["results"])
    marts = {node for node in ids if node.startswith("model.")
             and "marts" in Path(manifest["nodes"][node]["original_file_path"]).parts}
    units = {node for node in ids if node.startswith("unit_test.")}
    assert {node.rsplit(".", 1)[-1] for node in units} == {
        "customer_ltv_joins_customers_and_aggregates_orders", "daily_revenue_groups_by_day_and_channel"}
    assert marts
    rows = history(token, invocation)
    table_models = {node for node in ids if node.startswith("model.")
                    and manifest["nodes"][node]["config"]["materialized"] == "table"
                    and not (manifest["nodes"][node]["config"].get("contract") or {}).get("enforced")}
    builds = history(token, invocation, statement_type="create_table_as", hide_housekeeping="true")
    table_builds = Counter(row["model_id"] for row in builds if row["model_id"] in table_models)
    assert table_models and table_builds == {node: 1 for node in table_models}, (table_models, table_builds)
    assert all(row["statement_type"] == "create_table_as" and row["is_housekeeping"] is False for row in builds)
    # dbt creates a constrained table and then loads it with an INSERT.
    serving_types = {row["statement_type"] for row in rows if row["model_id"] == "model.duckfleet_demo.top_customers"}
    assert {"other_ddl", "insert"} <= serving_types, serving_types
    expected_inserts = {"model.duckfleet_demo.raw_events": 30_000_000,
                        "model.duckfleet_demo.customer_ltv": 200,
                        "model.duckfleet_demo.daily_revenue": 1_320}
    inserted = {}
    for row in builds:
        node = row["model_id"]
        if node in expected_inserts:
            detail = api(token, "/v1/queries/" + row["query_id"])
            assert (detail["result_rows"], detail["rows_inserted"], detail["rows_updated"], detail["rows_deleted"]) == (
                1, expected_inserts[node], 0, 0), (node, detail["result_rows"], detail["rows_inserted"])
            inserted[node] = row["rows_inserted"]
    assert inserted == expected_inserts, inserted
    assert ids <= {row["model_id"] for row in rows}
    assert all(row.get("tags", {}).get("team") == "demo" for row in rows)
    assert all(row["tags"].get("tier") == "transform" for row in rows if row["model_id"] in marts)

    heavy = {"raw_revenue_reconciles", "raw_event_ids_are_unique"}
    test_ids = {node for node in ids if node.startswith("test.")}
    heavy_ids = {node for node in test_ids if manifest["nodes"][node]["name"] in heavy}
    assert len(heavy_ids) == len(heavy)
    test_pods = {node: set() for node in heavy_ids}
    for row in rows:
        node = row["model_id"]
        if node in heavy_ids:
            assert row["selected_mode"] == "isolated"
            assert (row["selected_cpu"], row["selected_memory_bytes"], row["selected_disk_bytes"]) == (2, 4 << 30, 2 << 30)
            test_pods[node].add(row["worker_id"])
        elif node in test_ids or node in units:
            assert row["selected_mode"] == "persistent", node
    assert all(len(pods) == 1 for pods in test_pods.values())
    assert len(set.union(*test_pods.values())) == len(heavy_ids)

    bounds = [
        (started - dt.timedelta(minutes=1)).isoformat(timespec="microseconds"),
        (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1)).isoformat(timespec="microseconds"),
        invocation,
    ]
    query = """SELECT tags ->> 'team' AS team, SUM(engine_elapsed_ms) AS engine_ms
        FROM duckfleet_system.query_history
        WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id = $3
        GROUP BY tags ->> 'team' ORDER BY engine_ms DESC"""
    totals = api(token, "/v1/system/query", {"sql": query, "parameters": bounds})["rows"]
    assert len(totals) == 1 and totals[0][0] == "demo" and int(totals[0][1]) > 0, totals
    unit_report = verify_unit_tests.verify(env, units)
    report = {"unit_tests": unit_report, "invocation": invocation, "dbt_nodes": len(ids), "statements": len(rows),
              "mart_nodes": sorted(marts), "isolated_tests": sorted(heavy_ids), "engine_ms_by_team": totals,
              "create_table_as_by_table_model": dict(table_builds), "rows_inserted_by_table_model": inserted}
    Path("target/verified-history.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)


@contextmanager
def analyst():
    admin = os.environ.pop("DUCKFLEET_TOKEN")
    principal = "demo-ci-" + uuid.uuid4().hex[:12]
    credential = api(admin, "/v1/credentials", {"principal": principal, "expires_seconds": 3600})
    try:
        api(admin, "/v1/principals/" + principal + "/policy", json.loads(Path("policy.json").read_text()), "PUT")
        yield credential["token"]
    finally:
        api(admin, "/v1/credentials/" + credential["credential_id"], method="DELETE")


def main():
    with analyst() as token:
        env = {**os.environ, "DUCKFLEET_TOKEN": token}
        started = dt.datetime.now(dt.timezone.utc)
        subprocess.run(["dbt", "--profiles-dir", ".", "deps"], env=env, check=True)
        # The hosted control plane shares the runner with the demo. Keep the
        # 30M-row input and 8Gi envelope, with two CPUs available per mart.
        subprocess.run(["dbt", "--profiles-dir", ".", "build", "--threads", "1",
                        "--vars", '{"raw_events_cpu": 2}'], env=env, check=True)
        verify(token, started, env)
        verify_contract.verify(env)
        verify_incremental.verify(token, env, api)


if __name__ == "__main__":
    main()
