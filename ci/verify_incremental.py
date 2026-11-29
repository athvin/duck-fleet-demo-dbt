"""Exercise both dbt incremental strategies on the demo's event fact."""
import datetime as dt
import json
from pathlib import Path
import subprocess

MODEL = "model.duckfleet_demo.fact_events"
TARGET = Path("target/incremental")


def check_rows(env, expected):
    sql = f"""select case when count(*) = {expected} and min(event_id) = 0
        and max(event_id) = {expected - 1} then count(*)
        else error('fact_events row count or key bounds differ from {expected}') end as verified_rows
        from {{{{ ref('fact_events') }}}}"""
    subprocess.run(["dbt", "--profiles-dir", ".", "show", "--inline", sql,
                    "--target-path", str(TARGET / "show")], env=env, check=True)


def verify(token, env, api):
    def measure(invocation):
        now = dt.datetime.now(dt.timezone.utc)
        sql = """SELECT count(*) AS statements, count(bytes_read) AS read_samples,
            sum(bytes_read) AS bytes_read, count(bytes_written) AS write_samples,
            sum(bytes_written) AS bytes_written, sum(engine_elapsed_ms) AS engine_ms
            FROM duckfleet_system.query_history
            WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id = $3 AND model_id = $4"""
        bounds = [(now - dt.timedelta(hours=1)).isoformat(), (now + dt.timedelta(minutes=1)).isoformat(),
                  invocation, MODEL]
        rows = api(token, "/v1/system/query", {"sql": sql, "parameters": bounds})["rows"]
        assert len(rows) == 1 and int(rows[0][0]) > 0, (invocation, rows)
        keys = ["statements", "read_samples", "bytes_read", "write_samples", "bytes_written", "engine_ms"]
        writes = """SELECT statement_type, rows_inserted, rows_updated, rows_deleted
            FROM duckfleet_system.query_history
            WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id = $3 AND model_id = $4
                AND rows_inserted IS NOT NULL"""
        actions = api(token, "/v1/system/query", {"sql": writes, "parameters": bounds})["rows"]
        return {"invocation": invocation, **dict(zip(keys, rows[0])),
                "write_actions": [[kind, int(ins), int(upd), int(deleted)] for kind, ins, upd, deleted in actions]}

    def build(strategy, cutoff, full_refresh=False):
        args = ["dbt", "--profiles-dir", ".", "build", "--select", "fact_events",
                "--target-path", str(TARGET), "--threads", "1", "--vars",
                json.dumps({"event_cutoff": cutoff, "event_incremental_strategy": strategy})]
        if full_refresh:
            args.append("--full-refresh")
        subprocess.run(args, env=env, check=True)
        result = json.loads((TARGET / "run_results.json").read_text())
        nodes = {r["unique_id"]: r["status"] for r in result["results"]}
        assert nodes.get(MODEL) == "success" and any(
            node.startswith("test.duckfleet_demo.unique_fact_events_event_id.") and status == "pass"
            for node, status in nodes.items()), nodes
        check_rows(env, cutoff)
        return measure(result["metadata"]["invocation_id"])

    initial = json.loads(Path("target/run_results.json").read_text())["metadata"]["invocation_id"]
    check_rows(env, 1_000_000)
    report = {"initial_merge": measure(initial), "incremental_merge": build("merge", 1_010_000),
              "full_refresh_delete_insert": build("delete+insert", 1_000_000, full_refresh=True),
              "incremental_delete_insert": build("delete+insert", 1_010_000)}
    # Other writes in the invocation can build staging tables. Check the actions
    # on the incremental target separately from the staging CTAS.
    merge = [action[1:] for action in report["incremental_merge"]["write_actions"]]
    delete_insert = [action[1:] for action in report["incremental_delete_insert"]["write_actions"]]
    assert [10_000, 1_000, 0] in merge, merge
    assert [0, 0, 1_000] in delete_insert and [11_000, 0, 0] in delete_insert, delete_insert
    Path("target/verified-incremental.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)
