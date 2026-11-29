"""Build on a disposable gateway with the documented analyst policy."""
from contextlib import contextmanager
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import urllib.parse
import urllib.request
import uuid


def api(token, path, body=None, method=None):
    request = urllib.request.Request(
        os.environ["DUCKFLEET_URL"] + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)


def verify(token, started):
    results = json.loads(Path("target/run_results.json").read_text())
    manifest = json.loads(Path("target/manifest.json").read_text())
    invocation = results["metadata"]["invocation_id"]
    ids = {node["unique_id"] for node in results["results"]}
    assert ids and all(node["status"] in {"success", "pass"} for node in results["results"])
    marts = {node for node in ids if "marts" in Path(manifest["nodes"][node]["original_file_path"]).parts}
    assert marts
    filters = {"invocation_id": invocation, "limit": 100}
    rows = []
    while True:
        page = api(token, "/v1/queries?" + urllib.parse.urlencode(filters))
        rows.extend(page["queries"])
        if not page.get("next_before"):
            break
        filters["before"] = page["next_before"]
    assert ids <= {row["model_id"] for row in rows}
    assert all(row.get("tags", {}).get("team") == "demo" for row in rows)
    assert all(row["tags"].get("tier") == "transform" for row in rows if row["model_id"] in marts)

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
    report = {"invocation": invocation, "dbt_nodes": len(ids), "statements": len(rows),
              "mart_nodes": sorted(marts), "engine_ms_by_team": totals}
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
        verify(token, started)


if __name__ == "__main__":
    main()
