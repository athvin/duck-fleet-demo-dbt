"""Check the window and aggregation profiles from the same analyst build."""
import json
from pathlib import Path
import subprocess

from gateway import api


def verify(token, env, results, table_builds):
    durations = {row["unique_id"]: row["execution_time"] for row in results["results"]}
    profiles = {}
    for model in ("customer_journeys", "customer_ltv"):
        node = "model.duckfleet_demo." + model
        statement, = (row for row in table_builds if row["model_id"] == node)
        detail = api(token, "/v1/queries/" + statement["query_id"])
        limit, unit = detail["placement"]["duckdb_memory_limit"].split()
        limit_bytes = round(float(limit) * {"MiB": 1 << 20, "GiB": 1 << 30}[unit])
        peak = detail["peak_buffer_memory_bytes"]
        spill = detail["bytes_spilled"]
        if peak is None or spill is None:
            raise ValueError(f"{node} has an incomplete CTAS memory profile")
        profiles[model] = {"query_id": statement["query_id"], "dbt_seconds": durations[node],
                           "limit_bytes": limit_bytes, "peak_buffer_bytes": peak, "spill_bytes": spill}
    # Run the same CLI code as the gateway under the analyst's own credential.
    advice = json.loads(subprocess.check_output([
        "docker", "run", "--rm", "--network", "host", "-e", "DUCKFLEET_ROLE=cli", "-e", "DUCKFLEET_URL",
        "-e", "DUCKFLEET_TOKEN", "duckfleet-worker:local", "duckfleet-server", "advise", "model",
        "model.duckfleet_demo.customer_journeys", "--limit", "100", "--format", "json"], env=env, text=True))
    Path("target/verified-spill.json").write_text(json.dumps({"profiles": profiles, "advice": advice}, indent=2) + "\n")
    tight, comfortable = profiles["customer_journeys"], profiles["customer_ltv"]
    assert tight["dbt_seconds"] < 60 and tight["peak_buffer_bytes"] >= .8 * tight["limit_bytes"], tight
    assert tight["spill_bytes"] > 0 and comfortable["spill_bytes"] == 0, profiles
    assert any(tight["query_id"] in group["source_query_ids"] and group["recommendation"]["kind"] == "try_more_memory"
               for group in advice["groups"]), advice
    return profiles
