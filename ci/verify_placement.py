"""Compare the report's node executions to the same analyst's statement history."""
from collections import Counter, defaultdict
import datetime as dt
import json
import os
from pathlib import Path
import subprocess

from gateway import history
import placement_report as placement


def main():
    artifact = json.loads(Path("target/run_results.json").read_text())
    invocation = artifact["metadata"]["invocation_id"]
    nodes = {r["unique_id"] for r in artifact["results"]}
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1)
    report = placement.report(end - dt.timedelta(hours=2), end, invocation, artifact)
    assert report["source"] == "model_runs"
    rows = report["rows"]
    assert Counter(r["model_id"] for r in rows) == {node: 1 for node in nodes}
    history = statement_groups(invocation)
    for row in rows:
        node = row["model_id"]
        statements = history[node]
        assert int(row["statement_count"]) == len(statements) and statements, node
        for public, source in [("engine_elapsed_ms", "elapsed_ms"), ("bytes_read", "bytes_read"),
                               ("bytes_written", "bytes_written"), ("rows_inserted", "rows_inserted"),
                               ("rows_updated", "rows_updated"), ("rows_deleted", "rows_deleted")]:
            expected = placement.measured(s.get(source) for s in statements)
            observed = placement.measured([row.get(public)])
            assert observed == expected, (node, public, expected, observed)
        assert int(row[placement.CAP]) > 0, (node, row[placement.CAP])
        assert int(row["wall_ms"]) >= 0 and row["status"] == "succeeded", node
    assert report["costs"].get("compute") is not None, report["costs"]
    rendered = subprocess.check_output(["./placement"], text=True)
    assert f"TOTAL  nodes={len(nodes)}" in rendered and invocation in rendered
    indexed = {r["model_id"]: r for r in rows}
    for model, expect_spill in [("customer_journeys", True), ("customer_ltv", False)]:
        node = "model.duckfleet_demo." + model
        row = indexed[node]
        peak, cap = int(row[placement.PEAK]), int(row[placement.CAP])
        spill = int(row["bytes_spilled"])
        assert (spill > 0) == expect_spill, (node, spill)
        if expect_spill:
            assert peak >= .8 * cap, (node, peak, cap)
        line = next(s for s in rendered.splitlines() if s.split()[:1] == [node])
        assert f"{placement.quantity(peak)}/{placement.quantity(cap)}" in line
        assert ("SPILL" in line) == expect_spill, line
    window = subprocess.check_output(["./placement", "30m"], text=True)
    assert "time window" in window and "model.duckfleet_demo.raw_events" in window
    Path("target/verified-placement.txt").write_text(rendered)
    print(rendered, flush=True)


def statement_groups(invocation):
    groups = defaultdict(list)
    for row in history(os.environ["DUCKFLEET_TOKEN"], invocation):
        groups[row["model_id"]].append(row)
    return groups


if __name__ == "__main__":
    main()
