"""Explain one diagnostic fan-out using the matching run results and gateway observations."""
import argparse
from collections import Counter
import datetime as dt
import json
from pathlib import Path

from placement_report import instant


def timestamp_us(value):
    elapsed = instant(value) - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
    return (elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds


def interval(record):
    start = record["start_unix_us"]
    return start, start + record["total_us"]


def uncovered(frame, spans):
    """Return gaps in the union, clipping every interval to the dbt execute envelope."""
    start, end = frame
    cursor = start
    gaps = []
    for left, right in sorted(spans):
        if right < left:
            raise ValueError(f"reversed timing interval {left}..{right}")
        left, right = max(start, left), min(end, right)
        if right <= left:
            continue
        if left > cursor:
            gaps.append((cursor, left))
        cursor = max(cursor, right)
    if cursor < end:
        gaps.append((cursor, end))
    return gaps


def explain(result, model, capture):
    node = model["model_id"]
    if model["status"] != "succeeded" or model["dbt_status"] != result["status"] or result["status"] != "success":
        raise ValueError(f"{node}: model view and dbt must both record success")
    run, = (s for s in result["timing"] if s["name"] == "execute")
    start, end = (timestamp_us(run[key]) for key in ("started_at", "completed_at"))
    if end <= start:
        raise ValueError(f"{node}: invalid execute interval")
    queries = [r for r in capture["queries"] if r["model_id"] == node]
    if len(queries) != int(model["statement_count"]) or not queries:
        raise ValueError(f"{node}: model statement count disagrees with query history")
    sessions = {q["session_id"] for q in queries}
    if len(sessions) != 1:
        raise ValueError(f"{node}: expected one physical shard session, got {sessions}")
    session, = sessions
    pods = [p for p in capture["pods"] if p["session_id"] == session and p["model_id"] == node]
    if len(pods) != 1 or pods[0]["state"] != "terminated" or not pods[0]["ended_at"]:
        raise ValueError(f"{node}: expected one terminated shard pod")
    pod = pods[0]
    waits = {(q["session_capacity_wait_ms"], q["session_pod_startup_ms"], q["session_node_newly_added"]) for q in queries}
    if len(waits) != 1:
        raise ValueError(f"{node}: queries disagree about their session's provisioning")
    capacity, startup, new_node = waits.pop()
    request_ids = {q["request_id"] for q in queries}
    if not all(request_ids) or len(request_ids) != len(queries) or any(
        q["worker_id"] != pod["pod_name"] or q["status"] != "succeeded" for q in queries
    ):
        raise ValueError(f"{node}: invalid query identity, placement or status")

    events = capture["transport"]
    opens = [e for e in events if e["operation"] == "session_open" and e.get("session") == session
             and e.get("node") == node and e.get("invocation") == capture["invocation"] and e.get("complete")]
    calls = [e for e in events if e["operation"] == "query" and e.get("request") in request_ids
             and e.get("session") == session and e.get("complete")]
    # A rebind belongs to the incoming model even if the closed session served a different model.
    closes = [e for e in events if e["operation"] == "session_close" and e.get("complete")
              and e.get("invocation") == capture["invocation"]
              and (e.get("incoming_node") == node or (not e.get("incoming_node") and e.get("session") == session))]
    stages = [e for e in capture["stages"] if e["node"] == node]
    dispatch = [e["unix_ns"] // 1000 for e in stages if e["stage"] == "task_dispatch"]
    finished = [e["unix_ns"] // 1000 for e in stages if e["stage"] == "task_worker_complete"]
    missing = []
    if len(opens) != 1 or not opens[0].get("ok"):
        missing.append("session open")
    if (len(calls) != len(request_ids) or {c["request"] for c in calls} != request_ids
            or not all(c.get("ok") for c in calls)):
        missing.append("query transport")
    task = []
    if len(dispatch) == len(finished) == 1 and start <= dispatch[0] <= finished[0] <= end:
        task = [(start, dispatch[0]), (finished[0], end)]
    else:
        missing.append("task boundaries")

    requested, ready = (timestamp_us(pod[key]) for key in ("requested_at", "ready_at"))
    server_queries = [(timestamp_us(q["accepted_at"]), timestamp_us(q["finished_at"])) for q in queries]
    layers = [("pod_wait", [(requested, ready)]), ("server_statements", server_queries),
              ("task_boundaries", task), ("client_open", list(map(interval, opens))),
              ("client_queries", list(map(interval, calls))), ("client_closes", list(map(interval, closes)))]
    spans, contributions = [], {}
    remaining = end - start
    for label, windows in layers:
        spans.extend(windows)
        gaps = uncovered((start, end), spans)
        new_remaining = sum(b - a for a, b in gaps)
        contributions[label] = (remaining - new_remaining) / 1000
        remaining = new_remaining

    artifact_ms = result["execution_time"] * 1000
    server_ms = contributions["pod_wait"] + contributions["server_statements"]
    explained_ms = (end - start - remaining) / 1000
    output = {"node": node, "session": session, "pod": pod["pod_name"], "queries": len(queries),
              "gateway_status": model["status"], "dbt_status": result["status"],
              "statement_types": dict(Counter(q["statement_type"] or "unknown" for q in queries)),
              "rows_inserted": model.get("rows_inserted"),
              "session_capacity_wait_ms": int(capacity) if capacity is not None else None,
              "session_pod_startup_ms": int(startup) if startup is not None else None,
              "session_node_newly_added": new_node,
              "transport_queries": len(calls), "missing": missing, "exclusive_ms": contributions,
              "dbt_ms": round(artifact_ms, 3), "envelope_ms": (end - start) / 1000,
              "artifact_minus_server_ms": round(artifact_ms - server_ms, 3),
              "artifact_minus_all_observed_ms": round(artifact_ms - explained_ms, 3),
              "uncovered_envelope_ms": remaining / 1000,
              "uncovered_offsets_ms": [[(a - start) / 1000, (b - start) / 1000] for a, b in gaps]}
    if task:
        output.update(before_dispatch_ms=(dispatch[0] - start) / 1000,
                      after_worker_ms=(end - finished[0]) / 1000)
    if len(opens) == 1:
        opened = opens[0]
        attempts = opened.get("attempt_intervals", [])
        if not attempts or len(attempts) != opened["attempts"]:
            missing.append("open attempts")
        else:
            first_attempt = opened["start_unix_us"] + attempts[0]["begin_us"]
            last_attempt = opened["start_unix_us"] + attempts[-1]["begin_us"]
            output.update(attempts=len(attempts), first_attempt_to_pod_ms=(requested - first_attempt) / 1000,
                          last_attempt_to_pod_ms=(requested - last_attempt) / 1000,
                          ready_to_open_end_ms=(opened["start_unix_us"] + opened["total_us"] - ready) / 1000)
            if len(attempts) > 1:
                output["prior_attempts_ms"] = sum(a["end_us"] - a["begin_us"] for a in attempts[:-1]) / 1000
                output["between_attempts_ms"] = sum(b["begin_us"] - a["end_us"] for a, b in zip(attempts, attempts[1:])) / 1000
            if task:
                output["dispatch_to_first_attempt_ms"] = (first_attempt - dispatch[0]) / 1000
    return output


def gateway_clock_bounds(capture, shard_ids):
    # If both clocks agree after applying one constant offset to the gateway,
    # each server statement must fit inside its matching client query call.
    calls = {(row["request"], row["session"]): interval(row) for row in capture["transport"]
             if row["operation"] == "query" and row.get("complete") and row.get("ok")
             and row.get("request") and row.get("session")}
    bounds = []
    for query in capture["queries"]:
        call = calls.get((query["request_id"], query["session_id"]))
        if query["model_id"] in shard_ids and call is not None:
            bounds.append((call[0] - timestamp_us(query["accepted_at"]),
                           call[1] - timestamp_us(query["finished_at"])))
    if not bounds:
        return {"matched_queries": 0, "lower_ms": None, "upper_ms": None, "zero_consistent": None}
    lower = max(lo for lo, hi in bounds)
    upper = min(hi for lo, hi in bounds)
    return {"matched_queries": len(bounds), "lower_ms": lower / 1000, "upper_ms": upper / 1000,
            "zero_consistent": lower <= 0 <= upper}


def report(directory):
    def read(name):
        return json.loads((directory / name).read_text())
    data = read("verified-fanout-timing.json")
    fanout = read("verified-fanout.json")
    results = read("run_results.json")
    if not (data["invocation"] == fanout["invocation"] == results["metadata"]["invocation_id"]):
        raise ValueError("the files contain different dbt invocations")
    expected = {f"model.duckfleet_demo.fan_{n:02}" for n in range(1, 17)}
    shards = fanout["shards"]
    if len(shards) != 16 or {r["model_id"] for r in shards} != expected or fanout["source_differences"] or fanout["differences"]:
        raise ValueError("the input lacks a verified sixteen-shard build")
    by_id = {r["unique_id"]: r for r in results["results"] if r["status"] == "success"}
    if not expected.issubset(by_id):
        raise ValueError("expected sixteen successful models")
    nodes = [explain(by_id[m["model_id"]], m, data) for m in sorted(shards, key=lambda m: m["model_id"])]
    if len({n["pod"] for n in nodes}) != 16 or len({n["session"] for n in nodes}) != 16:
        raise ValueError("expected sixteen distinct shard pods and sessions")
    # The gateway retains unsuccessful requests too. A request without a session
    # must never count as another worker that executed a successful shard.
    unstarted = [p for p in data["pods"] if p["model_id"] in expected and not p["session_id"]]
    partial = [e for e in data["transport"] if not e.get("complete")]
    return {"invocation": data["invocation"], "dbt_process_seconds": fanout["wall_seconds"],
            "gateway_clock_offset": gateway_clock_bounds(data, expected),
            "requests_without_session": unstarted, "incomplete_transport": partial, "nodes": nodes}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact_directory", type=Path)
    print(json.dumps(report(parser.parse_args().artifact_directory), indent=2))
