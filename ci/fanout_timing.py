"""Collect client and server observations for the named analyst's diagnostic fan-out."""
import datetime as dt
import json
from pathlib import Path

from placement_report import fetch_window, instant


TRANSPORT_FIELDS = ("operation", "invocation", "node", "session", "request", "incoming_node",
                    "reason", "start_unix_us", "total_us", "complete", "ok", "closed", "http_status", "last_observed",
                    "first_attempt_us", "attempts", "attempt_intervals", "headers_us",
                    "first_body_us", "first_batch_us")
QUERY_FIELDS = ("model_id", "request_id", "session_id", "session_sequence", "worker_id", "status", "statement_type",
                "accepted_at", "finished_at", "queue_wait_ms", "engine_elapsed_ms",
                "session_capacity_wait_ms", "session_pod_startup_ms", "session_node_newly_added")
POD_FIELDS = ("model_id", "session_id", "pod_name", "requested_at", "started_at", "ready_at",
              "ended_at", "state", "node_newly_added")


def client_events(path):
    stages, transport = [], []
    with path.open() as trace:
        for line in trace:
            event = json.loads(line)
            attrs = event.get("attributes", {})
            kind = attrs.get("result_type")
            if kind == "duckfleet_transport":
                record = json.loads(attrs["content"])
                transport.append({key: record[key] for key in TRANSPORT_FIELDS if key in record})
            elif kind in {"task_dispatch", "task_worker_complete"}:
                stages.append({"stage": kind, "node": attrs["content"],
                               "unix_ns": int(event["time_unix_nano"])})
    return stages, transport


def main():
    result = json.loads(Path("target/run_results.json").read_text())
    invocation = result["metadata"]["invocation_id"]
    execution = [s for r in result["results"] for s in r["timing"] if s["name"] == "execute"]
    start = min(instant(s["started_at"]) for s in execution) - dt.timedelta(minutes=2)
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1)

    def rows(table, clock, fields):
        sql = (f"SELECT {', '.join(fields)} FROM duckfleet_system.{table} "
               f"WHERE {clock} >= $1 AND {clock} < $2 AND invocation_id = $3 ORDER BY {clock}")
        return fetch_window(sql, start, end, invocation)

    stages, transport = client_events(Path("logs/fanout-timing.jsonl"))
    evidence = {"invocation": invocation, "stages": stages, "transport": transport,
                "queries": rows("query_history", "accepted_at", QUERY_FIELDS),
                "pods": rows("compute_history", "requested_at", POD_FIELDS)}
    Path("target/verified-fanout-timing.json").write_text(json.dumps(evidence, indent=2) + "\n")
    if not stages or not transport:
        raise ValueError(f"incomplete client capture: {len(stages)} task events, {len(transport)} transport events")


if __name__ == "__main__":
    main()
