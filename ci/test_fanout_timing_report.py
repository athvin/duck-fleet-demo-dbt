"""Regression checks for the fan-out report. All clocks are offsets from the Unix epoch."""
import json
from pathlib import Path
import tempfile
import unittest

from fanout_timing_report import gateway_clock_bounds, report, uncovered


def stamp(ms):
    return f"1970-01-01T00:00:00.{ms:03}000000Z"


class FanoutTimingTest(unittest.TestCase):
    def test_interval_union(self):
        self.assertEqual(uncovered((0, 100), [(-5, 10), (3, 40), (40, 42), (70, 110)]), [(42, 70)])

    def test_clock_bounds_use_only_matching_shard_calls(self):
        call = dict(operation="query", request="a", session="s", complete=True, ok=True,
                    start_unix_us=90_000, total_us=10_000)
        query = dict(request_id="a", session_id="s", model_id="shard",
                     accepted_at=stamp(120), finished_at=stamp(124))
        capture = dict(transport=[call], queries=[query, dict(query, model_id="another"),
                                                 dict(query, session_id="another")])
        self.assertEqual(gateway_clock_bounds(capture, {"shard"}),
                         dict(matched_queries=1, lower_ms=-30, upper_ms=-24, zero_consistent=False))
        self.assertIsNone(gateway_clock_bounds(capture, set())["zero_consistent"])

    def test_request_without_session_does_not_add_a_shard(self):
        shards, results, queries, pods, calls, stages = [], [], [], [], [], []
        for i in range(1, 17):
            node = f"model.duckfleet_demo.fan_{i:02}"
            session, pod, request = f"session-{i}", f"pod-{i}", f"request-{i}"
            shards.append(dict(model_id=node, statement_count=1, status="succeeded", dbt_status="success"))
            results.append(dict(unique_id=node, status="success", execution_time=0.1,
                                timing=[dict(name="execute", started_at=stamp(0), completed_at=stamp(100))]))
            queries.append(dict(model_id=node, session_id=session, request_id=request, worker_id=pod,
                                status="succeeded", statement_type="select", accepted_at=stamp(65), finished_at=stamp(70),
                                session_capacity_wait_ms="10", session_pod_startup_ms="20", session_node_newly_added=None))
            pods.append(dict(model_id=node, session_id=session, pod_name=pod, state="terminated",
                             requested_at=stamp(20), ready_at=stamp(50), ended_at=stamp(110)))
            calls.extend([dict(operation="session_open", session=session, node=node, invocation="trial",
                               start_unix_us=5000, total_us=50000, complete=True, ok=True,
                               attempts=1, attempt_intervals=[dict(begin_us=0)]),
                          dict(operation="query", session=session, request=request, start_unix_us=60000,
                               total_us=15000, complete=True, ok=True)])
            stages.extend([dict(node=node, stage="task_dispatch", unix_ns=2_000_000),
                           dict(node=node, stage="task_worker_complete", unix_ns=95_000_000)])
        failed = dict(model_id=shards[0]["model_id"], session_id=None, pod_name="failed-open", state="failed")
        pods.insert(0, failed)
        calls[0].update(attempts=2, attempt_intervals=[dict(begin_us=0, end_us=4000), dict(begin_us=5000)])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {
                "verified-fanout-timing.json": dict(invocation="trial", queries=queries, pods=pods, transport=calls, stages=stages),
                "verified-fanout.json": dict(invocation="trial", shards=shards, source_differences=0, differences=[], wall_seconds=1),
                "run_results.json": dict(metadata={"invocation_id": "trial"}, results=results),
            }
            for name, value in files.items():
                (root / name).write_text(json.dumps(value))
            summary = report(root)
        self.assertEqual(summary["gateway_clock_offset"],
                         dict(matched_queries=16, lower_ms=-5, upper_ms=5, zero_consistent=True))
        self.assertEqual(summary["requests_without_session"], [failed])
        self.assertEqual(len(summary["nodes"]), 16)
        first = summary["nodes"][0]
        self.assertEqual(first["missing"], [])
        self.assertEqual(first["prior_attempts_ms"], 4)
        self.assertEqual(first["between_attempts_ms"], 1)
        self.assertEqual(first["exclusive_ms"]["pod_wait"], 30)
        self.assertEqual(first["uncovered_envelope_ms"], 28)
        self.assertEqual(first["artifact_minus_all_observed_ms"], 28)


if __name__ == "__main__":
    unittest.main()
