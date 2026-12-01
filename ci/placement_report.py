"""Report per-node placement and observed charges using the caller's own history."""
import argparse
from collections import Counter, defaultdict
import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import sys
from urllib.error import HTTPError

from gateway import api


ROOT = Path(__file__).resolve().parents[1]
SIZE = ("selected_mode", "selected_cpu", "selected_memory_bytes", "selected_disk_bytes")
ADDITIVE = ("engine_elapsed_ms", "bytes_spilled", "rows_inserted", "rows_updated", "rows_deleted",
            "bytes_read", "bytes_written")
WAIT = "session_pod_ready_wait_ms"
PEAK = "peak_buffer_memory_bytes"
CAP = "engine_memory_limit_bytes"
COMMON = ("invocation_id", "model_id", "model_run_id", "owner_principal_id", *SIZE, "finished_at",
          "status", WAIT, PEAK, CAP, *ADDITIVE)
NA = "n/a"


def instant(value):
    # dbt emits RFC 3339 nanoseconds. Python 3.10 accepts microsecond precision.
    value = re.sub(r"(?<=:\d\d)\.(\d+)(?=Z$|[+-]\d\d:\d\d$|$)",
                   lambda m: "." + m[1][:6].ljust(6, "0"), value)
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def milliseconds(start, end):
    return round((end - start).total_seconds() * 1000)


def measured(values, combine=sum):
    observed = [int(v) for v in values if v is not None]
    return combine(observed) if observed else None


def total(rows, field):
    values = [r.get(field) for r in rows]
    return sum(map(int, values)) if values and None not in values else None


def query(sql, parameters=()):
    result = api(os.environ["DUCKFLEET_TOKEN"], "/v1/system/query",
                 {"sql": sql, "parameters": list(parameters)})
    names = [c["name"] for c in result["columns"]]
    return [dict(zip(names, row)) for row in result["rows"]]


def fetch_window(sql, start, end, invocation):
    # The gateway bounds source scans and result size, including aggregate queries.
    # Split half-open UTC windows on overload. Never silently truncate the report.
    if end - start > dt.timedelta(days=31):
        middle = start + dt.timedelta(days=31)
    else:
        parameters = [start.isoformat(timespec="microseconds"), end.isoformat(timespec="microseconds")]
        if invocation:
            parameters.append(invocation)
        try:
            return query(sql, parameters)
        except HTTPError as exc:
            try:
                detail = json.load(exc)
            except ValueError:
                raise RuntimeError(f"system query returned HTTP {exc.code}") from exc
            if detail.get("failure_kind") != "system_query_too_wide" or end - start <= dt.timedelta(microseconds=1):
                raise RuntimeError(f"system query returned HTTP {exc.code}: {detail.get('error', 'request failed')}") from exc
            middle = start + (end - start) / 2
    return fetch_window(sql, start, middle, invocation) + fetch_window(sql, middle, end, invocation)


def legacy_runs(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row.get(k) for k in ("owner_principal_id", "invocation_id", "model_id", "model_run_id"))].append(row)
    result = []
    for group in groups.values():
        group.sort(key=lambda row: row["accepted_at"])
        first = group[0]
        run = dict(first, started_at=first["accepted_at"], statement_count=len(group))
        for field in SIZE + (CAP,):
            values = {r.get(field) for r in group}
            run[field] = values.pop() if len(values) == 1 else None
        run["finished_at"] = max(r["finished_at"] for r in group) if all(r.get("finished_at") for r in group) else None
        statuses = [r.get("status") for r in group]
        failed = [s for s in statuses if s and s != "succeeded"]
        run["status"] = "running" if "running" in statuses else (failed or statuses)[-1]
        for field in ADDITIVE:
            run[field] = measured(r.get(field) for r in group)
        run[PEAK] = measured((r.get(PEAK) for r in group), max)
        waits = {r["session_id"]: r[WAIT] for r in group if r.get("session_id") and r.get(WAIT) is not None}
        run[WAIT] = measured(waits.values())
        result.append(run)
    return result


def columns(table):
    return {r["column"] for r in query(f"DESCRIBE {table}")}


def report(start, end, invocation=None, artifact=None):
    tables = {r["table"] for r in query("SHOW TABLES")}
    table = "model_runs" if "model_runs" in tables else "query_history"
    fields = columns(table)
    stamp = "started_at" if table == "model_runs" else "accepted_at"
    available = [f for f in (*COMMON, stamp, "statement_count", "session_id") if f in fields]
    scope = " AND invocation_id = $3" if invocation else ""
    sql = (f"SELECT {', '.join(available)} FROM {table} WHERE {stamp} >= $1 AND {stamp} < $2 "
           f"AND model_id IS NOT NULL{scope}")
    rows = fetch_window(sql, start, end, invocation)
    if table == "query_history":
        rows = legacy_runs(rows)
    rows = sorted((r for r in rows if "." in (r.get("model_id") or "")),
                  key=lambda r: (r["started_at"], r["model_id"]))
    costs = {}
    if "usage" in tables and {"observed_at", "meter_name", "invocation_id", "amount_micro_usd"} <= columns("usage"):
        # An invocation's pod may settle after dbt writes its artifact.
        usage_end = max(end, min(dt.datetime.now(dt.timezone.utc), end + dt.timedelta(days=1))) if invocation else end
        usage = fetch_window("SELECT meter_name, SUM(amount_micro_usd) AS amount FROM usage "
                             "WHERE observed_at >= $1 AND observed_at < $2 AND invocation_id IS NOT NULL"
                             + scope + " GROUP BY meter_name", start, usage_end, invocation)
        for r in usage:
            if r["amount"] is not None and r["meter_name"] in {"compute", "isolated_reserved"}:
                meter = r["meter_name"]
                costs[meter] = costs.get(meter, 0) + int(Decimal(r["amount"]))

    wall = None
    by_node = {}
    if artifact:
        by_node = {r["unique_id"]: r for r in artifact["results"]}
        rows = [r for r in rows if r["model_id"] in by_node]
        seen = {r["model_id"] for r in rows}
        for node in sorted(by_node.keys() - seen):
            rows.append({"model_id": node})
        if artifact.get("elapsed_time") is not None:
            wall = round(artifact["elapsed_time"] * 1000)
    elif rows and all(r.get("finished_at") for r in rows):
        wall = milliseconds(min(instant(r["started_at"]) for r in rows),
                            max(instant(r["finished_at"]) for r in rows))
    executions = Counter(r["model_id"] for r in rows)
    for row in rows:
        # Persistent sessions never provision an isolated pod. Legacy gateways
        # without the wait column cannot report it even for this calculation.
        if WAIT in fields and row.get("selected_mode") == "persistent" and row.get(WAIT) is None:
            row[WAIT] = 0
        local = by_node.get(row["model_id"], {})
        if local.get("execution_time") is not None and executions[row["model_id"]] == 1:
            row["wall_ms"] = round(local["execution_time"] * 1000)
        elif row.get("started_at") and row.get("finished_at"):
            row["wall_ms"] = milliseconds(instant(row["started_at"]), instant(row["finished_at"]))
        row["dbt_status"] = local.get("status")
    return {"source": table, "invocation": invocation, "rows": rows, "costs": costs, "wall_ms": wall}


def quantity(value):
    if value is None:
        return NA
    value = int(value)
    for suffix, divisor in (("Gi", 1 << 30), ("Mi", 1 << 20), ("Ki", 1 << 10)):
        if value >= divisor:
            return f"{value / divisor:.3g}{suffix}"
    return str(value)


def seconds(ms):
    return NA if ms is None else f"{int(ms) / 1000:.3f}"


def money(amount):
    return NA if amount is None else f"${Decimal(amount) / 1000000:.6f}"


def show(result):
    rows, costs = result["rows"], result["costs"]
    print(f"{result['source']}  {result['invocation'] or 'time window'}")
    header = "NODE TIER CPU RAM DISK STMTS WALL_s WAIT_s ENGINE_s PEAK/LIMIT SPILL INSERT/UPDATE/DELETE READ WRITE STATUS FLAGS".split()
    lines = [header]
    for row in rows:
        def value(field):
            return int(row[field]) if row.get(field) is not None else None
        wait, engine, peak, cap, spill = map(value, [WAIT, "engine_elapsed_ms", PEAK, CAP, "bytes_spilled"])
        flags = []
        if wait is not None and engine is not None and wait > engine:
            flags.append("WAIT>ENGINE")
        if spill is not None and spill > 0:
            flags.append("SPILL")
        if peak is not None and cap and peak * 4 < cap:
            flags.append("LOW-MEM")
        status = row.get("status") or NA
        if row.get("dbt_status"):
            status += "/" + row["dbt_status"]
        lines.append([row["model_id"], row.get("selected_mode"), row.get("selected_cpu"),
                      quantity(row.get("selected_memory_bytes")), quantity(row.get("selected_disk_bytes")),
                      row.get("statement_count"), seconds(row.get("wall_ms")), seconds(wait), seconds(engine),
                      quantity(peak) + "/" + quantity(cap), quantity(spill),
                      "/".join(str(row[k]) if row.get(k) is not None else NA for k in ADDITIVE[2:5]),
                      quantity(row.get("bytes_read")), quantity(row.get("bytes_written")), status, ",".join(flags) or "-"])
    formatted = [[str(v) if v is not None else NA for v in line] for line in lines]
    widths = [max(map(len, col)) for col in zip(*formatted)]
    for line in formatted:
        print("  ".join(cell.ljust(width) for cell, width in zip(line, widths)).rstrip())
    print(f"TOTAL  nodes={len(rows)}  wall_s={seconds(result['wall_ms'])}  wait_s={seconds(total(rows, WAIT))}  "
          f"engine_s={seconds(total(rows, 'engine_elapsed_ms'))}  observed_cost={money(sum(costs.values()) if costs else None)}  "
          f"engine_cost={money(costs.get('compute'))}  reserved_cost={money(costs.get('isolated_reserved'))}")


def main():
    parser = argparse.ArgumentParser(description="Report the last dbt invocation or a time window.")
    parser.add_argument("window", nargs="?", help="for example 30m, 2h or 1d")
    args = parser.parse_args()
    now = dt.datetime.now(dt.timezone.utc)
    path = ROOT / "target/run_results.json"
    artifact = None
    if args.window or not path.exists():
        match = re.fullmatch(r"([1-9][0-9]*)([mhd])", args.window or "2d")
        if not match:
            parser.error("expected a positive window such as 30m, 2h or 1d")
        end = now
        start = end - dt.timedelta(seconds=int(match[1]) * {"m": 60, "h": 3600, "d": 86400}[match[2]])
        invocation = None
    else:
        artifact = json.loads(path.read_text())
        invocation = artifact["metadata"]["invocation_id"]
        end = instant(artifact["metadata"]["generated_at"]) + dt.timedelta(minutes=1)
        start = end - dt.timedelta(seconds=artifact.get("elapsed_time", 0), minutes=2)
        timings = [instant(t["started_at"]) for r in artifact["results"] for t in r.get("timing", []) if t.get("started_at")]
        if timings:
            start = min(start, min(timings) - dt.timedelta(minutes=1))
    show(report(start, end, invocation, artifact))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, OverflowError) as exc:
        sys.exit(f"placement: {exc}")
