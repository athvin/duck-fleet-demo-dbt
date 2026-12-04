"""Read the DuckFleet HTTP API with the supplied credential."""
import datetime as dt
import json
import time
import os
import urllib.parse
import urllib.request


# A name of our own rather than urllib's default. An edge in front of the gateway
# may refuse "Python-urllib/*" outright: Cloudflare's browser integrity check
# answered every history and system-query call with 403 (error 1010) while dbt's
# own requests passed, which failed the nightly EKS lane on 2026-12-03.
USER_AGENT = "duckfleet-demo-verify/1 (+https://github.com/athvin/duck-fleet-demo-dbt)"


def api(token, path, body=None, method=None):
    request = urllib.request.Request(
        os.environ["DUCKFLEET_URL"].rstrip("/") + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                 "User-Agent": USER_AGENT},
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


def check_pods(token, started, builds, errors):
    sql = """SELECT pod_name, started_at, ended_at FROM duckfleet_system.compute_history
        WHERE requested_at >= $1 AND requested_at < $2 AND invocation_id = $3"""
    deadline = time.monotonic() + 90
    while True:
        pending = []
        for phase, build in builds.items():
            params = [started.isoformat(), (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1)).isoformat(),
                      build["invocation"]]
            allocations = api(token, "/v1/system/query", {"sql": sql, "parameters": params})["rows"]
            active = [row[0] for row in allocations if not row[2]]
            recorded = {row[0] for row in allocations if row[1]}
            missing = set(build["pods"]) - recorded
            if active or missing:
                pending.append(f"{phase} pods still live {active}, missing allocation evidence {sorted(missing)}")
        if not pending or time.monotonic() >= deadline:
            errors.extend(pending)
            return
        time.sleep(2)
