"""Read the DuckFleet HTTP API with the supplied credential."""
import json
import os
import urllib.parse
import urllib.request


def api(token, path, body=None, method=None):
    request = urllib.request.Request(
        os.environ["DUCKFLEET_URL"].rstrip("/") + path,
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
