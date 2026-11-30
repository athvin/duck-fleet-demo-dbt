"""Run the documented fan-out as a named analyst on the disposable CI gateway."""

import json
import os
import subprocess
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from verify_demo import analyst


def main():
    address = urlsplit(os.environ["DUCKFLEET_URL"])
    if (
        os.environ.get("DUCKFLEET_KUBE_CONTEXT") != "kind-demo-fanout"
        or address.scheme != "http"
        or address.hostname not in {"127.0.0.1", "localhost"}
    ):
        raise ValueError("expected the disposable Kind gateway")
    with analyst() as token:
        env = {
            **os.environ,
            "DUCKFLEET_TOKEN": token,
            "DUCKFLEET_SCHEMA": "fanout_ci_" + uuid4().hex,
        }
        subprocess.run(["./fanout"], env=env, check=True)
        if env.get("DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING") == "1":
            subprocess.run(["python3", "ci/fanout_timing.py"], env=env, check=True)
        with Path("target/verified-fanout-placement.txt").open("w") as table:
            subprocess.run(["./placement"], env=env, stdout=table, check=True)
    table = Path("target/verified-fanout-placement.txt").read_text()
    for n in range(1, 17):
        matches = [
            line.split()
            for line in table.splitlines()
            if line.split()[:1] == [f"model.duckfleet_demo.fan_{n:02d}"]
        ]
        if len(matches) != 1 or matches[0][1:5] != ["isolated", "3", "4Gi", "2Gi"]:
            raise ValueError(
                f"placement did not show the requested shape for shard {n}"
            )
    evidence = json.loads(Path("target/verified-fanout.json").read_text())
    if evidence["source_differences"] != 0:
        raise ValueError("shard results differ from the source")


if __name__ == "__main__":
    main()
