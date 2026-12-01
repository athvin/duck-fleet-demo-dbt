"""Advance three customers once, check the exact validity boundaries, and repeat unchanged."""
import json
import subprocess


def verify(env, target):
    dbt = ["dbt", "--profiles-dir", "."]
    variables = json.dumps({"customer_region_revision": 2})
    command = [*dbt, "build", "--select", "stg_customer_regions", "customer_regions", "customer_region_history",
               "--vars", variables, "--target-path", str(target)]
    # Check both sides of the half-open boundary and the full population, including
    # the 197 customers whose single version stays open.
    inline = """with history as (select * from {{ ref('customer_region_history') }}),
        expected(id, old_region, new_region) as (values (1,'south','north'),(2,'east','west'),(3,'west','east'))
        select (select count(*) from history) as versions,
        (select count(*) from history where valid_to is null) as current_customers,
        (select count(*) from history h join expected e on h.customer_id=e.id and h.region=e.old_region
            where h.valid_from=timestamp '2026-01-01' and h.valid_to=timestamp '2026-02-01'
              and timestamp '2026-01-31 23:59:59' >= h.valid_from and timestamp '2026-01-31 23:59:59' < h.valid_to) as before_change,
        (select count(*) from history h join expected e on h.customer_id=e.id and h.region=e.new_region
            where h.valid_from=timestamp '2026-02-01' and h.valid_to is null) as at_change,
        (select count(*) from history where customer_id>3 and valid_to is null and valid_from=timestamp '2026-01-01') as unchanged"""
    observations = []
    for attempt in ("changed", "repeated"):
        subprocess.run(command, env=env, check=True)
        output = subprocess.run([*dbt, "show", "--inline", inline, "--output", "json", "--vars", variables,
                                 "--target-path", str(target)], env=env, check=True, capture_output=True, text=True)
        values = [json.loads(line)[0] for line in output.stdout.splitlines() if line.startswith("[{")]
        expected = {"versions": 203, "current_customers": 200, "before_change": 3, "at_change": 3, "unchanged": 197}
        if len(values) != 1 or {k: int(v) for k, v in values[0].items()} != expected:
            raise ValueError(f"customer snapshot {attempt} expected {expected}, received {values}")
        observations.append({"source_revision": 2, "attempt": attempt, **values[0]})
    return observations
