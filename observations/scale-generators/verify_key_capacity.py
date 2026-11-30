"""Exercise the released uniqueness SQL against source projections with bounded DuckDB resources."""
import json
import sys
import tempfile
import time
from pathlib import Path
import duckdb

base = Path(sys.argv[1]).resolve()
query = (base / "scale-100-test/compiled/duckfleet_demo/generic_tests/raw_event_ids_are_unique.sql").read_text()
results = []
# Start with a known-size positive control, then give the 3B case the full small
# pod memory and disk budgets for the engine alone. This favors the small tier.
for scale, threads, memory, spill in [(1,2,"2GiB","1536MiB"), (100,1,"1GiB","2GiB"),
                                     (10,1,"1GiB","2GiB"), (10,1,"4GiB","10GiB")]:
    sql = (base / f"scale-{scale}/compiled/duckfleet_demo/models/marts/raw_events.sql").read_text()
    with tempfile.TemporaryDirectory(prefix="spill-",dir=base) as scratch:
        con=duckdb.connect(config={"threads":str(threads),"memory_limit":memory,
                                   "temp_directory":scratch,"max_temp_directory_size":spill})
        con.execute("attach ':memory:' as lake")
        con.execute("create schema lake.scale_audit")
        con.execute("create view lake.scale_audit.raw_events as " + sql)
        start=time.monotonic()
        outcome={"scale":scale,"engine":duckdb.__version__,"threads":threads,"memory":memory,"max_spill":spill}
        try:
            count=con.execute("select count(*) from ("+query+") failures").fetchone()[0]
            outcome.update(status="success", failing_keys=count)
        except duckdb.OutOfMemoryException as exc:
            outcome.update(status="resource_limit",message=str(exc).replace(scratch,"<temp>"))
        finally:
            outcome["elapsed_s"]=round(time.monotonic()-start,3)
            con.close()
        results.append(outcome)
        print(json.dumps(outcome),flush=True)
        (base/"key-capacity.json").write_text(json.dumps(results,indent=2)+"\n")
