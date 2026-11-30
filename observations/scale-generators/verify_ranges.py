from hashlib import sha256
import json
import sys
from pathlib import Path
import duckdb

base = Path(sys.argv[1]).resolve()
con = duckdb.connect(config={"threads": "2", "memory_limit": "1GB"})
cases = {
    "raw_events": ("event_id", 0, 30_000_000),
    "shop_customers": ("customer_id", 1, 2000),
    "shop_products": ("product_id", 1, 500),
    "shop_orders": ("order_id", 1, 100_000),
    "shop_order_lines": ("order_line_id", 1, 400_000),
}
checks = []
default = json.loads((base/"default/manifest.json").read_text())["nodes"]
for scale in (1, 10, 100):
    root = base / f"scale-{scale}"
    nodes = json.loads((root / "manifest.json").read_text())["nodes"]
    for name, (pk, start, per_scale) in cases.items():
        node = "model.duckfleet_demo." + name
        sql = next((root/"compiled/duckfleet_demo/models").rglob(name + ".sql")).read_text().strip()
        if scale == 1:
            assert default[node]["compiled_code"] == nodes[node]["compiled_code"]
            assert default[node]["config"] == nodes[node]["config"]
        # Dimension IDs in these models are consecutive. Check the key endpoints,
        # row count, arithmetic series and references against the declared ranges.
        related = {"raw_events": "customer_id between 1 and 200",
                   "shop_orders": f"customer_id between 1 and {2000*scale}",
                   "shop_order_lines": f"order_id between 1 and {100000*scale} and product_id between 1 and {500*scale}"}.get(name, "true")
        n, lo, hi, total, invalid = con.execute(
            f"select count(*), min({pk}), max({pk}), sum({pk}), count(*) filter (where ({related}) is not true) from ({sql}) generated"
        ).fetchone()
        size = scale * per_scale
        assert (n, lo, hi, total, invalid) == (size,start,start + size-1,size*(2*start + size-1)//2,0)
        data = dict(scale=scale,model=name,rows=n,min_key=lo,max_key=hi,sum_keys=str(total),
                    invalid_reference_ranges=invalid,compiled_sha256=sha256(sql.encode()).hexdigest(),
                    placement=nodes[node]["config"]["meta"]["platform"])
        print(scale,name,n,lo,hi,invalid,flush=True)
        checks.append(data)
(base / "ranges.json").write_text(json.dumps({"engine":duckdb.__version__, "demo":"831813f04cfbc46e63b4f524492a5b29318ad9ac",
    "client":"duckfleet-v0.1.18", "default_and_explicit_scale_one_identical_sql_and_config":True,"checks":checks},indent=2)+"\n")
