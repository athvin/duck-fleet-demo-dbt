# Default and scaled generator observations

The measured demo revision was `831813f04cfbc46e63b4f524492a5b29318ad9ac`. A released DuckFleet dbt 0.1.18 client compiled the SQL, and DuckDB 2.0.1 evaluated it locally. The range check uses SQL projection on all five generators. The uniqueness test reads the compiled raw-events projection through a view. Its one-thread 300-million-key executions differ only in their engine memory and spill limits. Each execution uses its own temporary spill directory.

From a fresh checkout of the measured demo, with the released dbt binary on PATH and Python's duckdb package at version 2.0.1, run the following shell commands. Set `study` to this directory and `out` to an empty directory for the generated files. Package installation uses the demo's lockfile. The selected compile operations use a local placeholder profile.

```sh
export DUCKFLEET_URL=http://127.0.0.1:1 DUCKFLEET_TOKEN=offline-compile
export DUCKFLEET_SCHEMA=scale_audit DBT_SEND_ANONYMOUS_USAGE_STATS=false
dbt --profiles-dir . deps
models=(raw_events shop_customers shop_products shop_orders shop_order_lines)
dbt --profiles-dir . compile --static-analysis off --select "${models[@]}" --indirect-selection empty --target-path "$out/default"
for scale in 1 10 100; do
  dbt --profiles-dir . compile --static-analysis off --select "${models[@]}" --indirect-selection empty --target-path "$out/scale-$scale" --vars "{demo_scale: $scale}"
done
dbt --profiles-dir . compile --static-analysis off --full-refresh --select raw_event_ids_are_unique --indirect-selection empty --target-path "$out/scale-100-test" --vars '{demo_scale: 100}'
python3 "$study/verify_ranges.py" "$out"
python3 "$study/verify_key_capacity.py" "$out"
```

The saved results contain row counts, key boundaries, invalid reference counts, compiled SQL digests, resolved placements and the actual outcomes under the four engine budgets. The largest input exercised three billion keys. Materialized EKS runtime, S3 bytes and actual pod peaks require a separate scale build.
