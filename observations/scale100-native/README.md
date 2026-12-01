# Verify the demo at three scales on native DuckLake

This trial builds the demo in a new file-backed DuckLake catalog at each scale.
The fresh build checks all 40 enabled nodes in the project manifest, including
16 data tests and two unit tests. A second build advances the event cutoff by
1% and reruns fact-key uniqueness. The trial reads the output tables directly,
checks 22 values after each build, and compares every live file's length with
the DuckLake catalog. It then changes three of the 200 customer regions and
repeats that revision to verify the snapshot boundaries and idempotence.
Finally it drops the schema, checks for its absence and removes the fixture.

The JSON records contain dbt invocation IDs, node statuses, independent counts,
live bytes, and the observed peak client-tree RSS and spill-file sizes. Both
peaks were sampled every half second during each dbt build. The storage
measurement covers files referenced after each event build. Historical files,
metadata and the scratch volume have different lifetimes.

Run the following in a clean checkout of the trial revision using Python 3.12
in a virtual environment. Supply a separate output directory for each invocation.
The script uses one dbt thread and two DuckDB threads. The largest trial checks
for at least 120 GiB of free scratch space before creating its fixture.

```sh
python -m pip install dbt-core==1.12.2 dbt-duckdb==1.11.0 duckdb==1.5.5 psutil==7.1.3
python observations/scale100-native/trial.py --scale 1 --scratch /path/to/scratch --output target/scale-1
python observations/scale100-native/trial.py --scale 10 --scratch /path/to/scratch --output target/scale-10
python observations/scale100-native/trial.py --scale 100 --scratch /path/to/scratch --output target/scale-100
```

[Demo project revision](https://github.com/athvin/duck-fleet-demo-dbt/tree/34ffc0a5fa6564a0d87691d347c4d1b7d8f12ce9) · [Trial revision](https://github.com/athvin/duck-fleet-demo-dbt/tree/21fcc58003364c6780ba8c20271fa09c6b7df720) · [DuckFleet scale issue and EKS requirements](https://github.com/athvin/duck-fleet/issues/258)

## December 1 results

| Raw events | Fresh build | Fact replay | Sampled peak client RSS, fresh | Peak spill files, fresh | Live files after replay | Ohio S3 equivalent per month |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 30,000,000 | 11.02 s | 0.29 s | 2.97 GiB | 0.00 GiB | 0.46 GiB | $0.011 |
| 300,000,000 | 75.63 s | 0.87 s | 3.84 GiB | 2.98 GiB | 4.67 GiB | $0.107 |
| 3,000,000,000 | 1,666.50 s | 15.34 s | 8.39 GiB | 50.64 GiB | 47.42 GiB | $1.091 |

Scale 1 and 10 used an Apple M2 with 24 GiB of host RAM, a 4 GB DuckDB
memory limit and an 8 GB spill limit. Scale 100 used a standard Windows 2025
Actions runner with 219.86 GiB free before the trial, an 8 GiB DuckDB memory
limit and a 72 GiB spill limit. The event-ID uniqueness test took 1.80, 20.66
and 548.66 seconds respectively. The largest fact replay advanced from
100,000,000 to 101,000,000 rows. The shop marts verified 10 million orders
and 40 million order lines. All three snapshot replays retained 203 versions
and 200 current customers. Every fixture passed the schema and directory
cleanup checks.

The Ohio equivalent uses the first-tier S3 Standard price of $0.023 per
GiB-month for current files. S3 requests, retained data, transfer and compute
would be additional. The trial incurred no AWS charges. DuckFleet placement, gateway latency and pod memory require a gateway run.
[Ohio price record](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/20261129213300/us-east-2/index.json) · [S3 units](https://aws.amazon.com/s3/pricing/)

[Scale 1](scale-1.json) · [Scale 10](scale-10.json) · [Scale 100](scale-100.json) · [Windows run and dbt results](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46720887463/artifacts/15531011276)
