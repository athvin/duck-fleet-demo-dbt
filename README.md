# DuckFleet demo dbt project

A dbt project that runs against [DuckFleet](https://github.com/athvin/duck-fleet)
on Kubernetes, showing both kinds of compute behind one endpoint:

| Model | Kind | Compute |
| --- | --- | --- |
| `customers` (seed), `stg_customers` | quick, light | the shared **persistent** worker |
| `raw_events` (~30M synthetic events) | heavy transformation | its own **isolated pod**, 3 CPU / 8Gi |
| `customer_journeys` | session and channel changes across 30M events | isolated pod, 2 CPU / 2Gi |
| `daily_revenue`, `customer_ltv` | transformation | isolated pods, 2 CPU / 4Gi (the `marts` default) |
| `top_customers` | small serving table with an enforced contract | persistent |
| `fact_events` | incremental fact keyed by event ID | isolated pod, 2 CPU / 4Gi |

Sizing is ordinary dbt config: naming `cpu`, `memory`, or `disk` under
`meta.platform` asks DuckFleet for a pod of exactly that size, which it starts,
runs the model on, and removes. A model that names none stays on the
persistent tier. See `dbt_project.yml` and `models/marts/raw_events.sql`.

Tests can be sized too. The full build contains **40 nodes** (one seed, twenty
models, one snapshot, sixteen data tests and two unit tests). `raw_revenue_reconciles` rescans the 30 million
source events and compares their total revenue with the daily mart.
`raw_event_ids_are_unique` checks the event key across the whole table.
Each requests its own 2 CPU, 4 GiB memory and 2 GiB disk pod under the demo
analyst policy. The fourteen other data tests and both unit tests run on the persistent worker. Run
`./placement` after the build to see the tier and size of each test.

## Follow an order through the shop

Four generated tables model customers, products, orders and order lines. At
scale 1 they contain 2,000 customers, 500 products, 100,000 orders and 400,000
lines. Each count grows with `demo_scale`. Stable integer keys, fixed dates
and deterministic attributes reproduce the same shop on every full refresh.
The `customers` seed remains the separate 200-customer event demo fixture.

The two small dimensions build on the persistent worker. The orders and lines
share a 2 CPU / 4Gi / 2Gi isolated pod within their dbt invocation. Four staging
views run on the persistent tier. `stg_shop_orders` assigns each order its
customer sequence before it joins to the lines. The isolated `order_line_facts`
mart joins all four relations into one 37-column row per order line, including
list price, discount, net revenue and cost. `customer_order_metrics` counts
distinct products and orders per customer. The persistent `shop_customer_activity`
view exposes those totals. Three relationship tests check every generated foreign key.

```sh
dbt build --select +shop_customer_activity
dbt show --inline "select * from {{ ref('shop_customer_activity') }} order by customer_id limit 5"
```

## Size a window model from its spill

`customer_journeys` orders the first 30 million events by timestamp and event ID
within each customer, at every scale. A gap longer than 15 minutes starts a new
session. The model also counts channel changes between consecutive events.
Its 2 GiB pod gives DuckDB a 1 GiB memory limit. Compare it with `customer_ltv`,
which aggregates the same default input in a 4 GiB pod.

```sh
dbt build --select +customer_journeys customer_ltv
./placement
duckfleet advise model model.duckfleet_demo.customer_journeys --limit 100
```

Read peak buffer memory against the engine limit. A positive spill count means
DuckDB wrote intermediate data to disk. Try more memory and compare spill and
engine time on the same input. The comfortable aggregation should report zero
bytes spilled. In a local DuckDB 2.0.1 calibration with two threads, the window
query took 16.8 seconds and spilled 448 MiB at 1 GiB. At 2 GiB it took 15.7 seconds
and spilled zero bytes. Pod startup and DuckLake I/O also contribute to dbt time.

## Explore failures with a demo analyst

Run any case from the project directory. The tour enables only the selected node
in a fresh schema, checks its dbt result and statement history, waits for every
allocation to end, and checks for partial tables before removing the schema.
The default `dbt build` excludes the tour nodes. A tour command exits successfully
when it observes the expected failure and verifies cleanup.

| Command | dbt output | DuckFleet history | Fix |
| --- | --- | --- | --- |
| `./failure-tour capacity` | The 30M-row sort exhausts temp disk. The message names the 1 CPU / 1Gi memory / 1Gi disk allocation and suggests `meta.platform.disk`. | The failed CTAS has `failure_kind=out_of_temp_disk`. Its isolated pod ends. | Increase the model's disk allocation or sort fewer rows. |
| `./failure-tour warn` | The negative-order fixture returns one row. dbt reports a warning and exits successfully. | The persistent SQL succeeds and returns the failure count. | Correct the negative amount or change the rule when that value is legitimate. |
| `./failure-tour error` | The same row fails the error-severity test and dbt exits unsuccessfully. | The persistent SQL succeeds. The artifact records `fail` and one failing row. | Correct the input or the test and rerun it. |
| `./failure-tour policy` | Opening a 17-CPU session is outside the demo analyst's grant. | The gateway refuses the session before dispatch. The model has zero statements and zero pod allocations. | Use at most the 16 CPUs in the documented grant or request a reviewed grant change. |

The command prints the invocation ID for `duckfleet history --invocation-id <id>`.
The dbt transcript, `run_results.json`, and the verified history counts are under
`target/failure-tour/<case>/<schema>/`. Use the named demo analyst from `policy.json`
so the policy case exercises the documented grant.

## Test mart logic with inline rows

With dbt-duckfleet v0.1.12 or later, a full build also checks two unit tests on
the persistent worker. The customer lifetime value fixture includes an unmatched
customer and checks each matched customer's order count, spend, and first and
last order timestamps. The daily revenue fixture checks that orders on the same
day and channel are summed and that different days and channels stay separate.

After the first build, run just these fixtures with `dbt build --select test_type:unit`.
To see dbt's row diff, change the expected web revenue on 1 January in
`models/unit_tests.yml` from `3.75` to `9.99` and rerun the command. The build
fails and displays `9.99 -> 3.75` in the revenue column. Restore `3.75` to pass
both tests.

## Data freshness and the serving contract

The `generated.raw_events` source points to the generated table in your target
schema. Its `loaded_at` column records the time of the build as a timestamp
with a time zone. Freshness warns after 24 hours and fails after 48 hours.

The `top_customers` table enforces the types declared in `models/schema.yml`
and requires a non-null customer ID. To see the contract check, change the
declared type of `lifetime_value` from `decimal(38,2)` to `date` and run
`dbt build --select top_customers`. dbt names the column and reports the type
mismatch. Restore the declared decimal type to build the serving table.

From a fresh clone, run `./ci/verify_contract.py --fresh-build` with the endpoint and
analyst token to build and remove a dedicated schema. The manual EKS workflow runs
the same command when you select `contract`. After building the demo yourself,
run `./ci/verify_contract.py` to check the fresh source,
the exported catalog and the serving contract. It also checks the 48-hour freshness
error threshold by shifting the source timestamp back 72 hours in a temporary
project. The results go to `target/verified-contract.json`.

After running the documentation command below, open `target/docs/index.html`
through a local static web server. Its catalog includes the generated source
and the serving model.

## Install

```sh
brew install athvin/duckfleet/dbt-duckfleet   # dbt with the DuckFleet adapter
brew install athvin/duckfleet/duckfleet       # the DuckFleet CLI
```

`dbt-duckfleet` is the [athvin/dbt](https://github.com/athvin/dbt) fork of
dbt-core v2, with DuckFleet as a built-in adapter. Every install path gets the
same prebuilt `dbt`, with no compiling, Docker or Python. It installs a `dbt` command,
so unlink any other dbt first if you have one.

- macOS or Linux, Homebrew: `brew install athvin/duckfleet/dbt-duckfleet`
- macOS or Linux, one command (installs into `~/.local/bin` after checking the
  release checksums):
  `curl -LsSf https://github.com/athvin/dbt/releases/latest/download/dbt-installer.sh | sh`
- Rust users: `cargo binstall --git https://github.com/athvin/dbt dbt-sa-cli`

Linux builds need glibc 2.35 or newer (Ubuntu 22.04, Debian 12 or later).

Your operator gives you the gateway's HTTPS address and a named analyst token
with the demo policy. Set both in the shell where you run the demo.

```sh
export DUCKFLEET_URL=https://duckfleet.example.com
export DUCKFLEET_TOKEN=...      # your named analyst token
```

## Verify a fresh build and incremental replay

With Python 3, dbt-duckfleet, and the endpoint URL and analyst token in your
environment, run:

```sh
./verify
```

The command installs the dbt packages and builds the project in a fresh
`demo_verify_<id>` schema. It checks the rows in each model and seed, then advances
the event cutoff from 1,000,000 to 1,010,000 and checks the incremental fact again.
For each invocation it compares dbt's node statuses and requested resources with
the actual query history and waits for every isolated reservation to end. It
removes its own schema and saves the invocations, counts, elapsed time and any
differences under `target/verify/<schema>/verification.json`. A difference or a
default-scale run taking ten minutes or more exits nonzero.

The **Verify the demo on EKS** workflow runs nightly at 09:19 UTC and can be
dispatched on main before a release. Configure the repository secret
`DUCKFLEET_DEMO_ANALYST_TOKEN` with a named credential carrying the demo policy.
Renew it before expiration. The workflow uses the public demo HTTPS endpoint
by default. Set the repository variable `DUCKFLEET_DEMO_URL` to verify another
EKS endpoint reachable by the runner. To use an allowlisted egress address, set
`DUCKFLEET_DEMO_RUNNER` to the label of an ephemeral Linux x86_64 Actions
runner on that network. It needs the GitHub CLI, dbt's verified Linux binary
dependencies, and HTTPS access to GitHub and the gateway. The default runner
is `ubuntu-24.04`. The nightly run uses the default 30-million-row check. On manual dispatch, choose `contract` for freshness and serving contracts,
`scale-1`, `scale-10`, or `scale-100` for storage and runtime measurements at
30 million, 300 million, or 3 billion events, or `fanout` to verify 16 isolated
models and their teardown. Choose `trace-fanout` to run those models with client timing. Download the job’s `eks-demo-verification` artifact
for the selected run.

## Run it

```sh
dbt deps                    # dbt_utils, dbt_expectations: ordinary dbt packages
dbt build                   # plain dbt
./placement                 # measured placement of the last dbt invocation
dbt source freshness --select source:generated.raw_events
dbt docs generate --write-catalog --target-path target/docs
```

From there it's just dbt: `dbt run -s daily_revenue`, `dbt test`, `dbt debug`.
Put the two variables in a `.envrc` with [direnv](https://direnv.net) to skip the exports.

Run `./placement` to see every node from your last dbt invocation. The report reads
`duckfleet_system.model_runs` using the analyst token. On older gateways it groups
the available statement history. It requires Python 3 and the two connection
environment variables. `./placement 2h` reports executions in a time window.

The report shows CPU, container RAM and disk, statement count, wall seconds,
isolated pod wait, engine time, peak buffer memory versus the DuckDB limit,
spill bytes, inserted/updated/deleted rows, read/write bytes and status. Wall
time comes from the dbt artifact for the last run. A time window shows elapsed
time between the first and last retained statements. Node times can overlap.
`WAIT>ENGINE` means pod provisioning took longer than SQL execution.
`SPILL` means the engine recorded spilled bytes. `LOW-MEM` means observed peak
memory was below 25% of the DuckDB limit. Missing observations display as
`n/a`. The SQL status is followed by the dbt verdict when the artifact is
available. Totals show the two observed usage meters and their combined cost.

The 30-million-row Kubernetes build produced these three rows. The total covers
all 20 nodes. [Kubernetes run and complete report](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46269726278)

```text
NODE                               TIER      CPU  RAM  DISK  STMTS  WALL_s  WAIT_s  ENGINE_s  PEAK/LIMIT  SPILL  INSERT/UPDATE/DELETE  READ    WRITE   STATUS             FLAGS
model.duckfleet_demo.raw_events    isolated  2    8Gi  2Gi   5      15.784  6.618   5.349     32.8Mi/4Gi  0      30000000/0/0          0       444Mi   succeeded/success  WAIT>ENGINE,LOW-MEM
model.duckfleet_demo.fact_events   isolated  2    4Gi  2Gi   3      15.204  6.032   0.305     65.1Mi/2Gi  0      1000000/0/0           16.5Mi  14.8Mi  succeeded/success  WAIT>ENGINE,LOW-MEM
model.duckfleet_demo.customer_ltv  isolated  2    4Gi  2Gi   5      12.445  6.336   0.781     351Mi/2Gi   0      200/0/0               323Mi   7.82Ki  succeeded/success  WAIT>ENGINE,LOW-MEM
TOTAL  nodes=20  wall_s=152.945  wait_s=37.718  engine_s=10.551  observed_cost=$0.005592  engine_cost=$0.000631  reserved_cost=$0.004961
```

The same IDs work from the CLI:

```sh
duckfleet history --invocation-id "$(jq -r .metadata.invocation_id target/run_results.json)"
duckfleet profile <query-id>      # the engine profile of any one statement
```

The profile labels every session with `team: demo`, including dbt's catalog
queries. Mart models add `tier: transform`. To total engine milliseconds by
team for a completed run, execute this query against DuckFleet system SQL with
the UTC start, UTC end and dbt invocation ID as parameters.

```sql
SELECT tags ->> 'team' AS team, SUM(engine_elapsed_ms) AS engine_ms
FROM duckfleet_system.query_history
WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id = $3
GROUP BY tags ->> 'team'
ORDER BY engine_ms DESC;
```

An isolated model's first run on a cold cluster waits a minute or two while the
cluster provisions a node for it. That's the cost DuckFleet accepts in exchange
for not running a warehouse around the clock.

## Run sixteen independent models

With your analyst connection set, run `./fanout`. It builds the raw event
table and submits 16 independent shards with 16 dbt threads. Each shard
requests 3 CPUs, 4 GiB of memory and 2 GiB of disk. Together they request
48 CPUs against the 40-CPU er-dev quota, so later pods wait for capacity.
The default `dbt build` excludes the shards.

The command checks all channel counts and revenue totals against the source,
prints each node's observed pod wait, and waits for the gateway to confirm that
all invocation pods have terminated. The dbt artifact stays in `target`, so
`./placement` displays the same invocation afterwards. The verification details
are in `target/verified-fanout.json`. The earlier 16-model er-dev trial took
2 minutes 20 seconds. Timing depends on how much cluster capacity is warm.
[Recorded er-dev trial](https://github.com/athvin/duck-fleet/issues/261)

Choose `trace-fanout` in **Verify the demo on EKS** to measure how much of each
model's wall time its gateway history explains. The trial runs in a fresh
schema with the configured analyst token. It saves the client build identity
and `verified-fanout-summary.json` in the workflow artifact. For each of the 16
shards, `artifact_minus_server_ms` is the difference between dbt's elapsed time
and the observed pod wait plus statement intervals. Compare it with
`artifact_minus_all_observed_ms` to see how much time is still unexplained
after including client observations. The `gateway_clock_offset` bounds show how
far the gateway timestamps could shift and still place every matched shard
statement inside its client call. The report uses the original timestamps.
When zero lies outside those bounds, check clock alignment before interpreting
the cross-host intervals. A missing required client observation
fails the diagnostic and is listed under `missing` when the summary is available.

For the same measurement on a disposable cluster, choose `trace_fanout` in
**Verify the demo on Kubernetes**. Its artifact also includes the inputs to
`python3 ci/fanout_timing_report.py ARTIFACT_DIRECTORY`, so each model's
breakdown can be reproduced offline. Both trials verify the same experimental
dbt binary from its original Actions archive, which expires February 28, 2027.

The report counts the pod wait once and takes the union of the gateway statement
intervals. It then credits additional time observed at the dbt task boundaries
and in the client's open, query and close calls. Overlapping intervals receive
credit once. Each node includes the remaining gaps, missing observations and
the difference against dbt's own `execution_time`. The output includes both
verdicts, statement types, retry timing and requests that ended without a
session. Nodes can run concurrently.

## Scale the generated events

Set `demo_scale` to the integer 1, 10, or 100. The default is 1. The raw event key
range and the initial incremental fact grow together. The customer seed contains
the same 200 reference rows at every scale. A manually supplied `event_cutoff`
is always an absolute, exclusive event ID.

| Scale | Raw rows | Initial fact rows | Raw pod (CPU / memory / disk) | Key uniqueness pod | Order-line marts pods | Isolated grant ceiling (CPU / memory / disk) |
| ---: | ---: | ---: | --- | --- | --- | --- |
| 1 | 30,000,000 | 1,000,000 | 3 / 8Gi / 2Gi | 2 / 4Gi / 2Gi | 2 / 4Gi / 2Gi | 3 / 8Gi / 2Gi |
| 10 | 300,000,000 | 10,000,000 | 4 / 16Gi / 8Gi | 4 / 24Gi / 12Gi | 2 / 4Gi / 2Gi | 4 / 24Gi / 12Gi |
| 100 | 3,000,000,000 | 100,000,000 | 2 / 8Gi / 16Gi | 16 / 192Gi / 32Gi | 4 / 16Gi / 16Gi | 16 / 192Gi / 32Gi |

All scales also use the persistent `small` grant (1 CPU / 1Gi / 2Gi).
The order-line marts pods are for `order_line_facts` and `customer_order_metrics`. At 100 the
40 million order lines exhaust the default 2Gi disk.
At 100, `raw_events` writes its 3 billion rows in six statements of 500 million in one
session. Generation runs on one thread, so one statement would run up against the
gateway's 600-second limit, and more CPUs would not help.
At the two larger sizes, the fact key uniqueness test uses a 2 CPU / 8Gi / 8Gi
isolated pod. The supplied policy covers all three scales. An operator can use
the smaller grant shown above for an analyst running only that scale.

```sh
dbt build --vars '{demo_scale: 10}'
./verify --scale 10 --measure-storage
```

The verifier uses its own new schema, builds every enabled node, advances the
fact, and drops that schema after the checks. Its `verification.json` includes
the wall time for each build, the largest measured DuckDB buffer allocation
on each pod size, and the file count and bytes for the current DuckLake tables.
Storage includes data and delete files. Old snapshots can retain additional
objects after a drop until the operator's retention policy expires them.

### Measured sizes on file-backed DuckLake

| Raw events | Fresh build | Fact replay | Sampled peak client RSS, fresh | Peak spill files, fresh | Live files after replay | Ohio S3 equivalent per month |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 30,000,000 | 11.02 s | 0.29 s | 2.97 GiB | 0.00 GiB | 0.46 GiB | $0.011 |
| 300,000,000 | 75.63 s | 0.87 s | 3.84 GiB | 2.98 GiB | 4.67 GiB | $0.107 |
| 3,000,000,000 | 1,666.50 s | 15.34 s | 8.39 GiB | 50.64 GiB | 47.42 GiB | $1.091 |

Each fresh build passed all 40 nodes. The replay advanced the fact cutoff by
1% and reran its uniqueness test. Both times are dbt elapsed time. The two
smaller runs used an Apple M2 with a 4 GB DuckDB memory limit. The largest
used a hosted Windows runner with an 8 GiB limit. Client RSS includes dbt and
its children. RSS and spill files were sampled every half second. Storage
counts current data and delete files after replay. The S3 estimate applies the
Ohio rate below to those bytes for one month. [Results for each scale and reproduction](https://github.com/athvin/duck-fleet-demo-dbt/tree/7149907bbb6135f827ab8908bc2bc105a3e1a387/observations/scale100-native)

For a gateway comparison at 30 million events, a named analyst on disposable
Kubernetes ran the fresh build in 270.03 s and replay in 28.61 s. The largest
reported fresh DuckDB buffer allocation was 1.10 GiB. This run used a 2-CPU
raw model to fit the CI worker. The er-dev measurements follow.
[Gateway verification](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46699814802/artifacts/15518431908)

### Measured on er-dev

`./verify --scale N --measure-storage` ran against the public er-dev demo gateway
on 4 December 2026. The project was at this revision, the gateway at DuckFleet
`1afda608`, and the client was released dbt `duckfleet-v0.1.18` on an in-region
host. A named analyst used the supplied policy. Every run reported zero
differences.

| Raw events | Verifier total | Fresh build | Fact replay | Isolated pods used (CPU / memory / disk) | Largest DuckDB buffer | Live files after replay | Ohio S3 per month |
| ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 30,000,000 | 128.18 s | 91.46 s | 14.46 s | 2 / 2Gi / 2Gi, 2 / 4Gi / 2Gi, 3 / 8Gi / 2Gi | 1.07 GiB | 17 objects, 489,818,976 bytes (0.46 GiB) | $0.010 |
| 300,000,000 | 219.70 s | 170.43 s | 26.19 s | 2 / 2Gi / 2Gi, 2 / 4Gi / 2Gi, 2 / 8Gi / 8Gi, 4 / 16Gi / 8Gi, 4 / 24Gi / 12Gi | 8.26 GiB | 25 objects, 4,977,492,111 bytes (4.64 GiB) | $0.107 |
| 3,000,000,000 | 1,303.50 s | 1,230.88 s | 37.36 s | 2 / 2Gi / 2Gi, 2 / 4Gi / 2Gi, 2 / 8Gi / 8Gi, 2 / 8Gi / 16Gi, 4 / 16Gi / 16Gi, 16 / 192Gi / 32Gi | 83.76 GiB | 111 objects, 50,495,592,291 bytes (47.03 GiB) | $1.082 |

- **Persistent `small` worker:** every run also used it (1 / 1Gi / 2Gi).
- **Largest buffer:** the biggest DuckDB buffer allocation measured on any pod in the fresh build. At 3 billion it belongs to the 16-CPU key uniqueness test.
- **Cost:** the S3 column applies the Ohio rate below to the live bytes for one month. The largest run's current files therefore cost about **$1.08 a month** until they are dropped.
- **Wall times:** the fresh build at 3 billion includes `raw_events`, at 10 m 37 s for its six statements of about 105 s each. The verifier then dropped each schema.

[Verification records](observations/er-dev-scales)

To remove a build you ran manually, use `DROP SCHEMA "<your_dedicated_demo_schema>"
CASCADE` on the schema reserved for that run. In S3 Standard in Ohio, the first
50 TB cost $0.023 per GiB-month. Multiply the measured `live_file_bytes` by
`0.023 / 1073741824` for the current files' monthly storage charge. Include
retained files when estimating a bucket bill. [AWS Ohio price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-2/index.json)
and [S3 billing units](https://aws.amazon.com/s3/pricing/).

## Run it twice

The first build of `fact_events` reads the first 1,000,000 events. Advance the exclusive event ID cutoff to 1,010,000 to add 10,000 rows. The incremental query also revisits the last 1,000 keys. The model uses `event_id` as its unique key, and its uniqueness test runs with each build.

```sh
dbt build
./placement
dbt build --select fact_events --vars '{event_cutoff: 1010000}'
./placement
```

The default strategy is `merge`. To exercise `delete+insert`, rebuild the fact at the initial cutoff, then advance it. A full refresh replaces this model's rows with the slice selected by the cutoff.

```sh
dbt build --select fact_events --full-refresh --vars '{event_incremental_strategy: "delete+insert"}'
dbt build --select fact_events --vars '{event_cutoff: 1010000, event_incremental_strategy: "delete+insert"}'
```

In each placement report, the `fact_events` row gives engine time and the sum of captured read and write bytes for that invocation. `n/a` means no statement recorded that metric.

The first build snapshots each customer's region as of January 1, 2026. Advance
the source to its February 1 revision and rebuild the snapshot and serving view.

```sh
dbt build --select stg_customer_regions customer_regions customer_region_history --vars '{customer_region_revision: 2}'
```

Customers 1, 2 and 3 move from south, east and west to north, west and east,
respectively. The other 197 keep their open version. Repeating revision 2
leaves 203 versions for 200 customers. The view uses an inclusive start and
an exclusive end. For customer 1, this query returns south on January 31 and
north on February 1.

```sql
select dates.as_of, h.region
from (values (timestamp '2026-01-31'), (timestamp '2026-02-01')) dates(as_of)
join demo.customer_region_history h
  on h.customer_id = 1 and dates.as_of >= h.valid_from
 and (h.valid_to is null or dates.as_of < h.valid_to)
order by dates.as_of;
```

Use the schema from your dbt profile in place of `demo` if you changed it.


A [hosted Kind run](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46262211563) recorded the following totals for `fact_events`. The merge rerun read about 12% and wrote about 1.2% of the first build's bytes. Your totals can vary with the storage layout.

| Strategy and run | Rows in fact_events | Bytes read | Bytes written |
| --- | ---: | ---: | ---: |
| Initial build | 1,000,000 | 17,297,189 | 15,534,090 |
| Incremental merge | 1,010,000 | 2,111,279 | 188,693 |
| Full refresh | 1,000,000 | 17,297,189 | 15,534,090 |
| Incremental delete+insert | 1,010,000 | 2,111,279 | 177,817 |

## Operators: provisioning the namespace

This is done once, from a checkout of `athvin/duck-fleet`, by someone with
cluster admin. The `duckfleet-demo` namespace on our EKS cluster was
provisioned this way:

1. **Worker storage identity (AWS IAM).** Create an IAM role trusted by
   `pods.eks.amazonaws.com`, limited to namespace `duckfleet-demo`, service
   account `duckfleet-worker`, and the cluster ARN. Give it S3 access to
   `s3://<bucket>/duckfleet-demo/lake/*` only. Then create a Pod Identity
   association for `duckfleet-demo/duckfleet-worker`. The existing
   `duckfleet-dev-worker` role is the template.
2. **Ownership boundary.** Apply the namespace, the pod-create RBAC, the quota,
   the node pool, and the API egress:
   ```sh
   DUCKFLEET_CLUSTER=<cluster> DUCKFLEET_KUBE_CONTEXT=<admin ctx> \
   DUCKFLEET_NAMESPACE=duckfleet-demo bash scripts/aws/apply-boundary.sh
   ```
3. **Release.** Set `DEMO_CLUSTER` to the EKS cluster name and `DEMO_CONTEXT` to
   its cluster-admin kubeconfig context. Put the published image digests in `artifacts/aws/values.json`
   (`bash scripts/ops.sh aws-image-values` writes it from the ECR image indexes).
   Add `"lakePrefix": "duckfleet-demo/lake"`.

   If this is an existing release and the platform schema version will change,
   schedule a maintenance window. Stop any separately managed direct workers,
   then stop the demo gateways and workers. Wait for this command to succeed.
   PostgreSQL stays available for the migration.
   [Platform upgrade procedure](https://github.com/athvin/duck-fleet/blob/main/infra/README.md#platform-schema-and-maintenance)

   ```sh
   DUCKFLEET_KUBE_CONTEXT="$DEMO_CONTEXT" DUCKFLEET_NAMESPACE=duckfleet-demo \
     bash scripts/stop-compute.sh kube
   ```

   For every release, run the deployment helper. It applies the chart and
   waits for migration and rollout.

   ```sh
   DUCKFLEET_CLUSTER="$DEMO_CLUSTER" DUCKFLEET_KUBE_CONTEXT="$DEMO_CONTEXT" \
   DUCKFLEET_NAMESPACE=duckfleet-demo bash scripts/aws/deploy.sh
   ```
4. **Expose the HTTPS endpoint.** Request an ACM certificate for the hostname
   and publish its validation CNAME. Once ACM issues the certificate, repeat
   step 2 with `DUCKFLEET_EXPOSURE_HOST`, `DUCKFLEET_EXPOSURE_CERTIFICATE_ARN`
   and the access policy, then repeat step 3. For an internet-facing ALB,
   set `DUCKFLEET_EXPOSURE_ALLOWED_CIDRS` to the comma-separated public egress
   CIDRs approved for your analysts and dbt runners. An unrestricted demo
   requires explicit `DUCKFLEET_EXPOSURE_ALLOW_PUBLIC=true`. For VPN or peering
   clients, set `DUCKFLEET_EXPOSURE_SCHEME=internal` and use DNS reachable on
   that network. Switching an existing ALB's scheme requires a replacement and
   DNS cutover. [Operator access settings](https://github.com/athvin/duck-fleet/blob/main/infra/README.md#restrict-clients-reaching-the-alb)

   After rollout, inspect the ALB's HTTPS listener rule for the demo hostname.
   Confirm that it forwards exclusively to healthy gateway targets on port
   **8081**. Then have the DNS owner point the service CNAME at the ALB hostname
   shown in the Ingress. On Cloudflare, use **DNS only** for the validation and
   service CNAMEs.

   Step 3 runs its external check after rollout. If DNS was still proxied,
   run `bash scripts/aws/check-exposure.sh` with the same cluster, context and
   namespace once DNS resolves to the ALB. It verifies the ACM leaf certificate
   and a successful `HEAD /healthz` carrying `x-duckfleet-listener: public`.
   Check that an approved client can run `dbt build` with its named credential.
   When the access policy excludes a client range, also check that a client in
   that range cannot establish TLS.
5. **Issue an expiring user credential.** In a separate operator shell, use the
   `DUCKFLEET_URL` for the private connection to gateway port **8080** and set
   `OPERATOR_TOKEN` to its operator token. Create a credential for Alex that expires in 24 hours
   and apply the demo policy. [Operator connection](#operator-connection)
   ```sh
   credential=$(curl -fsS -H "Authorization: Bearer $OPERATOR_TOKEN" \
     -H 'Content-Type: application/json' "$DUCKFLEET_URL/v1/credentials" \
     -d '{"principal":"alex","expires_seconds":86400}')
   credential_id=$(printf '%s\n' "$credential" | jq -er '.credential_id')
   DUCKFLEET_TOKEN="$OPERATOR_TOKEN" duckfleet policy alex --file policy.json
   printf '%s\n' "$credential" | jq -er '.token'
   unset credential
   ```
   Give the printed user token to Alex through your private credential channel.
   Keep the credential ID for revocation. The policy grants the persistent
   `small` pool and isolated pods up to 16 CPU, 192Gi memory and 32Gi disk for the largest scale.

   To check expiry and last use, or to end access early, run these commands
   with the operator connection.
   ```sh
   DUCKFLEET_TOKEN="$OPERATOR_TOKEN" duckfleet credentials list
   DUCKFLEET_TOKEN="$OPERATOR_TOKEN" duckfleet credentials revoke "$credential_id"
   ```
6. **Stop paying when idle.** This scales the gateway, workers, and PostgreSQL
   to zero and keeps the data:
   ```sh
   DUCKFLEET_CLUSTER=<cluster> DUCKFLEET_KUBE_CONTEXT=<admin ctx> \
   DUCKFLEET_NAMESPACE=duckfleet-demo bash scripts/aws/suspend.sh
   ```
   Re-run step 3 to bring it back.

The er-dev boundary supports isolated pods up to 30 CPU and 240Gi when its
dedicated node pool and quota have been applied. A separately provisioned demo
namespace needs a node pool and quota that can fit the selected scale.
[DuckFleet AWS sizing](https://github.com/athvin/duck-fleet/blob/main/infra/README.md)

### Operator connection

For a private gateway, an operator can run `./connect` from the **demo project**
checkout. It reads the namespace's operator secret and forwards a local port to
the private gateway listener. It requires kubectl, a cluster context with those
permissions and, on EKS, valid credentials for that context.

```sh
cp .env.example .env        # once; set DUCKFLEET_KUBE_CONTEXT
./connect
source .duckfleet/env       # sets the private DUCKFLEET_URL and DUCKFLEET_TOKEN
OPERATOR_TOKEN=$DUCKFLEET_TOKEN
```

`./connect status` shows whether you're connected, and `./connect stop` ends the
port-forward. If it drops (after a laptop sleep or a gateway restart), run
`./connect` again. To watch the pods come and go during a build:

```sh
kubectl --context <ctx> -n duckfleet-demo get pods -w
```
