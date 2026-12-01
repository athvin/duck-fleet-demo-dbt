# When the event-key test outgrows the persistent pool

The released DuckFleet dbt client ran the project's `raw_event_ids_are_unique`
test against a physical DuckLake table containing its one referenced column,
`event_id BIGINT`. The fixture appended the same sequential keys as the demo,
in chunks of 30 million. A named analyst used a disposable Kubernetes gateway
and the checked-in demo policy. The four invocations compiled to the same SQL.
The trial changed only the placement of the test between arms.

| Stored keys | Live data files / bytes | One persistent CPU, 1 GiB memory, 2 GiB disk | Two isolated CPUs, 8 GiB memory, 8 GiB disk |
| ---: | ---: | --- | --- |
| 30,000,000 | 1 / 120,094,520 | Passed in 6.76 s | Unmeasured |
| 300,000,000 | 10 / 1,200,987,270 | `out_of_temp_disk` in 10.82 s | Passed in 29.53 s |
| 3,000,000,000 | 100 / 12,009,869,394 | `out_of_temp_disk` in 14.45 s | Unmeasured |

Times are dbt's durations for the test node, including its session work. Query
history identified the persistent worker as `small`, classified both failures
as temporary disk exhaustion and recorded the successful isolated worker.
The cluster reported zero remaining isolated pods, the schema was removed and
the disposable cluster was deleted. The file sizes here measure only event
keys. The complete three-billion-event project used 47.425 GiB of live files
after replay on native DuckLake.

[Per-invocation results and query IDs](evidence.json) · [Workflow and dbt artifacts](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46728006054/artifacts/15530269370) · [Complete native builds at all three scales](https://github.com/athvin/duck-fleet-demo-dbt/tree/7149907bbb6135f827ab8908bc2bc105a3e1a387/observations/scale100-native)
