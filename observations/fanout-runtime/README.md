# Per-model timing for the sixteen-shard fan-out

Both captures ran the published demo on disposable Kubernetes with sixteen independent 3-CPU shards, one compatible worker slot and a 30-million-row input. Each directory contains the intervals and identifiers needed to rebuild its report. The stored dbt results retain only matching IDs, timings and verdicts. The model histories omit principal IDs. The provenance files record the original capture hashes from GitHub Actions.

| Run | dbt process | Requests joined | Source differences | Isolated pods remaining | Uncovered model time, min / median / max |
| --- | ---: | ---: | ---: | ---: | --- |
| 46507028047 | 387.55 s | 80 | 0 | 0 | 3.9 / 6.8 / 11.9 ms |
| 46509707747 | 477.85 s | 80 | 0 | 0 | 4.7 / 14.6 / 43.6 ms |

On both hosts the report credits each successful provisioning interval once and counts only the union of the remaining gateway, task and client intervals. Wall times for concurrently running models overlap. Each capture contains 16 CTAS statements, 32 transaction controls and 32 other DDL statements. All 16 model verdicts match the dbt result on each host.

The first capture retains two failed session-open requests as well as the successful retries. Its original offline check counted the failed requests as workers and stopped. The second capture completed the corrected workflow. The earlier trial that omitted dispatch events is documented with the results. [Original investigation and all first-cohort rows](https://github.com/athvin/duck-fleet/issues/243#issuecomment-7291464592) · [First capture](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46507028047) · [Integrated repeat](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46509707747)

From this revision run the offline report with the selected directory.

```sh
python3 ci/fanout_timing_report.py observations/fanout-runtime/46509707747
```
