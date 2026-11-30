# Matched default-scale trial

A is the original 22-node demo immediately before the scale setting. B is the commit that introduced it. Two independent disposable Kind hosts ran four builds apiece, in ABBA and BAAB order. Every arm used a fresh analyst schema, one dbt thread, a 2-CPU raw generator, the same dbt executable and no optional storage measurements. The fixture checked default counts, placements, six fresh-build pods, one replay pod, final states and successful cleanup. All eight fresh builds and incremental replays passed.

| Scale change / control | ABBA host | BAAB host | Four pairs |
| --- | ---: | ---: | ---: |
| Fresh dbt artifact elapsed time | −2.67% | +2.21% | −0.26% |
| Incremental dbt artifact elapsed time | +1.58% | −3.24% | −0.86% |
| Complete verifier elapsed time | −1.49% | −0.33% | −0.91% |

The fresh-build host averages and pooled average met the registered ±5% tolerance. Percentages use the geometric mean of the within-pair B/A ratios. This measures the original scale feature on these two hosts. The full EKS runs at scales 1, 10 and 100 are tracked separately. [Registered comparison](https://github.com/athvin/duck-fleet/issues/258#issuecomment-7291135742) · [Hosted run](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46507547098)

To recalculate the report from both original artifact directories, run

```sh
gh run download 46507547098 --repo athvin/duck-fleet-demo-dbt --dir paired
python3 observations/default-scale-kind/report.py paired
```
