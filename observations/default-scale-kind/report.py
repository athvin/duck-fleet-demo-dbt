"""Summarize the registered default-scale comparison from the two downloaded artifacts."""
import json, math, statistics, sys
from pathlib import Path

root=Path(sys.argv[1])
revisions={"A":"b04b45649bcdedeb6f36c51e288100f37c8e8dfa","B":"7dd390c3971847503dc05858ab54d9ef33194dea"}
all_invocations=set()
all_schemas=set()
checksums={}
observations=[]
pairs=[]
row_control={}
for order in ("ABBA","BAAB"):
    host=root/f"default-scale-{order}"
    checksums[order]=(host/"dbt.sha256").read_text().split()[0]
    obs=[]
    for i,arm in enumerate(order):
        location=host/f"{i}-{arm}"
        assert (location/"revision").read_text().strip()==revisions[arm]
        verify=json.loads((location/"verification.json").read_text())
        assert not verify["differences"] and verify["schema"] not in all_schemas
        all_schemas.add(verify["schema"])
        row={"order":order,"arm":arm,"position":i+1,"verifier_s":verify["elapsed_seconds"]}
        for phase,num in (("fresh",22),("incremental",2)):
            artifact=json.loads((location/f"{phase}.json").read_text())
            build=verify["builds"][phase]
            inv=artifact["metadata"]["invocation_id"]
            assert inv==build["invocation"] and inv not in all_invocations
            all_invocations.add(inv)
            assert len(artifact["results"])==build["node_count"]==num and all(t["status"] in ("success","pass") for t in artifact["results"])
            assert build["row_counts"]["raw_events"]==30_000_000
            assert build["row_counts"]["fact_events"]==(1_000_000 if phase=="fresh" else 1_010_000)
            assert build["row_counts"]==row_control.setdefault(phase,build["row_counts"])
            assert len(set(build["pods"]))==(6 if phase=="fresh" else 1)
            value=artifact["elapsed_time"]
            assert value>0
            row[phase+"_s"]=value
        observations.append(row)
        obs.append(row)
    for j in (0,2):
        a,b=sorted(obs[j:j+2],key=lambda o:o["arm"])
        ratio={f:b[f]/a[f] for f in ("fresh_s","incremental_s","verifier_s")}
        pairs.append({"order":order,"sequence":order[j:j+2],"ratio":ratio,"A":a,"B":b})
scores={}
for order in ("ABBA","BAAB","pooled"):
    sample=[p for p in pairs if order=="pooled" or p["order"]==order]
    scores[order]={f:statistics.geometric_mean([p["ratio"][f] for p in sample]) for f in ("fresh_s","incremental_s","verifier_s")}
result={"dbt_sha256":checksums,"observations":observations,"pairs":pairs,"geometric_mean_B_over_A":scores,
        "all_fresh_means_within_registered_margin":all(.95<=s["fresh_s"]<=1.05 for s in scores.values())}
print(json.dumps(result,indent=2))
