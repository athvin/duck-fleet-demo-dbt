"""Measure the original dbt event-key test on stored keys in a disposable Kind gateway."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import uuid

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ci"))
from gateway import history
from verify_demo import analyst

GIB = 2**30
TEST = "raw_event_ids_are_unique"
OUTPUT = ROOT / "target" / "capacity-study"


@contextmanager
def trial_project():
    with tempfile.TemporaryDirectory(prefix="df-key-project-") as tmp:
        project = Path(tmp)
        for name in ("profiles.yml", "packages.yml", "package-lock.yml", "dbt_project.yml"):
            shutil.copy2(ROOT / name, project / name)
        for name in ("models", "macros", "tests", "seeds", "snapshots"):
            shutil.copytree(ROOT / name, project / name)
        shutil.copy2(Path(__file__).with_name("fill_capacity_keys.sql"), project / "macros")
        yield project


def dbt(project, env, target, *args, check=True):
    command = ["dbt", "--profiles-dir", ".", *args, "--target-path", str(target)]
    result = subprocess.run(command, cwd=project, env=env, capture_output=True, text=True)
    print(result.stdout, result.stderr, flush=True)
    if check:
        result.check_returncode()
    return result


def row(project, env, target, sql):
    output = dbt(project, env, target, "show", "--inline", sql, "--output", "json")
    rows = [json.loads(line)[0] for line in output.stdout.splitlines() if line.startswith("[{")]
    assert len(rows) == 1, rows
    return {k: int(v) for k, v in rows[0].items()}


def measure(project, env, mode, scale):
    target = OUTPUT / f"{scale}-{mode}"
    path = project / "models/schema.yml"
    schema = yaml.safe_load((ROOT / "models/schema.yml").read_text())
    raw, = [model for model in schema["models"] if model["name"] == "raw_events"]
    test, = raw["columns"][0]["data_tests"]
    config = test["unique"]
    assert config["name"] == TEST
    placement = {"tags": {"team": "demo"}}
    if mode == "isolated":
        placement.update(cpu=2, memory="8Gi", disk="8Gi")
    config["config"]["meta"]["platform"] = placement
    path.write_text(yaml.safe_dump(schema, sort_keys=False))
    ran = dbt(project, env, target, "test", "--select", TEST, "--vars",
              json.dumps({"demo_scale": scale}), "--threads", "1", check=False)
    artifact = json.loads((target / "run_results.json").read_text())
    result, = artifact["results"]
    inv = artifact["metadata"]["invocation_id"]
    token = env["DUCKFLEET_TOKEN"]
    rows = [r for r in history(token, inv) if r["model_id"] == result["unique_id"]]
    assert rows and all(r["selected_mode"] == mode for r in rows), rows
    expected = (1, GIB, 2 * GIB) if mode == "persistent" else (2, 8 * GIB, 8 * GIB)
    assert all(tuple(int(r[k]) for k in ("selected_cpu","selected_memory_bytes","selected_disk_bytes")) == expected for r in rows)
    errors = [r for r in rows if r.get("failure_kind")]
    if result["status"] == "pass":
        assert ran.returncode == 0 and result["failures"] == 0 and not errors
    else:
        assert result["status"] == "error" and ran.returncode != 0 and len(errors) == 1, result
        assert errors[0]["failure_kind"] in {"out_of_memory", "out_of_temp_disk"}, errors
    # Check the actual compiled predicate against the complete query of the released Kind run.
    sql = " ".join(result["compiled_code"].split())
    expected_sql = ('select event_id as unique_field, count(*) as n_records from "lake"."'
                    + env["DUCKFLEET_SCHEMA"] + '"."raw_events" where event_id is not null group by event_id having count(*) > 1')
    assert sql == expected_sql, sql
    columns = ("query_id", "worker_id", "selected_mode", "selected_cpu", "selected_memory_bytes",
               "selected_disk_bytes", "statement_type", "status", "failure_kind", "engine_elapsed_ms")
    return {"invocation": inv, "status":result["status"], "failures":result["failures"],
            "seconds":result["execution_time"], "compiled_sql_sha256":hashlib.sha256(sql.encode()).hexdigest(),
            "history":[{k:r.get(k) for k in columns} for r in rows]}


def main():
    OUTPUT.mkdir(parents=True, exist_ok=False)
    report = {"demo_source":"34ffc0a5fa6564a0d87691d347c4d1b7d8f12ce9", "input":"physical event_id BIGINT column",
              "cases":{}}
    def save():
        (OUTPUT / "evidence.json").write_text(json.dumps(report, indent=2) + "\n")

    with trial_project() as project, analyst() as token:
        schema = "demo_verify_" + uuid.uuid4().hex
        env = {**os.environ, "DUCKFLEET_TOKEN":token, "DUCKFLEET_SCHEMA":schema}
        subprocess.run(["dbt", "--profiles-dir", ".", "deps"], cwd=project, env=env, check=True)
        try:
            start = 0
            for scale in (1, 10, 100):
                dbt(project, env, OUTPUT / f"fill-{scale}", "run-operation", "fill_capacity_keys",
                    "--args", json.dumps({"first_chunk":start, "end_chunk":scale}))
                start = scale
                storage = row(project, env, OUTPUT / f"storage-{scale}",
                              f"""select (select count(*) from "lake"."{schema}".raw_events) as stored_keys,
                              count(*) as files, sum(data_file_size_bytes) as bytes
                              from ducklake_list_files('lake', 'raw_events', schema=>'{schema}')""")
                assert storage["stored_keys"]==scale*30_000_000 and storage["files"]>0 and storage["bytes"]>0, storage
                case = report["cases"][str(scale)] = {"storage":storage}
                save()
                case["persistent"] = measure(project, env, "persistent", scale)
                save()
                if scale == 10:
                    case["isolated"] = measure(project, env, "isolated", scale)
                    assert case["isolated"]["status"] == "pass"
                    assert case["isolated"]["compiled_sql_sha256"] == case["persistent"]["compiled_sql_sha256"]
                    save()
        finally:
            dbt(project, env, OUTPUT / "cleanup", "run-operation", "cleanup_verification",
                "--args", json.dumps({"schema":schema}))
            remaining = row(project, env, OUTPUT / "catalog", f"""select count(*) as schemas
                             from information_schema.schemata where catalog_name='lake' and schema_name='{schema}'""")
            assert remaining["schemas"] == 0, remaining
            report["schema_removed"] = True
            save()


if __name__ == "__main__":
    main()
