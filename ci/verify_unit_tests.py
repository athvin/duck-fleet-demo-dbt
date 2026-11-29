"""Time both mart unit tests and verify dbt's diff for a deliberately wrong expectation."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def verify(env, tests):
    args = ["dbt", "--profiles-dir", str(Path.cwd()), "build", "--select", "test_type:unit"]
    target = Path("target/unit-check")
    start = time.monotonic()
    subprocess.run([*args, "--target-path", str(target)], env=env, check=True)
    elapsed = time.monotonic() - start
    results = json.loads((target / "run_results.json").read_text())["results"]
    assert {r["unique_id"]: r["status"] for r in results} == {node: "pass" for node in tests}, results
    assert elapsed < 15, f"two unit tests took {elapsed:.2f}s"

    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copytree("models", project / "models")
        shutil.copy2("dbt_project.yml", project / "dbt_project.yml")
        for entry in ["packages.yml", "package-lock.yml", "dbt_packages", "seeds", "tests", "macros", "snapshots"]:
            (project / entry).symlink_to(Path(entry).resolve())
        fixture = project / "models/unit_tests.yml"
        correct = fixture.read_text()
        assert correct.count("orders: 2, revenue: 3.75") == 1
        fixture.write_text(correct.replace("orders: 2, revenue: 3.75", "orders: 2, revenue: 9.99"))
        wrong = subprocess.run([*args, "--project-dir", str(project)], cwd=project, env=env, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT)
        assert wrong.returncode and "9.99 -> 3.75" in wrong.stdout and "differ" in wrong.stdout, wrong.stdout
    return {"nodes": sorted(tests), "wall_seconds": round(elapsed, 3), "wrong_expectation": "9.99 -> 3.75"}
