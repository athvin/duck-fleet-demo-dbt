"""Verify generated-source freshness, the serving contract and the exported docs."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile


def verify(env):
    def checked(*arguments):
        command = ["dbt", "--profiles-dir", ".", *arguments]
        result = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        print(result.stdout, flush=True)
        assert result.returncode == 0 and "[warn]" not in result.stdout.lower(), result.stdout

    source = "source.duckfleet_demo.generated.raw_events"
    output = Path("target/source-check")
    checked("source", "freshness", "--select", "source:generated.raw_events", "--target-path", str(output))
    entries = json.loads((output / "sources.json").read_text())["results"]
    assert len(entries) == 1 and entries[0]["unique_id"] == source and entries[0]["status"].lower() == "pass", entries

    docs = Path("target/docs")
    checked("docs", "generate", "--write-catalog", "--target-path", str(docs))
    catalog = json.loads((docs / "catalog.json").read_text())
    serving = "model.duckfleet_demo.top_customers"
    assert source in catalog["sources"] and serving in catalog["nodes"] and not catalog["errors"], list(catalog)
    assert (docs / "index.html").stat().st_size and (docs / "info_schema/v1/dbt.models.parquet").stat().st_size

    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copytree("models", project / "models")
        shutil.copy2("dbt_project.yml", project / "dbt_project.yml")
        for entry in ["packages.yml", "package-lock.yml", "dbt_packages", "seeds", "tests", "macros", "snapshots"]:
            (project / entry).symlink_to(Path(entry).resolve())
        schema = project / "models/schema.yml"
        valid = schema.read_text()
        declaration = "name: lifetime_value, data_type: 'decimal(38,2)'"
        assert valid.count(declaration) == 1
        schema.write_text(valid.replace(declaration, "name: lifetime_value, data_type: date"))
        wrong = subprocess.run(["dbt", "--profiles-dir", str(Path.cwd()), "build", "--project-dir", str(project), "--select", "top_customers"],
                               env=env, cwd=project, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert wrong.returncode and "enforced contract that failed" in wrong.stdout and "lifetime_value" in wrong.stdout, wrong.stdout
    report = {"source": source, "freshness": entries[0]["status"], "loaded_at": entries[0]["max_loaded_at"],
              "contract": serving, "rejected_type": "date", "docs_index": str(docs / "index.html")}
    Path("target/verified-contract.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)
