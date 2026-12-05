"""Collect verifiable evidence for the manual's scoped Retail development case."""

import argparse
from ast import literal_eval
import json
from pathlib import Path

from platform_app.lever import ROOT, sha256
from platform_app.retail import (
    DEVELOPMENT_MODEL, PROJECTION_CHECK, PROJECTION_MODEL, RETAIL_SOURCE_SHA, WAREHOUSE_SOURCE, pinned_source,
)

TASK_ARTIFACTS = {
    "requirement": ("requirement.json",),
    "catalog": ("retail_catalog.json",),
    "explore": ("explore_report.json",),
    "semantic": ("semantic.json",),
    "model": ("model_candidate.sql",),
    "dbt": ("dbt_report.json", "dbt_quality.json", "manifest.json", "run_results.json",
            f"{PROJECTION_MODEL}.sql"),
}


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def checked_artifacts(revision, runs):
    artifacts = {}
    for task, names in TASK_ARTIFACTS.items():
        attempts = [
            (path, load(path)) for path in (revision / task).glob("*/manifest.json")
        ]
        passed = [(path, attempt) for path, attempt in attempts if attempt.get("status") == "SUCCESS"]
        if len(passed) != 1:
            raise ValueError(f"Expected one successful {task} attempt in the selected workflow revision")
        manifest_path, attempt = passed[0]
        if attempt.get("source_schema_version") != RETAIL_SOURCE_SHA:
            raise ValueError(f"Wrong Retail source version in {task} attempt")
        records = {row["logical_name"]: row for row in attempt["files"]}
        for name in names:
            record = records[name]
            path = (runs / record["relative_path"]).resolve()
            if path != (manifest_path.parent / "output" / name).resolve() or sha256(path) != record["sha256"]:
                raise ValueError(f"Failed Retail artifact integrity check for {name}")
            artifacts[name] = path
    return artifacts


def integration_evidence(revision, rest_evidence, dbt_evidence, *, runs=ROOT / "workspaces/runs",
                         require_same_projection=False):
    revision = revision.resolve()
    if revision.parent.parent != runs.resolve():
        raise ValueError("Select a workflow revision within workspaces/runs")
    pinned_source()
    artifacts = checked_artifacts(revision, runs)
    dbt = load(artifacts["dbt_report.json"])
    quality = load(artifacts["dbt_quality.json"])
    manifest = load(artifacts["manifest.json"])
    outcomes = load(artifacts["run_results.json"])["results"]
    requirement = load(artifacts["requirement.json"])
    explore = load(artifacts["explore_report.json"])
    semantic = load(artifacts["semantic.json"])
    projection = dbt["candidate_projection"]
    model_id = f"model.retail_dw_master.{PROJECTION_MODEL}"
    check_id = f"test.retail_dw_master.{PROJECTION_CHECK}"
    parents = manifest["nodes"][model_id]["depends_on"]["nodes"]
    source_id = "source.retail_dw_master.wms.WAREHOUSES"
    results = {row["unique_id"]: row["status"] for row in outcomes}
    if (requirement["project"] != "retail" or requirement["mode"] != "candidate"
            or explore["asset"] != WAREHOUSE_SOURCE or explore["rows"] != dbt["rows"]
            or semantic["source_sha256"] != RETAIL_SOURCE_SHA
            or semantic["total"] != [{"source_warehouse_count": dbt["rows"]}]
            or dbt["snapshot_sha256"] != RETAIL_SOURCE_SHA
            or projection["source_sql_sha256"] != sha256(artifacts["model_candidate.sql"])
            or projection["sql_sha256"] != sha256(artifacts[f"{PROJECTION_MODEL}.sql"])
            or projection["dbt_test"] != check_id or parents != [source_id]
            or results.get(model_id) != "success" or results.get(check_id) != "pass"
            or quality["issues"] or quality["release_gate_error"] is not None):
        raise ValueError("Retail workflow evidence does not show a verified WMS development case")

    job, scheduled = load(rest_evidence), load(dbt_evidence)
    if (job["dag"] != "retail_candidate_validation" or job["state"] != "SUCCESS" or not job["run_id"]
            or job["tasks"] != [{"id": "validate", "state": "success"}]
            or scheduled["snapshot_sha256"] != RETAIL_SOURCE_SHA or scheduled["rows"] != dbt["rows"]
            or not scheduled["asset"].endswith(f'."{DEVELOPMENT_MODEL}"')
            or not scheduled["results"] or any(row["status"] not in {"success", "pass"} for row in scheduled["results"])):
        raise ValueError("Retail Airflow evidence does not show the pinned warehouse case")
    airflow_evidence = "independent native Airflow replay of the same WMS case"
    if "xcom_return" in job:
        returned = job["xcom_return"]
        if isinstance(returned, str):
            returned = literal_eval(returned)
        if (returned["asset"] != scheduled["asset"] or returned["rows"] != scheduled["rows"]
                or job.get("native_report_sha256") != sha256(dbt_evidence)):
            raise ValueError("Retail Airflow report does not match the recorded online run")
        airflow_evidence = "native report from this Airflow run"
    scheduled_projection = scheduled.get("candidate_projection")
    if require_same_projection and not scheduled_projection:
        raise ValueError("This acceptance requires Airflow to execute the verified workflow SQL")
    if scheduled_projection is not None:
        if (not job.get("xcom_return") or scheduled_projection != projection
                or returned.get("projection_sql_sha256") != projection["sql_sha256"]
                or returned.get("projection_artifact") != scheduled.get("scheduled_projection_artifact")):
            raise ValueError("Airflow did not reconcile the same workflow SQL")
        airflow_evidence = "same verified projection executed by Airflow"

    return {
        "scope": "S6 Retail development case 10.4",
        "status": "PASSED",
        "release_eligible": False,
        "snapshot_sha256": RETAIL_SOURCE_SHA,
        "workflow": revision.parent.name,
        "revision": revision.name,
        "source": WAREHOUSE_SOURCE,
        "rows": dbt["rows"],
        "dbt_statuses": quality["statuses"],
        "lineage": {model_id: parents},
        "airflow": {"api_run_id": job["run_id"], "state": job["state"],
                    "dbt_evidence": airflow_evidence,
                    "projection_sql_sha256": scheduled_projection["sql_sha256"] if scheduled_projection else None},
        "inputs": {str(path.relative_to(ROOT)): sha256(path)
                   for path in [*artifacts.values(), rest_evidence.resolve(), dbt_evidence.resolve()]},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True, type=Path)
    parser.add_argument("--airflow-rest", required=True, type=Path)
    parser.add_argument("--airflow-dbt", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--require-same-projection", action="store_true")
    args = parser.parse_args()
    evidence = integration_evidence(args.revision, args.airflow_rest, args.airflow_dbt,
                                    require_same_projection=args.require_same_projection)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x", encoding="utf-8") as stream:
        json.dump(evidence, stream, ensure_ascii=False, indent=2)
    print(args.out.resolve())


if __name__ == "__main__":
    main()
