"""Execute a hash-bound Lever deployment from an immutable release bundle."""

import json
from pathlib import Path
from uuid import UUID

from platform_app import lever

DAILY_DAG_ID = "lever_daily_release"
REQUISITION = "requisition"
FULL_LAYERS = "full_layers"
RELEASE_MODES = {"validated": REQUISITION, "expanded_validated": FULL_LAYERS}


def verify_opportunity_approval(record, pipeline_sha256):
    if not isinstance(record, dict) or (
        record.get("decision") != "APPROVED" or not isinstance(record.get("approver"), str)
        or not record["approver"].strip()
        or record.get("source_sha256") != lever.SOURCE_HASH
        or record.get("pipeline_sha256") != pipeline_sha256
    ):
        raise ValueError("Opportunity grain requires approval of the exact compiled pipeline and source snapshot")


def bundle_for(mount, release_id):
    return mount / UUID(str(release_id)).hex


def verified_bundle(mount, release_id):
    bundle = bundle_for(mount, release_id)
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    if manifest["id"] != UUID(str(release_id)).hex or manifest["runner_sha256"] != lever.sha256(Path(lever.__file__)):
        raise ValueError("Release requires the exact approved runner")
    if manifest.get("dag_id", DAILY_DAG_ID) != DAILY_DAG_ID:
        raise ValueError("Release is bound to another Airflow DAG")
    expected = {"pipeline.sql", "data_contract.yaml"}
    profile = manifest.get("validation_profile", REQUISITION)
    if profile not in RELEASE_MODES.values():
        raise ValueError("Release manifest contains an unknown validation profile")
    if profile == FULL_LAYERS:
        expected.add("opportunity_approval.json")
        if not manifest["has_corrections"]:
            raise ValueError("Full-layer release requires approved requisition corrections")
    if manifest["has_corrections"]:
        expected.update({"corrections.json", "correction_approval.json"})
    if set(manifest["files"]) != expected:
        raise ValueError("Release manifest has an invalid file list")
    for name, digest in manifest["files"].items():
        path = bundle / name
        if not path.is_file() or path.is_symlink() or lever.sha256(path) != digest:
            raise ValueError(f"Release asset failed integrity checks: {name}")
    if profile == FULL_LAYERS:
        record = json.loads((bundle / "opportunity_approval.json").read_text(encoding="utf-8"))
        verify_opportunity_approval(record, manifest["files"]["pipeline.sql"])
    return bundle, manifest


def execute_release(mount, release_id, output):
    bundle, manifest = verified_bundle(mount, release_id)
    options = {}
    if manifest["has_corrections"]:
        options = {"proposal": bundle / "corrections.json", "approval": bundle / "correction_approval.json"}
    report = lever.build_warehouse(
        output / "lever.duckdb", output / "quality_report.json",
        sql_path=bundle / "pipeline.sql", contract_path=bundle / "data_contract.yaml",
        verify_expansion=manifest.get("validation_profile") == FULL_LAYERS, **options,
    )
    if report["status"] != "PASSED" or not report["release_eligible"]:
        raise RuntimeError("The scheduled build failed the release quality gate")
    return {"release_id": manifest["id"], "rows": report["row_count"], "quality_checks": len(report["quality"]),
            "validation_profile": manifest.get("validation_profile", REQUISITION)}
