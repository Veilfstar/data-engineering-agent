import pytest

from platform_app.lever import ROOT, SOURCE, SOURCE_HASH, build_warehouse, sha256
import json


@pytest.mark.skipif(not SOURCE.is_file(), reason="Official Lever Quickstart dataset is required")
def test_official_source_preserved_and_duplicate_codes_block_publish(tmp_path):
    destination = tmp_path / "lever.duckdb"
    report = build_warehouse(destination, tmp_path / "report.json")

    assert sha256(SOURCE) == SOURCE_HASH
    assert report["row_count"] == 146
    assert report["rerun_differences"] == 0
    assert len(report["lineage"]) == 6
    assert {check["id"]: check["violations"] for check in report["quality"] if check["violations"]} == {
        "stg_lever__requisition.requisition_code.unique": 2
    }
    assert report["status"] == "FAILED"
    assert not destination.exists()


@pytest.mark.skipif(not SOURCE.is_file(), reason="Official Lever Quickstart dataset is required")
def test_proposed_codes_pass_checks_without_becoming_release_eligible(tmp_path):
    destination = tmp_path / "candidate/lever.duckdb"
    report = build_warehouse(
        destination, destination.with_suffix(".json"),
        proposal=ROOT / "projects/recruitment/corrections.proposed.json",
    )
    assert report["status"] == "PASSED"
    assert report["row_count"] == 146
    assert report["duplicate_requisition_codes"] == []
    assert report["release_eligible"] is False
    assert destination.exists()
    assert sha256(SOURCE) == SOURCE_HASH


@pytest.mark.skipif(not SOURCE.is_file(), reason="Official Lever Quickstart dataset is required")
def test_only_exact_reviewed_proposal_can_be_used_as_a_release_input(tmp_path):
    proposal = ROOT / "projects/recruitment/corrections.proposed.json"
    approval = tmp_path / "approval.json"
    approval.write_text(json.dumps({
        "decision": "APPROVED", "approver": "test-operator", "proposal_sha256": "a" * 64,
    }), encoding="utf-8")
    destination = tmp_path / "lever.duckdb"
    with pytest.raises(ValueError, match="exact"):
        build_warehouse(destination, tmp_path / "report.json", proposal=proposal, approval=approval)
    assert not destination.exists()
