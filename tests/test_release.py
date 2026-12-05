import json
from uuid import uuid4

import pytest

from platform_app import lever, releases
from platform_app.lever_release import execute_release, verified_bundle, verify_opportunity_approval
from platform_app.serving import projection


def test_full_release_approval_is_bound_to_pipeline_and_source():
    approval = {"decision": "APPROVED", "approver": "fixture",
                "source_sha256": lever.SOURCE_HASH, "pipeline_sha256": "expected"}
    verify_opportunity_approval(approval, "expected")
    with pytest.raises(ValueError, match="exact compiled pipeline"):
        verify_opportunity_approval(approval, "changed")
    with pytest.raises(ValueError, match="source snapshot"):
        verify_opportunity_approval({**approval, "source_sha256": "changed"}, "expected")


@pytest.mark.skipif(not lever.SOURCE.is_file(), reason="Official Lever Quickstart dataset is required")
def test_release_uses_exact_approved_bundle(monkeypatch, tmp_path):
    monkeypatch.setattr(releases, "RELEASES", tmp_path / "bundles")
    approval = tmp_path / "correction_approval.json"
    approval.write_text(json.dumps({
        "decision": "APPROVED", "approver": "test-only",
        "proposal_sha256": lever.sha256(lever.CORRECTIONS),
    }), encoding="utf-8")
    report_path = tmp_path / "build.json"
    report = lever.build_warehouse(
        tmp_path / "build.duckdb", report_path, proposal=lever.CORRECTIONS, approval=approval,
    )
    files = {"pipeline.sql": lever.SQL, "data_contract.yaml": lever.DATA_CONTRACT}
    release = uuid4()
    with pytest.raises(ValueError, match="发布门禁"):
        releases.stage(release, files, report | {"release_eligible": False}, lever.sha256(report_path))
    releases.stage(release, files, report, lever.sha256(report_path))
    assert not (releases.RELEASES / "active").exists()
    releases.set_active(release)
    assert (releases.RELEASES / "active").read_text(encoding="ascii") == release.hex
    scheduled = tmp_path / "scheduled"
    assert execute_release(releases.RELEASES, release, scheduled)["rows"] == 146
    assert len(projection(scheduled / "lever.duckdb", scheduled / "quality_report.json", release=True)) == 146
    with pytest.raises(ValueError, match="quality gate"):
        projection(scheduled / "lever.duckdb", scheduled / "quality_report.json", release=False)
    pipeline = releases.RELEASES / release.hex / "pipeline.sql"
    pipeline.write_text("SELECT 1", encoding="utf-8")
    with pytest.raises(ValueError, match="integrity"):
        verified_bundle(releases.RELEASES, release)
