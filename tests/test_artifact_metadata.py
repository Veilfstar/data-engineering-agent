import json
from contextlib import nullcontext
from hashlib import sha256
from uuid import uuid4

import pytest
from fastapi import HTTPException

from platform_app import api


def test_metadata_preview_does_not_read_file_and_download_always_checks_digest(tmp_path, monkeypatch):
    file = tmp_path / "w" / "1" / "t" / "a" / "output" / "report.json"
    file.parent.mkdir(parents=True)
    published = b'{"count":1}'
    file.write_bytes(published)
    relative = file.relative_to(tmp_path).as_posix()
    row = {"id": uuid4(), "relative_path": relative, "size": len(published),
           "sha256": sha256(published).hexdigest(), "media_type": "application/json"}
    (file.parent.parent / "manifest.json").write_text(json.dumps({
        "model_execution": {"generation": "REVIEWED_SQL_REUSE", "model_calls": 0},
        "files": [{"relative_path": relative, "sha256": row["sha256"]}],
    }), encoding="utf-8")

    class Database:
        def execute(self, query, params):
            assert "w.owner=%s" in query and params == (row["id"], "owner")
            return self

        def fetchone(self):
            return row

    reads = []

    def file_digest(path):
        reads.append(path)
        return sha256(path.read_bytes()).hexdigest()

    monkeypatch.setattr(api.store, "connect", lambda: nullcontext(Database()))
    monkeypatch.setattr(api, "artifact_path", lambda path: tmp_path / path)
    monkeypatch.setattr(api, "sha256", file_digest)
    doc = api.artifact(row["id"], "owner", metadata=True, verify_content=False)
    assert not doc["content_verified"] and reads == []
    assert doc["provenance"]["model_execution"]["model_calls"] == 0
    assert api.artifact(row["id"], "owner", metadata=True)["content_verified"]
    assert reads == [file]

    file.write_bytes(b'{"count":2}')
    with pytest.raises(HTTPException) as failure:
        api.artifact(row["id"], "owner", metadata=False, verify_content=False)
    assert failure.value.status_code == 409 and reads == [file, file]


def test_attribution_log(tmp_path, monkeypatch):
    from types import SimpleNamespace

    run_id = SimpleNamespace(hex="r")
    run = tmp_path / "workspaces/evaluations" / run_id.hex
    native = "harbor/job/trial/result.json"
    recorded_log = run / "harbor/job/trial/agent/initial-dbt-build.log"
    recorded_log.parent.mkdir(parents=True)
    recorded_log.write_text("Binder failure", encoding="utf-8")
    (recorded_log.parent / "other.log").write_text("Different evidence", encoding="utf-8")
    (run / "run.json").write_text(json.dumps({"attribution": [{
        "task_id": "case-a", "round": 1, "items": [{"evidence": recorded_log.name}],
    }]}), encoding="utf-8")

    class Database:
        def execute(self, *args):
            return self

        def fetchone(self):
            return {"native_report_ref": native}

    monkeypatch.setattr(api, "ROOT", tmp_path)
    monkeypatch.setattr(api.store, "connect", lambda: nullcontext(Database()))
    got = api.evaluation_file(run_id, "diagnostic", "owner", "case-a", 1, recorded_log.name)
    assert got.path == recorded_log
    with pytest.raises(HTTPException) as failure:
        api.evaluation_file(run_id, "diagnostic", "owner", "case-a", 1, "other.log")
    assert failure.value.status_code == 404
