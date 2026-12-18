import asyncio
import json
from contextlib import nullcontext
from hashlib import sha256
from uuid import uuid4

import pytest

from platform_app import knowledge_review, worker
from platform_app.contracts import TaskContract


@pytest.mark.parametrize(("mode", "semantic", "tampered", "reuses"), [
    ("candidate", "semantic-v1", False, True),
    ("candidate", "semantic-v2", False, False),
    ("candidate", "semantic-v1", True, False),
    ("benchmark", "semantic-v1", False, False),
])
def test_workflow_reuses_only_reviewed_intact_current_models(tmp_path, monkeypatch, mode, semantic, tampered, reuses):
    contract = TaskContract(
        key="design", capability="lever_model", goal="Generate requisition staging projection",
        access="WORKSPACE_WRITE", outputs=["model_candidate.sql", "model_report.json", "trace.jsonl"],
    )
    reviewed = tmp_path / "prior" / "output" / "model_candidate.sql"
    reviewed.parent.mkdir(parents=True)
    sql = """SELECT TRIM(id) AS requisition_id, TRIM(name) AS requisition_name,
                    TRIM(status) AS status, TRIM(team) AS team FROM raw.requisition;"""
    data = sql.encode()
    checksum = sha256(data).hexdigest()
    reviewed.write_bytes(data.replace(b"team", b"fake") if tampered else data)
    entry = {"id": uuid4(), "attempt_id": uuid4(), "review_id": uuid4(),
             "sha256": checksum, "size": len(data), "relative_path": "prior/output/model_candidate.sql"}
    (reviewed.parent.parent / "manifest.json").write_text(json.dumps({
        "status": "SUCCESS", "validated_at": "2026-12-16T00:00:00Z", "producer_attempt": str(entry["attempt_id"]),
        "source_schema_version": "source-v1", "semantic_version": "semantic-v1",
        "files": [{"artifact_id": str(entry["id"]), "sha256": checksum, "relative_path": entry["relative_path"]}],
    }), encoding="utf-8")

    selections = []
    native = []
    final = []

    class Database:
        def execute(self, query, params):
            assert "k.status='PUBLISHED'" in query
            selections.append((*params[:3], params[3].obj))
            return self

        def fetchall(self):
            return [entry]

    async def native_task(*args, **kwargs):
        native.append(True)
        return "FAILED", "NATIVE_STUB", None

    def complete(row, status, files, **kwargs):
        final.append((status, kwargs["model_execution"]))
        return True

    monkeypatch.setattr(knowledge_review.store, "connect", lambda: nullcontext(Database()))
    monkeypatch.setattr(knowledge_review.store, "artifact_path", lambda path: tmp_path / path)
    monkeypatch.setattr(worker, "ARTIFACT_ROOT", tmp_path)
    monkeypatch.setattr(worker, "input_files", lambda _: ({}, []))
    monkeypatch.setattr(worker, "task_context", lambda project, contract, refs, owner, **kwargs: {
        "source_schema_version": "source-v1", "semantic_version": semantic, "input_artifacts": refs,
    })
    monkeypatch.setattr(worker, "run_datus_task", native_task)
    monkeypatch.setattr(worker.store, "complete", complete)
    row = {"id": uuid4(), "workflow_id": "w", "revision": 1, "attempt": "a",
           "project_id": "lever", "owner": "owner", "mode": mode, "contract": contract.model_dump()}
    assert asyncio.run(worker.execute(row))
    assert bool(native) is not reuses
    assert final[0][0] == ("SUCCESS" if reuses else "FAILED")
    assert selections == ([] if mode == "benchmark" else [
        ("owner", "lever", "candidate", contract.model_dump(mode="json")),
    ])
    if reuses:
        attempt = tmp_path / str(row["workflow_id"]) / "1" / "design" / str(row["attempt"])
        report = json.loads((attempt / "output/model_report.json").read_text(encoding="utf-8"))
        manifest = json.loads((attempt / "manifest.json").read_text(encoding="utf-8"))
        assert report["model_calls"] == 0
        assert report["reused_from"]["knowledge_review_id"] == str(entry["review_id"])
        assert manifest["input_artifact_ids"] == [str(entry["id"])]
        assert manifest["model_execution"] == final[0][1] == {
            "generation": "REVIEWED_SQL_REUSE", "model_calls": 0,
            "source_artifact_id": str(entry["id"]), "knowledge_review_id": str(entry["review_id"]),
        }
    else:
        assert final[0][1] is None
