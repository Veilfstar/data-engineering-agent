from platform_app import operations


def test_airflow_v1_serialized_log_retains_missing_column(monkeypatch):
    monkeypatch.setattr(operations.store, "setting", lambda _: None)
    attempt_log = repr([("worker", "INFO " + "x" * 800 + "\nBinder Error: Referenced column missing_column")])

    result = operations.diagnose_log(attempt_log)

    assert result["category"] == "SQL_BINDING"
    assert result["evidence"] == ["Binder Error: Referenced column missing_column"]


def test_refresh_published_run_preserves_operational_scope(monkeypatch):
    class Client:
        def request(self, method, path):
            assert method == "GET"
            return {"task_instances": [{"task_id": "serve", "state": "success"}]} if path.endswith(
                "taskInstances"
            ) else {"state": "success"}

    monkeypatch.setattr(operations, "save_run", lambda job, run_id, state, detail, *, mode: (state, detail, mode))
    state, detail, mode = operations.refresh_run(operations.RELEASE_DAG, "run-1", client=Client(), mode="published")
    assert (state, mode) == ("SUCCESS", "published")
    assert detail["tasks"][0]["task_id"] == "serve"


def test_field_impact_adds_only_metrics_with_bound_inputs():
    from platform_app import impact

    changed = impact.related("retail", "RAW_WMS.WAREHOUSES", "warehouse_id", [])
    assert [item["metric"] for item in changed["impacted_metrics"]] == ["source_warehouse_count"]
    assert changed["related_jobs"] == ["retail_candidate_validation"]
    other = impact.related("retail", "RAW_WMS.WAREHOUSES", "country_code", [])
    assert other["impacted_metrics"] == []


def test_retail_artifact_replay_binds_request_to_verified_sql(monkeypatch, tmp_path):
    import json
    from uuid import uuid4

    import pytest
    from fastapi import HTTPException
    from platform_app import api
    from platform_app.lever import sha256

    model_id, report_id, workflow_id = uuid4(), uuid4(), uuid4()
    model = tmp_path / "model_candidate.sql"
    model.write_text("SELECT warehouse_id, trim(warehouse_type) AS warehouse_type, "
                     "trim(country_code) AS country_code FROM RAW_WMS.WAREHOUSES", encoding="utf-8")
    report = tmp_path / "dbt_report.json"
    data = {"snapshot_sha256": api.RETAIL_SOURCE_SHA,
            "candidate_projection": {"source_sql_sha256": sha256(model), "sql_sha256": "compiled"}}
    report.write_text(json.dumps(data), encoding="utf-8")
    record = {"logical_name": model.name, "project_id": "retail", "validation_status": "PASSED",
              "revision": 1, "workflow_id": workflow_id, "sha256": sha256(model)}
    monkeypatch.setattr(api, "owned_artifact", lambda pk, actor: (record, model) if pk == model_id else ({}, report))
    monkeypatch.setattr(api, "latest_project_file", lambda *args, **kwargs: {"snapshot_sha256": api.RETAIL_SOURCE_SHA})
    monkeypatch.setattr(api, "graph", lambda pk, actor: {
        "workflow": {"status": "SUCCESS", "mode": "candidate", "revision": 1},
        "artifacts": [{"id": report_id, "logical_key": "dbt", "logical_name": report.name, "validation_status": "PASSED"}],
    })
    monkeypatch.setattr(operations, "submit_preview", lambda name, request_id, projection: projection)
    result = api.start_candidate_job("retail", "owner", uuid4(), model_id)
    assert result["artifact_id"] == str(model_id)
    assert result["source_sql_sha256"] == sha256(model)
    assert result["dbt_sql_sha256"] == "compiled"
    data["candidate_projection"]["source_sql_sha256"] = "unverified"
    report.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(HTTPException) as mismatch:
        api.start_candidate_job("retail", "owner", uuid4(), model_id)
    assert mismatch.value.status_code == 409
