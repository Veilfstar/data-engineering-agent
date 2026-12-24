import pytest

from platform_app.contracts import plan, validate_plan
from platform_app.evaluation import require_integration_acceptance
from platform_app.model_projection import LEVER_MODEL_COLUMNS, LEVER_SOURCE, validate_projection
from platform_app.runtime.agent_registry import task_agent


def test_lever_quality_and_lineage_wait_for_model():
    graph = validate_plan(plan("lever", "Verify Lever requisitions"))
    assert set(graph.predecessors("model")) == {"requirement", "explore", "semantic"}
    assert set(graph.successors("model")) == {"quality", "lineage"}


def test_cycle_rejected():
    tasks = plan("lever", "Test cycle detection")
    tasks[0].depends_on = ["quality"]
    with pytest.raises(ValueError, match="cycle"):
        validate_plan(tasks)


def test_tool_registry_requires_scheduler_access():
    assert task_agent("explore", "READ") == "explore"
    assert task_agent("retail_dbt", "WORKSPACE_WRITE") is None
    with pytest.raises(PermissionError):
        task_agent("retail_dbt", "READ")
    with pytest.raises(PermissionError):
        task_agent("release", "PUBLISH")
    with pytest.raises(ValueError):
        task_agent("unknown", "READ")


def test_semantic_draft_available_before_evidence(tmp_path, monkeypatch):
    from platform_app import semantic_review

    monkeypatch.setattr(semantic_review, "ROOT", tmp_path)
    project = tmp_path / "projects/retail/subject/semantic_models/retail"
    project.mkdir(parents=True)
    model = project / "warehouses.yaml"
    model.write_text("semantic_model: []", encoding="utf-8")
    draft, _ = semantic_review.current("retail")
    assert draft["evidence_sha256"] is None and len(draft["version"]) == 64
    model.write_text("semantic_model: [changed]", encoding="utf-8")
    assert semantic_review.current("retail")[0]["version"] != draft["version"]


def test_candidate_design_precedes_lever_build_without_changing_release_plan():
    graph = validate_plan(plan("lever", "Verify requisitions", "candidate"))
    assert set(graph.predecessors("model")) == {"design"}
    assert {"requirement", "explore", "semantic"} == set(graph.predecessors("design"))
    assert "design" not in validate_plan(plan("lever", "Verify requisitions", "expanded_validated"))
    statement = (
        "SELECT trim(id) AS requisition_id, trim(name) AS requisition_name, "
        "trim(status) AS status, trim(team) AS team FROM raw.requisition"
    )
    assert validate_projection(statement, LEVER_SOURCE, LEVER_MODEL_COLUMNS).startswith("SELECT")
    with pytest.raises(ValueError, match="field mappings"):
        validate_projection(statement.replace("trim(team)", "trim(internal_notes)"), LEVER_SOURCE, LEVER_MODEL_COLUMNS)


def test_workbench_release_mode_belongs_to_lever(monkeypatch):
    from fastapi import HTTPException
    from platform_app import api

    def create_workflow(project, goal, mode, actor, tasks):
        return (project, mode, tasks[-1].capability)

    monkeypatch.setattr(api.store, "create_workflow", create_workflow)
    with pytest.raises(HTTPException) as rejected:
        api.create(api.WorkflowInput(project_id="retail", goal="Release", mode="validated"), actor="operator")
    assert rejected.value.status_code == 422
    with pytest.raises(HTTPException) as wrong_domain:
        api.create(api.WorkflowInput(project_id="lever", goal="Prepare", mode="retail_prepare"), actor="operator")
    assert wrong_domain.value.status_code == 422
    prepared = api.create(api.WorkflowInput(project_id="retail", goal="Prepare", mode="retail_prepare"), actor="operator")
    assert prepared["workflow_id"] == ("retail", "retail_prepare", "retail_dbt")
    tasks = plan("retail", "Prepare", "retail_prepare")
    assert [task.key for task in tasks] == ["requirement", "catalog", "dbt"]
    assert "retail.duckdb" in tasks[-1].outputs
    monkeypatch.setattr(api, "latest_project_file", lambda *args, **kwargs: None)
    with pytest.raises(HTTPException) as unprepared:
        api.create(api.WorkflowInput(project_id="retail", goal="Validate"), actor="operator")
    assert unprepared.value.status_code == 409
    monkeypatch.setattr(api, "latest_project_file", lambda *args, **kwargs: {"snapshot_sha256": api.RETAIL_SOURCE_SHA})
    retail = api.create(api.WorkflowInput(project_id="retail", goal="Validate"), actor="operator")
    assert retail["workflow_id"] == ("retail", "candidate", "retail_dbt")
    lever = api.create(api.WorkflowInput(project_id="lever", goal="Release", mode="expanded_validated"), actor="operator")
    assert lever["workflow_id"] == ("lever", "expanded_validated", "lineage")


def test_missing_acceptance_holds_formal_evaluation(tmp_path):
    record = tmp_path / "acceptance.json"
    record.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="S0"):
        require_integration_acceptance(record)


def test_integration_status_does_not_accept_changed_evidence(tmp_path):
    import json
    from platform_app.lever import sha256
    from platform_app.runtime.acceptance import integration_acceptance_status

    record = tmp_path / "acceptance.json"
    evidence = tmp_path / "evidence.txt"
    evidence.write_text("verified", encoding="utf-8")
    accepted = {"status": "PASSED", "evidence": evidence.name, "sha256": sha256(evidence)}
    record.write_text(json.dumps({f"S{phase}": accepted for phase in range(7)}), encoding="utf-8")
    require_integration_acceptance(record)
    assert set(integration_acceptance_status(record).values()) == {"passed"}
    evidence.write_text("edited", encoding="utf-8")
    assert set(integration_acceptance_status(record).values()) == {"invalid"}
    with pytest.raises(ValueError, match="S0"):
        require_integration_acceptance(record)


def test_s0_revalidation_isolates_writes_and_replaces_only_s0(tmp_path):
    import json

    import duckdb

    from platform_app.lever import sha256
    from platform_app.runtime.acceptance import integration_acceptance_status
    from platform_app.runtime.verify_s0 import check_source, register

    source = tmp_path / "source.duckdb"
    with duckdb.connect(str(source)) as db:
        db.execute("CREATE SCHEMA raw")
        db.execute("CREATE TABLE raw.requisition (id BIGINT, status VARCHAR)")
    digest = sha256(source)
    assert check_source(source, digest, "raw", "requisition", tmp_path) == ["id", "status"]
    assert sha256(source) == digest
    assert list(tmp_path.glob("verify-s0-*")) == []

    path = tmp_path / "acceptance.json"
    original = json.dumps({"S0": {"status": "PASSED", "evidence": "old.json", "sha256": "old"},
                           "S1": {"status": "PENDING"}}).encode()
    path.write_bytes(original)
    prior = tmp_path / "old.json"
    prior.write_text("historical evidence", encoding="utf-8")
    gate = register(path, {"status": "PASSED", "test_source_sha256": digest}, original)
    assert integration_acceptance_status(path)["S0"] == "passed"
    assert json.loads(path.read_bytes())["S1"] == {"status": "PENDING"}
    assert prior.read_text(encoding="utf-8") == "historical evidence"
    assert sha256(tmp_path / gate["evidence"]) == gate["sha256"]
