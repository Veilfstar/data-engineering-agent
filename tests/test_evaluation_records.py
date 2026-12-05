import json

import pytest

from platform_app.bird_matrix import paired_groups
from platform_app.bird_prediction import GROUPS
from platform_app.evaluation_records import bird_cases, pass_statistics


def test_bird_import_preserves_native_status_and_missing_evidence(tmp_path):
    root = tmp_path / "agent-home/integration/chat_agentic_0"
    root.mkdir(parents=True)
    (root / "evaluation_round_fixture.json").write_text(json.dumps({
        "task_ids": {"matched_task_ids": "20,22", "mismatched_task_ids": "21,22"},
    }), encoding="utf-8")

    cases = bird_cases(tmp_path, ["20", "21", "22"], 2)
    assert [case["passed"] for case in cases] == [True, False, None, None, None, None]
    assert cases[2]["error_category"] == "NATIVE_RESULT_AMBIGUOUS"
    assert cases[-1]["error_category"] == "NATIVE_RESULT_MISSING"

    summary = pass_statistics(cases)
    assert summary["pass_at_1"] == {"passed": 1, "denominator": 2, "unknown": 1}
    assert summary["any_round"] == {"passed": 1, "denominator": 1, "unknown": 2}
    assert summary["all_rounds"] == {"passed": 0, "denominator": 1, "unknown": 2}


def test_bird_comparison_requires_a_matched_budget_for_every_group():
    run = {"id": "fixture", "suite_id": "bird", "suite_revision": "r1", "agent_revision": "a1",
           "model": "fixture-model", "data_sha256": "abc", "budget": {"image_id": "image", "max_turns": 12}}
    case = {"task_id": "20", "round": 1, "passed": True, "status": "COMPLETED",
            "elapsed_ms": 100, "tokens": None, "tool_calls": 1, "error_category": None}
    entries = [({**run, "experiment_group": group}, [case]) for group in GROUPS]
    assert len(paired_groups(entries)["groups"]) == 6
    entries[-1][0]["budget"] = {"image_id": "image", "max_turns": 4}
    with pytest.raises(ValueError, match="must share"):
        paired_groups(entries)
def test_matrix_uses_one_frozen_configuration(monkeypatch):
    from contextlib import nullcontext
    from uuid import uuid4

    from platform_app import evaluation_queue

    monkeypatch.setattr(evaluation_queue, "validate_request", lambda item: item.model_copy(
        update={"model": "deepseek-v4.1-flash"},
    ))
    monkeypatch.setattr(evaluation_queue.store, "connect", lambda: nullcontext("transaction"))
    monkeypatch.setattr(evaluation_queue, "submit_one",
                        lambda db, owner, key, spec, checksum: (db, owner, key, spec.model_dump(), checksum))
    request = evaluation_queue.EvaluationRequest(suite="bird", task="2", rounds=3)
    key = uuid4()
    rows = evaluation_queue.submit_matrix("operator", key, request, "accepted")
    assert rows == evaluation_queue.submit_matrix("operator", key, request, "accepted")
    assert {row[3]["group"] for row in rows} == set(evaluation_queue.GROUPS)
    assert len({row[2] for row in rows}) == 6
    assert {(row[0], row[3]["task"], row[3]["rounds"], row[3]["model"], row[4]) for row in rows} == {
        ("transaction", "2", 3, "deepseek-v4.1-flash", "accepted"),
    }


def test_dispatch_does_not_hold_the_workflow_scheduler_lock():
    from platform_app import evaluation_queue, store

    assert evaluation_queue.REQUEST_LOCK != store.SCHEDULER_LOCK


def test_dacomp_checkpoint_checks_model_identity_and_file_hash(tmp_path, monkeypatch):
    from platform_app import dacomp_prediction

    monkeypatch.setattr(dacomp_prediction, "ROOT", tmp_path)
    base = tmp_path / "workspaces/evaluation-predictions"
    previous, output = base / "original", base / "resumed"
    for directory in (previous, output):
        (directory / "traces").mkdir(parents=True)
    sql = previous / "traces/model-001.sql"
    trace = sql.with_suffix(".jsonl")
    sql.write_text("SELECT 1 AS id", encoding="utf-8")
    trace.write_text("{}\n", encoding="utf-8")
    task = "sql/staging/first.sql"
    identity = {"model": "deepseek-v4.1-flash-1017", "source": "pinned"}
    dacomp_prediction.save_checkpoint(previous, identity, {task: sql})
    models = {task: "first", "sql/marts/second.sql": "second"}
    restored = dacomp_prediction.restore_checkpoint(previous, output, identity, models)
    assert restored[task].read_bytes() == sql.read_bytes()
    with pytest.raises(ValueError, match="same task"):
        dacomp_prediction.restore_checkpoint(previous, output, identity | {"model": "kimi-k3.1-pro"}, models)
    trace.write_text("modified", encoding="utf-8")
    with pytest.raises(ValueError, match="integrity"):
        dacomp_prediction.restore_checkpoint(previous, output, identity, models)


def test_dacomp_rejects_incomplete_native_build_even_if_script_returns_zero(tmp_path):
    from contextlib import closing

    import duckdb
    from platform_app.evaluation import IncompleteBuild, verify_built_models

    config = tmp_path / "layers.yaml"
    config.write_text("layers:\n  staging:\n    tables: [complete, missing]\n", encoding="utf-8")
    database = tmp_path / "submission.duckdb"
    with closing(duckdb.connect(str(database))) as db:
        db.execute("CREATE SCHEMA staging")
        db.execute("CREATE TABLE staging.complete AS SELECT 1 AS id")
    with pytest.raises(IncompleteBuild, match="staging.missing"):
        verify_built_models(database, config, tmp_path / "contract.yaml")
    with closing(duckdb.connect(str(database))) as db:
        db.execute("CREATE TABLE staging.missing AS SELECT 2 AS id")
    verify_built_models(database, config, tmp_path / "contract.yaml")


def test_dacomp_build_maps_isolated_source_references_without_changing_literals():
    from platform_app.evaluation import native_model_sql

    query = """SELECT "source"."raw".account.id, 'source.raw.note' AS label
               FROM "source"."raw".account JOIN other.raw.contact ON TRUE"""
    adapted = native_model_sql(query)
    assert '"raw".account.id' in adapted
    assert 'FROM "raw".account' in adapted
    assert "'source.raw.note'" in adapted
    assert "JOIN other.raw.contact" in adapted
    unchanged = "SELECT * FROM raw.account"
    assert native_model_sql(unchanged) == unchanged


def test_harbor_task_copy_removes_only_incompatible_log_mounts(tmp_path):
    import yaml
    from platform_app.measure import prepare_harbor_task

    task = tmp_path / "vendor" / "sample-task"
    source = task / "environment/docker-compose.yaml"
    source.parent.mkdir(parents=True)
    original = {
        "services": {"main": {"image": "example:1", "volumes": [
            "${HOST_VERIFIER_LOGS_PATH}:${ENV_VERIFIER_LOGS_PATH}",
            "/public:/mnt/public:ro",
            "${HOST_AGENT_LOGS_PATH}:${ENV_AGENT_LOGS_PATH}",
        ]}},
    }
    source.write_text(yaml.safe_dump(original), encoding="utf-8")
    witness = "published scoring fixture"
    (task / "task.toml").write_text(witness, encoding="utf-8")
    prepared = prepare_harbor_task(task, tmp_path / "run")
    result = yaml.safe_load((prepared / "environment/docker-compose.yaml").read_text(encoding="utf-8"))
    assert result["services"]["main"] == {"image": "example:1", "volumes": ["/public:/mnt/public:ro"]}
    assert yaml.safe_load(source.read_text(encoding="utf-8")) == original
    assert (prepared / "task.toml").read_text(encoding="utf-8") == witness


def test_harbor_reports_failed_verifier_and_cumulative_agent_usage(tmp_path):
    from platform_app.evaluation_records import harbor_cases

    trial = tmp_path / "harbor" / "run" / "trial"
    (trial / "agent").mkdir(parents=True)
    (trial / "result.json").write_text(json.dumps({
        "trial_name": "trial", "task_name": "orders", "verifier_result": {"rewards": {"reward": 0}},
        "agent_result": {"metadata": {"experiment_group": "full_platform"}},
    }), encoding="utf-8")
    with (trial / "agent/datus-trace.jsonl").open("w", encoding="utf-8") as stream:
        stream.write("native CLI startup\n")
        for total in (200, 500):
            stream.write(json.dumps({"content": [{"type": "usage", "payload": {"total_tokens": total}}]}) + "\n")
    case = harbor_cases(tmp_path, "orders", 1, expected_group="full_platform")[0]
    assert (case["status"], case["passed"], case["tokens"]) == ("COMPLETED", False, 500)
    with (trial / "agent/datus-trace.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"content": [{"type": "thinking", "payload": {
            "content": "chat interaction failed: Model output was truncated at the output token limit (length).",
        }}]}) + "\n")
    truncated = harbor_cases(tmp_path, "orders", 1, expected_group="full_platform")[0]
    assert truncated["native_score"] == {"reward": 0}
    assert (truncated["passed"], truncated["error_category"]) == (False, "AGENT_OUTPUT_TOKEN_LIMIT")
    with (trial / "agent/datus-trace.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"kind": "harbor_output_continuation"}) + "\n")
        stream.write(json.dumps({"content": [{"type": "usage", "payload": {"total_tokens": 80}}]}) + "\n")
    continued = harbor_cases(tmp_path, "orders", 1, expected_group="full_platform")[0]
    assert (continued["tokens"], continued["error_category"]) == (580, None)
    with (trial / "agent/datus-trace.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"content": [{"type": "error", "payload": {"content": "Free quota exhausted."}}]}) + "\n")
    blocked = harbor_cases(tmp_path, "orders", 1, expected_group="full_platform")[0]
    assert (blocked["status"], blocked["passed"], blocked["error_category"]) == ("FAILED", None, "FREE_QUOTA_EXHAUSTED")
    assert blocked["native_score"] is None


def test_harbor_cannot_attribute_verifier_score_without_agent_group(tmp_path):
    from platform_app.evaluation_records import harbor_cases

    trial = tmp_path / "harbor" / "run" / "trial"
    trial.mkdir(parents=True)
    (trial / "result.json").write_text(json.dumps({
        "trial_name": "trial", "task_name": "orders", "verifier_result": {"rewards": {"reward": 1}},
    }), encoding="utf-8")
    report = harbor_cases(tmp_path, "orders", 1, expected_group="full_platform")[0]
    assert (report["passed"], report["error_category"]) == (None, "HARNESS_GROUP_MISMATCH")
    assert harbor_cases(tmp_path, "orders", 1)[0]["passed"] is True


def test_harbor_quota_exhaustion_stops_queued_requests_for_the_same_model(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from uuid import uuid4

    from platform_app import evaluation_queue

    row = {"id": uuid4(), "acceptance_sha256": "accepted",
           "spec": {"suite": "harbor", "model": "free-model"}}
    statements = []

    class Database:
        def commit(self):
            pass

        def execute(self, sql, parameters=None):
            from unittest.mock import Mock

            statements.append((sql, parameters))
            cursor = Mock()
            if "pg_try_advisory_lock" in sql:
                cursor.fetchone.return_value = {"acquired": True}
            elif "RETURNING *" in sql:
                cursor.fetchone.return_value = row
            elif "SELECT DISTINCT" in sql:
                cursor.fetchall.return_value = [{"error_category": "FREE_QUOTA_EXHAUSTED"}]
            return cursor

    monkeypatch.setattr(evaluation_queue, "ROOT", tmp_path)
    monkeypatch.setattr(evaluation_queue.store, "connect", lambda: nullcontext(Database()))
    monkeypatch.setattr(evaluation_queue, "acceptance_snapshot", lambda: (tmp_path, "accepted"))
    monkeypatch.setattr(evaluation_queue, "execute", lambda *args: False)

    assert evaluation_queue.dispatch_once() is True
    sql, parameters = statements[-1]
    assert "status='QUEUED' AND spec->>'suite'='harbor' AND spec->>'model'=%s" in sql
    assert parameters == ("FREE_QUOTA_EXHAUSTED", "free-model")


def test_dacomp_prepared_inputs_include_only_declared_available_dependencies():
    from platform_app.dacomp_prediction import declared_inputs

    contracts = {"sessions": ("staging", {"grain": "one row per session",
                                         "columns": [{"name": "session_id", "data_type": "VARCHAR"}]})}
    prepared = ["sql/staging/sessions.sql", "sql/staging/unused.sql"]
    result = declared_inputs({"source_models": ["staging.sessions", "staging.missing"]}, prepared, contracts)
    assert result == {"staging.sessions": {"grain": "one row per session", "columns": {"session_id": "VARCHAR"}}}


def test_dacomp_staging_uses_unique_physical_source_when_documented_alias_is_absent():
    from platform_app.dacomp_prediction import resolve_staging_source

    name = "sql/staging/stg_youtube__channel_basic.sql"
    contract = {"source_table": "raw.channel_basic_a_2"}
    physical = "raw.youtube_channel_basic_data"
    assert resolve_staging_source(name, contract, {physical: {}}) == {
        "source_table": physical, "documented_source_alias": "raw.channel_basic_a_2",
    }
    assert resolve_staging_source(name, contract, {physical: {}, "raw.youtube_channel_basic": {}}) == contract
    assert resolve_staging_source(name, contract, {physical: {}, "raw.channel_basic_a_2": {}}) == contract


def test_evaluation_docker_timeout_cleans_the_named_container(tmp_path, monkeypatch):
    import subprocess

    from platform_app import bird_prediction
    from platform_app.runtime.agent_client import EvaluationContainerError, prediction_failure_category

    commands = []

    def run(command, **options):
        commands.append(command)
        if command[1] == "run":
            raise subprocess.TimeoutExpired(command, 60)

    monkeypatch.setattr(bird_prediction.store, "setting", lambda _: "test-value")
    monkeypatch.setattr(bird_prediction.subprocess, "run", run)
    with pytest.raises(EvaluationContainerError) as raised:
        with bird_prediction.serving_case(tmp_path, "qwen4-max", 12, metadata_tools_only=True):
            pytest.fail("The container did not start")
    name = commands[0][commands[0].index("--name") + 1]
    assert commands[1] == ["docker", "stop", "--time", "4", name]
    assert prediction_failure_category([], raised.value) == "EVALUATION_CONTAINER_UNAVAILABLE"
    config = (tmp_path / "agent.yml").read_text(encoding="utf-8")
    assert "db_tools.list_tables, db_tools.describe_table" in config
    assert "db_tools.execute_sql" not in config
