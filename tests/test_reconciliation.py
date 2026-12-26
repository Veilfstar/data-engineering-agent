import json
from decimal import Decimal

import duckdb
import pytest

from platform_app import contract_runner as runner, reconciliation as recon


@pytest.fixture
def satellite(tmp_path):
    database = tmp_path / "satellite.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE ground(craft INTEGER, packet INTEGER, bytes BIGINT, state VARCHAR);
            CREATE TABLE archive(vehicle INTEGER, packet INTEGER, bytes BIGINT, state VARCHAR);
            INSERT INTO ground VALUES
                (1, 22, 9007199254740993, 'ok'), (1, 23, 14, NULL), (1, 24, 3, 'ok'),
                (2, 22, 99, 'ok'), (3, 22, 1, NULL);
            INSERT INTO archive VALUES
                (1, 22, 9007199254740992, 'ok'), (1, 23, 14, NULL), (1, 25, 3, 'ok'),
                (2, 22, 99, 'incorrect'), (3, 22, 1, NULL);
        """)
    return database, {
        "task": "reconciliation",
        "left": {"schema_name": "main", "table": "ground", "filters": [{"column": "craft", "op": "lte", "values": [2]}]},
        "right": {"schema_name": "main", "table": "archive", "filters": [{"column": "vehicle", "op": "lte", "values": [2]}]},
        "keys": [{"left": "craft", "right": "vehicle"}, {"left": "packet", "right": "packet"}],
        "comparisons": {"bytes": {"left": "bytes", "right": "bytes", "tolerance": "0"},
                        "state": {"left": "state", "right": "state"}},
    }


def test_satellite_reconciliation_reports_both_sides_and_exact_bigint(satellite, tmp_path):
    database, raw = satellite
    knowledge = tmp_path / "learning.sqlite3"
    contract = recon.ReconciliationContract.model_validate(raw)
    report = recon.run(database, contract, None, preview_limit=3)
    assert report["status"] == "RECONCILIATION_MISMATCH" and report["model_calls"] == 0
    assert report["reconciliation"]["counts"] == {
        "MATCHED": 1, "LEFT_ONLY": 1, "RIGHT_ONLY": 1, "MISMATCH": 2, "INVALID_VALUE": 0,
    }
    assert report["reconciliation"]["comparisons"]["bytes"]["different_rows"] == 1
    assert report["reconciliation"]["comparisons"]["state"]["different_rows"] == 1
    preview = report["preview"]
    assert preview["limited"] and preview["total_rows"] == 4
    assert preview["rows"][1][:5] == ("1", "22", "MISMATCH", "9007199254740993", "9007199254740992")
    assert "repair" not in recon.run(database, contract, report["sql"])

    draft = (report["sql"].replace("FULL OUTER JOIN", "INNER JOIN")
             .replace('"base"."vehicle" <= 2', '"base"."vehicle" < 2')
             .replace('"l"."state" IS DISTINCT FROM "r"."state"', "FALSE"))
    blocked = recon.run(database, contract, draft, knowledge)
    assert not knowledge.exists()
    assert [repair["category"] for repair in blocked["repairs"]] == [
        recon.POPULATION, recon.KEY, recon.COMPARISON,
    ]
    assert blocked["repairs"][2]["affected_outputs"] == ["state"]
    assert all(not item["verified"] for item in blocked["repairs"])

    raw.update(max_left_only=1, max_right_only=1, max_mismatched=2)
    accepted = recon.run(database, recon.ReconciliationContract.model_validate(raw), draft, knowledge)
    assert accepted["status"] == "PASSED" and accepted["reconciliation"]["counts"] == report["reconciliation"]["counts"]
    assert all(item["knowledge_status"] == "CANDIDATE" for item in accepted["repairs"])
    for code in (recon.POPULATION, recon.KEY, recon.COMPARISON):
        assert len(runner.list_repair_evidence(code, recon.SCOPE, knowledge)) == 1


def test_cross_file_reconciliation_checkpoint_is_bound_to_both_sources(satellite, tmp_path, monkeypatch):
    import shutil

    database, raw = satellite
    right = tmp_path / "archive.duckdb"
    shutil.copyfile(database, right)
    contract = recon.ReconciliationContract.model_validate(raw)
    options = {"right_database": right, "checkpoint_scope": "space-mission"}
    knowledge = tmp_path / "learning.sqlite3"
    preflight = recon.run(database, contract, None, knowledge, preflight=True, **options)
    assert preflight["status"] == "PREFLIGHT_READY"
    original = recon.run(database, contract, None, knowledge, **options)
    assert original["resumed_stages"] == ["inputs"]
    with monkeypatch.context() as patch:
        patch.setattr(recon, "count_differences", lambda *args: pytest.fail("Completed output check repeated"))
        resumed = recon.run(database, contract, None, knowledge, preview_limit=1, **options)
    assert resumed["resumed_stages"] == ["inputs", "output_quality"]
    assert resumed["reconciliation"] == original["reconciliation"]
    with duckdb.connect(str(right)) as db:
        db.execute("DELETE FROM archive WHERE vehicle=2")
    revised = recon.run(database, contract, None, knowledge, **options)
    assert "resumed_stages" not in revised
    assert revised["reconciliation"]["counts"] != original["reconciliation"]["counts"]


def test_reconciliation_blocks_null_or_duplicate_keys_before_join(satellite, tmp_path):
    database, raw = satellite
    with duckdb.connect(str(database)) as db:
        db.execute("INSERT INTO ground VALUES (1, 22, 8, 'ok'), (1, NULL, 1, NULL)")
    result = recon.run(database, recon.ReconciliationContract.model_validate(raw), "SELECT 1",
                       tmp_path / "learning.sqlite3", preview_limit=10)
    assert result["status"] == "RECONCILIATION_INPUT_FAILED"
    assert result["reconciliation_inputs"]["left"] == {
        "rows": 6, "null_key_rows": 1, "duplicate_key_groups": 1, "min_rows": 1, "passed": False,
    }
    assert "preview" not in result and "sql" not in result
    raw["keys"][0]["right"] = "state"
    result = recon.run(database, recon.ReconciliationContract.model_validate(raw), None)
    assert result["status"] == "SOURCE_CONTRACT_FAILED"
    assert result["source_checks"]["invalid_keys"][0]["types"] == ("INTEGER", "VARCHAR")


def test_field_repair_needs_comparable_evidence_even_when_thresholds_pass(satellite, tmp_path):
    database, raw = satellite
    knowledge = tmp_path / "learning.sqlite3"
    for side in ("left", "right"):
        raw[side]["filters"] = [{"column": "packet", "op": "eq", "values": [23]}]
    raw["comparisons"] = {"state": raw["comparisons"]["state"]}
    contract = recon.ReconciliationContract.model_validate(raw)
    canonical = recon.run(database, contract, None)["sql"]
    draft = canonical.replace('"l"."state" IS DISTINCT FROM "r"."state"', "FALSE")
    report = recon.run(database, contract, draft, knowledge)
    assert report["status"] == "PASSED"
    assert report["reconciliation"]["comparisons"]["state"]["comparable_rows"] == 0
    assert report["repair"]["verification_status"] == "INSUFFICIENT_COVERAGE"
    assert not report["repair"]["verified"] and not knowledge.exists()


def test_film_deliveries_reuse_verified_rule_and_respect_decimal_tolerance(satellite, tmp_path):
    satellite_db, raw = satellite
    knowledge = tmp_path / "learning.sqlite3"
    raw.update(max_left_only=1, max_right_only=1, max_mismatched=2)
    satellite_contract = recon.ReconciliationContract.model_validate(raw)
    sql = recon.run(satellite_db, satellite_contract, None)["sql"]
    recon.run(satellite_db, satellite_contract, sql.replace("FULL OUTER JOIN", "LEFT JOIN"), knowledge)
    runner.review_repair_pattern(recon.KEY, True, knowledge, scope=recon.SCOPE)

    cinema = tmp_path / "cinema.duckdb"
    with duckdb.connect(str(cinema)) as db:
        db.execute("""
            CREATE TABLE export(id INTEGER, seconds DECIMAL(9,3), language VARCHAR);
            CREATE TABLE manifest(id INTEGER, seconds DECIMAL(8,3), language VARCHAR);
            INSERT INTO export VALUES (1, 9.100, 'en'), (2, 6.099, 'fr'), (3, NULL, NULL);
            INSERT INTO manifest VALUES (1, 9.000, 'en'), (2, 5.998, 'fr'), (3, NULL, NULL);
        """)
    contract = recon.ReconciliationContract.model_validate({
        "task": "reconciliation", "left": {"schema_name": "main", "table": "export"},
        "right": {"schema_name": "main", "table": "manifest"}, "keys": [{"left": "id", "right": "id"}],
        "comparisons": {"seconds": {"left": "seconds", "right": "seconds", "tolerance": "0.100"},
                        "language": {"left": "language", "right": "language", "require_values": True}},
        "max_mismatched": 2,
    })
    assert [item["code"] for item in recon.approved_guidance(contract, knowledge)] == [recon.KEY]
    sql = recon.run(cinema, contract, None)["sql"]
    passed = recon.run(cinema, contract, sql.replace("FULL OUTER JOIN", "LEFT JOIN"), knowledge, preview_limit=5)
    assert passed["reconciliation"]["counts"]["MATCHED"] == 1  # Exactly 0.100 is accepted.
    assert passed["reconciliation"]["comparisons"]["seconds"]["different_rows"] == 1
    assert passed["reconciliation"]["comparisons"]["language"]["different_rows"] == 1
    assert passed["repair"]["knowledge_status"] == "APPROVED"
    evidence = runner.list_repair_evidence(recon.KEY, recon.SCOPE, knowledge)
    assert [item["approved_match"] for item in evidence] == [True, False]
    assert len({item["source_sha256"] for item in evidence}) == 2
    assert runner.approved_contract_guidance(
        runner.ProjectionContract(schema_name="main", table="export", fields={"id": {"source": "id"}}), knowledge,
    ) == []
    assert recon.comparison_type("DECIMAL(38,38)", "DECIMAL(38,38)", Decimal("10")) is None


def test_reconciliation_api_and_cli_use_the_same_contract(satellite, tmp_path, monkeypatch, capsys):
    from fastapi.testclient import TestClient

    from platform_app import api

    database, raw = satellite
    monkeypatch.setattr(runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(runner, "DEFAULT_KNOWLEDGE", tmp_path / "learning.sqlite3")
    monkeypatch.setattr(api.store, "setting", lambda _: "offline-test-token")
    client = TestClient(api.app, headers={"Authorization": "Bearer offline-test-token"})
    payload = {"dataset": database.name, "contract": raw, "preview_limit": 2}
    response = client.post("/v1/contract-runner/run", json=payload)
    assert response.status_code == 200 and response.json()["preview"]["total_rows"] == 4
    assert client.post("/v1/contract-runner/guidance", json=raw).json() == {"scope": recon.SCOPE, "guidance": []}
    contract_path = tmp_path / "contract.json"
    contract_path.write_text(json.dumps(raw), encoding="utf-8")
    monkeypatch.setattr("sys.argv", ["contract_runner", "run", "--database", str(database),
                                     "--contract", str(contract_path), "--preview", "2"])
    assert runner.main() == 1
    assert json.loads(capsys.readouterr().out)["reconciliation"] == response.json()["reconciliation"]


def test_numeric_reconciliation_cannot_tolerate_invalid_operands(tmp_path):
    database = tmp_path / "oceanography.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE instrument(sample INTEGER, temperature DOUBLE, measurement DECIMAL(38,2));
            CREATE TABLE recovered(id INTEGER, temperature DOUBLE, measurement DECIMAL(38,2));
            INSERT INTO instrument VALUES
                (1, 'Infinity'::DOUBLE, 999999999999999999999999999999999999.99), (2, 10.5, 42.10);
            INSERT INTO recovered VALUES
                (1, 3.0, 999999999999999999999999999999999999.99), (2, 10.4, 42.10);
        """)
    contract = recon.ReconciliationContract.model_validate({
        "task": "reconciliation", "left": {"schema_name": "main", "table": "instrument"},
        "right": {"schema_name": "main", "table": "recovered"}, "keys": [{"left": "sample", "right": "id"}],
        "comparisons": {"temperature": {"left": "temperature", "right": "temperature", "tolerance": "0.2"},
                        "measurement": {"left": "measurement", "right": "measurement", "tolerance": "0.10"}},
        "max_mismatched": 100,
    })
    result = recon.run(database, contract, None, preview_limit=1)
    assert result["status"] == "RECONCILIATION_MISMATCH"
    assert result["reconciliation"]["counts"]["INVALID_VALUE"] == 1
    assert result["reconciliation"]["counts"]["MISMATCH"] == 0
    assert all(field["invalid_value_rows"] == 1 for field in result["reconciliation"]["comparisons"].values())
    assert result["preview"]["rows"][0][1] == "INVALID_VALUE"


@pytest.mark.parametrize("domain", ["rail_schedule", "seed_bank"])
def test_cross_file_group_gate_and_source_repair(tmp_path, domain):
    left, right = tmp_path / "plan.duckdb", tmp_path / "observed.duckdb"
    region = "station" if domain == "rail_schedule" else "vault"
    for file, values in [(left, "(1,1,4),(1,2,7),(2,1,9)"),
                         (right, "(1,1,4),(1,2,8),(2,1,9),(2,2,5)")]:
        with duckdb.connect(str(file)) as db:
            db.execute(f"CREATE TABLE {domain}({region} INTEGER, slot INTEGER, quantity INTEGER)")
            db.execute(f"INSERT INTO {domain} VALUES {values}")
    side = {"table": domain, "schema_name": "main"}
    raw = {"task": "reconciliation", "left": side, "right": side,
           "keys": [{"left": region, "right": region}, {"left": "slot", "right": "slot"}],
           "comparisons": {"quantity": {"left": "quantity", "right": "quantity"}},
           "max_right_only": 1, "max_mismatched": 1, "group_gate": {"key_positions": [1], "max_right_only": 1}}
    contract = recon.ReconciliationContract.model_validate(raw)
    failed = recon.run(left, contract, None, right_database=right)
    assert failed["status"] == "RECONCILIATION_MISMATCH" and failed["source_mode"] == "cross_file"
    groups = failed["reconciliation"]["group_gate"]
    assert groups["failed_groups"] == 1
    assert groups["examples"] == [{"keys": ("1",), "left_only": 0, "right_only": 0, "mismatched": 1}]
    assert "repair" not in recon.run(left, contract, failed["sql"], right_database=right)
    candidate = failed["sql"].replace('"source_right"', '"source_left"')
    knowledge = tmp_path / "learning.sqlite3"
    assert not recon.run(left, contract, candidate, knowledge, right_database=right)["repair"]["verified"]
    assert not knowledge.exists()
    raw["group_gate"]["max_mismatched"] = 1
    contract = recon.ReconciliationContract.model_validate(raw)
    ok = recon.run(left, contract, candidate, knowledge, right_database=right, preview_limit=3)
    assert ok["status"] == "PASSED" and ok["model_calls"] == 0
    assert ok["repair"]["category"] == recon.SOURCE and ok["repair"]["affected_outputs"] == ["right_input"]
    scope = "cross_file_reconciliation"
    runner.review_repair_pattern(recon.SOURCE, True, knowledge, scope=scope)
    assert recon.approved_guidance(contract, knowledge) == []
    assert recon.approved_guidance(contract, knowledge, cross_file=True)[0]["code"] == recon.SOURCE
    # Reversing the roles is a distinct pair, even when both paths are already known.
    raw["max_left_only"] = raw["group_gate"]["max_left_only"] = 1
    reverse = recon.run(right, recon.ReconciliationContract.model_validate(raw), candidate, knowledge, right_database=left)
    assert reverse["repair"]["knowledge_status"] == "APPROVED"
    assert len(runner.list_repair_evidence(recon.SOURCE, scope, knowledge)) == 2
    with pytest.raises(ValueError, match="distinct files"):
        recon.run(left, contract, None, right_database=left)


def test_cross_file_reconciliation_api(satellite, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api

    database, raw = satellite
    second = tmp_path / "secondary.duckdb"
    with duckdb.connect(str(second)) as db:
        db.execute("CREATE TABLE archive(vehicle INTEGER, packet INTEGER, bytes BIGINT, state VARCHAR)")
        db.execute("INSERT INTO archive VALUES (1, 22, 9007199254740992, 'ok')")
    monkeypatch.setattr(runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(runner, "DEFAULT_KNOWLEDGE", tmp_path / "learning.sqlite3")
    monkeypatch.setattr(api.store, "setting", lambda _: "offline-test-token")
    client = TestClient(api.app, headers={"Authorization": "Bearer offline-test-token"})
    payload = {"dataset": database.name, "right_dataset": second.name, "contract": raw}
    response = client.post("/v1/contract-runner/run", json=payload)
    assert response.json()["reconciliation"]["counts"]["LEFT_ONLY"] == 3
    guidance = client.post("/v1/contract-runner/guidance?cross_file=true", json=raw)
    assert guidance.json() == {"scope": "cross_file_reconciliation", "guidance": []}
    assert client.post("/v1/contract-runner/run", json=payload | {"right_dataset": "missing.duckdb"}).status_code == 404

    sql = response.json()["sql"]
    candidate = sql.replace('"source_right"', '"source_left"')
    with monkeypatch.context() as patch:
        def unexpected_execution(*args):
            pytest.fail("Preflight must not run the final reconciliation")

        patch.setattr(recon, "count_differences", unexpected_execution)
        preview = client.post("/v1/contract-runner/preflight", json=payload | {"candidate": candidate})
    assert preview.status_code == 200
    report = preview.json()
    assert report["status"] == "PREFLIGHT_READY" and report["model_calls"] == 0
    assert report["draft_findings"] == [{"category": recon.SOURCE, "affected": ["right_input"], "approved_guidance": False}]
    assert not (tmp_path / "learning.sqlite3").exists()
    assert "sql" not in report and "reconciliation" not in report

    revision = report["input_revision"]
    unchanged = client.post("/v1/contract-runner/run", json=payload | {"candidate": candidate, "input_revision": revision})
    assert unchanged.status_code == 200
    changed_draft = client.post("/v1/contract-runner/run", json=payload | {"candidate": "SELECT 1", "input_revision": revision})
    assert changed_draft.status_code == 409
    with duckdb.connect(str(second)) as db:
        db.execute("INSERT INTO archive SELECT * FROM archive")
    changed_source = client.post("/v1/contract-runner/run",
                                 json=payload | {"candidate": candidate, "input_revision": revision})
    assert changed_source.status_code == 409
    assert not (tmp_path / "learning.sqlite3").exists()
    blocked = client.post("/v1/contract-runner/preflight", json=payload).json()
    assert blocked["status"] == "RECONCILIATION_INPUT_FAILED"
    assert blocked["reconciliation_inputs"]["right"]["duplicate_key_groups"] == 1


def test_course_submission_preflight_does_not_replace_final_difference_check(tmp_path):
    database = tmp_path / "course.duckdb"
    knowledge = tmp_path / "learning.sqlite3"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE submissions(id INTEGER, revision INTEGER);
            CREATE TABLE archive(id INTEGER, revision INTEGER);
            INSERT INTO submissions VALUES (1, 3);
            INSERT INTO archive VALUES (1, 2), (2, 1);
        """)
    contract = recon.ReconciliationContract.model_validate({
        "task": "reconciliation", "left": {"schema_name": "main", "table": "submissions"},
        "right": {"schema_name": "main", "table": "archive"}, "keys": [{"left": "id", "right": "id"}],
        "comparisons": {"revision": {"left": "revision", "right": "revision"}},
    })
    final = recon.run(database, contract, None)
    draft = final["sql"].replace("FULL OUTER JOIN", "LEFT JOIN")
    preflight = recon.run(database, contract, draft, knowledge, preflight=True)
    assert preflight["status"] == "PREFLIGHT_READY" and not knowledge.exists()
    assert preflight["draft_findings"][0]["category"] == recon.KEY
    assert final["status"] == "RECONCILIATION_MISMATCH"
    assert final["reconciliation"]["counts"]["RIGHT_ONLY"] == final["reconciliation"]["counts"]["MISMATCH"] == 1


def test_register_user_database_and_run_contract(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api

    registered = tmp_path / "registered"
    monkeypatch.setattr(runner, "DATASET_DIRECTORY", registered)
    monkeypatch.setattr(api.store, "setting", lambda _: "upload-fixture-token")
    source = tmp_path / "inventory.duckdb"
    with duckdb.connect(str(source)) as db:
        db.execute("CREATE TABLE records AS SELECT 3 AS quantity")
    binary = source.read_bytes()
    client = TestClient(api.app)
    path = "/v1/contract-runner/datasets"
    assert client.post(path, params={"filename": source.name}, content=binary).status_code == 401
    headers = {"Authorization": "Bearer upload-fixture-token"}
    assert client.post(path, params={"filename": source.name}, headers=headers, content=b"invalid").status_code == 422
    result = client.post(path, params={"filename": source.name}, headers=headers, content=binary)
    assert result.status_code == 201
    name = result.json()["dataset"]
    assert client.get(path, headers=headers).json()["datasets"] == [name]
    assert [file.name for file in registered.iterdir()] == [name]
    body = {"dataset": name, "preview_limit": 1, "contract": {
        "schema_name": "main", "table": "records", "fields": {"quantity": {"source": "quantity"}},
    }}
    assert client.post("/v1/contract-runner/run", headers=headers, json=body).json()["preview"]["rows"] == [["3"]]


def test_native_source_snapshot_is_private_and_exports_beyond_preview(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from platform_app import api

    monkeypatch.setattr(runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(api.store, "setting", lambda _: "snapshot-token")
    first = {"Authorization": "Bearer snapshot-token", "X-Workspace-Owner": "reader-a"}
    other = {"Authorization": "Bearer snapshot-token", "X-Workspace-Owner": "reader-b"}
    client = TestClient(api.app)
    snapshot = client.post("/v1/contract-runner/snapshot", headers=first,
                           json={"columns": ["id", "label"], "rows": [[1, "first"], [2, "second"]]})
    assert snapshot.status_code == 201
    dataset = snapshot.json()["dataset"]
    assert client.get("/v1/contract-runner/datasets", headers=other).json() == {"datasets": []}
    assert client.get("/v1/contract-runner/catalog", headers=other, params={"dataset": dataset}).status_code == 404
    payload = {"dataset": dataset, "preview_limit": 1, "capture_full_result": True, "contract": {
        "schema_name": "main", "table": "snapshot", "grain": ["id"],
        "fields": {"id": {"source": "id"}, "label": {"source": "label"}},
    }}
    assert client.post("/v1/contract-runner/run", headers=other, json=payload).status_code == 404
    report = client.post("/v1/contract-runner/run", headers=first, json=payload).json()
    assert report["status"] == "PASSED"
    assert len(report["preview"]["rows"]) == 1
    assert sorted(report["result"]["rows"]) == [["1", "first"], ["2", "second"]]

    reconciliation = {
        "task": "reconciliation", "left": {"schema_name": "main", "table": "snapshot"},
        "right": {"schema_name": "main", "table": "snapshot"},
        "keys": [{"left": "id", "right": "id"}], "comparisons": {"label": {"left": "label", "right": "label"}},
        "reject_sample_snapshots": True,
    }
    run_url = "/v1/contract-runner/run"
    blocked = client.post(run_url, headers=first, json={"dataset": dataset, "contract": reconciliation})
    assert blocked.json()["status"] == "RECONCILIATION_SNAPSHOT_INCOMPLETE"
    capture = {"columns": ["id", "label"], "rows": [[1, "first"], [2, "second"]],
               "audit_id": "d85cfd40-bf9a-4e3b-b90e-3d045d0c5a9c", "result_source": "catalog/inventory"}
    assert client.post("/v1/contract-runner/snapshot", headers=first,
                       json=capture | {"expected_rows": 3}).status_code == 422
    verified = client.post("/v1/contract-runner/snapshot", headers=first,
                           json=capture | {"expected_rows": 2}).json()
    assert verified["sample"] is False
    result = client.post(run_url, headers=first, json={"dataset": verified["dataset"], "contract": reconciliation}).json()
    assert result["status"] == "PASSED"
    assert result["source_captures"]["left"]["audit_id"] == capture["audit_id"]
    checked_dataset = verified["dataset"]
    checked_file = tmp_path / checked_dataset
    checked_input = {"dataset": checked_dataset, "contract": reconciliation}
    catalog = "/v1/contract-runner/catalog"
    assert client.get(catalog, headers=first, params={"dataset": checked_dataset}).json()["capture"] == verified["capture"]
    preflight = client.post("/v1/contract-runner/preflight", headers=first, json=checked_input).json()
    assert preflight["status"] == "PREFLIGHT_READY"
    receipt = runner.snapshot_receipt_path(checked_file)
    saved_receipt = receipt.read_text(encoding="utf-8")
    legacy = {key: value for key, value in verified["capture"].items() if key != "file_sha256"}
    receipt.write_text(json.dumps(legacy), encoding="utf-8")
    legacy_result = client.post(run_url, headers=first, json=checked_input).json()
    assert legacy_result["status"] == "RECONCILIATION_SNAPSHOT_INCOMPLETE"
    assert legacy_result["source_captures"]["left"]["reason"] == "legacy_receipt"
    receipt.write_text(saved_receipt, encoding="utf-8")
    with duckdb.connect(str(checked_file)) as db:
        db.execute("UPDATE snapshot SET label = 'changed' WHERE id = 1")
        assert db.execute("SELECT count(*) FROM snapshot").fetchone() == (2,)
    assert client.post(run_url, headers=first, json=checked_input | {
        "input_revision": preflight["input_revision"],
    }).status_code == 409
    changed = client.post(run_url, headers=first, json=checked_input).json()
    assert changed["status"] == "RECONCILIATION_SNAPSHOT_INCOMPLETE"
    assert changed["source_captures"]["left"]["reason"] == "file_changed"
    assert client.get(catalog, headers=first, params={"dataset": checked_dataset}).json()["capture"]["mode"] == "unverified"


def test_revision_guard_discards_results_when_file_changes_during_run(satellite, tmp_path, monkeypatch):
    import os

    database, raw = satellite
    knowledge = tmp_path / "learning.sqlite3"
    raw.update(max_left_only=1, max_right_only=1, max_mismatched=2)
    contract = recon.ReconciliationContract.model_validate(raw)
    draft = recon.run(database, contract, None)["sql"].replace("FULL OUTER JOIN", "INNER JOIN")
    revision = recon.run(database, contract, draft, knowledge, preflight=True)["input_revision"]
    original = recon.count_differences

    def changed_during_query(*args):
        result = original(*args)
        info = database.stat()
        os.utime(database, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000))
        return result

    monkeypatch.setattr(recon, "count_differences", changed_during_query)
    with pytest.raises(runner.InputRevisionChanged):
        recon.run(database, contract, draft, knowledge, revision=revision)
    assert not knowledge.exists()
