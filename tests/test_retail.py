import json
import shutil

import duckdb
import pytest
import yaml

from platform_app.retail import (
    RETAIL, add_status_key_candidate, apply_project_release_contract, order_status_scope, qualify_replays,
    transaction_time_release_filter,
)
from platform_app.retail_lineage import retail_field_impact
from platform_app.retail_corrections import apply_source_corrections
from platform_app.runtime.retail_gate_review import correction_targets, null_issue


def test_replay_filter_preserves_missing_keys_and_conflicting_business_values():
    model = """
        SELECT * FROM (VALUES
            (1, 'delivered', 1), (1, 'delivered', 2),
            (2, 'confirmed', 1), (2, 'cancelled', 2), (2, 'cancelled', 3),
            (NULL, 'unknown', 1), (NULL, 'unknown', 2)
        ) AS incoming(order_id, status, _loaded_at)
    """
    query = qualify_replays(model, "order_id", ["order_id", "status"], ["_loaded_at"])
    with duckdb.connect() as db:
        rows = db.execute(query + "ORDER BY order_id NULLS LAST, status, _loaded_at").fetchall()
    assert rows == [
        (1, "delivered", 2), (2, "cancelled", 3), (2, "confirmed", 1),
        (None, "unknown", 1), (None, "unknown", 2),
    ]


def test_compiled_retail_lineage_resolves_fields_and_marks_unbuilt_models():
    source, staging, mart, pending = "source.orders", "model.staging", "model.mart", "model.pending"

    def model(name, parents, sql=None):
        return {"resource_type": "model", "database": "retail", "schema": "main", "alias": name,
                "compiled_code": sql, "depends_on": {"nodes": parents}}

    manifest = {
        "sources": {source: {"database": "retail", "schema": "raw", "identifier": "orders"}},
        "nodes": {
            staging: model("staging", [source], "SELECT id, trim(status) AS source_status FROM retail.raw.orders"),
            mart: model("mart", [staging], "SELECT source_status AS final_status, id FROM retail.main.staging"),
            pending: model("pending", [staging]),
        },
    }
    catalog = {"raw.orders": {"id": "BIGINT", "status": "VARCHAR"},
               "main.staging": {"id": "BIGINT", "source_status": "VARCHAR"}}
    fields, unknown = retail_field_impact(manifest, {source}, "status", catalog)
    assert fields == ["model.mart.final_status", "model.staging.source_status"]
    assert unknown == [pending]


def test_scoped_status_model_can_build_when_legacy_single_key_test_fails(tmp_path):
    staging = tmp_path / "models/staging/legacy"
    staging.mkdir(parents=True)
    upstream = "SELECT * FROM {{ source('legacy', 'STSCOD') }}"
    (staging / "stg_legacy__stscod.sql").write_text(upstream, encoding="utf-8")
    add_status_key_candidate(tmp_path, None, replay_applied=True)
    candidate = (staging / "platform_legacy_status_by_entity.sql").read_text(encoding="utf-8")
    assert upstream in candidate
    assert "ref('stg_legacy__stscod')" not in candidate
    assert (staging / "stg_legacy__stscod.sql").read_text(encoding="utf-8") == upstream


def test_project_time_checks_and_unresolved_status_gate_preserve_blocking(tmp_path):
    models = {"ga": "stg_ga__ecom_trans", "sap": "stg_sap__vbak", "pos": "stg_pos__transactions"}
    for location in ["staging/" + system for system in (*models, "legacy", "sfdc")] + ["marts"]:
        relative = "models/" + location + "/schema.yml"
        path = tmp_path / relative
        path.parent.mkdir(parents=True)
        shutil.copyfile(RETAIL / "dbt_models_duckdb" / relative, path)
    contract = apply_project_release_contract(tmp_path)
    assert len(contract["event_checks"]) == 17
    expected_checks = {"cancelled_at": [1], "delivered_at": [2, 3], "shipped_at": [2, 3, 7]}
    sample = """(VALUES (1, ' Cancelled '), (2, 'Completed'), (3, 'delivered'),
                      (4, 'c'), (5, 'unknown'), (6, NULL), (7, 'shipped'), (8, ''), (9, 'processing'), (10, 'p'))
                AS input(id, status)"""
    with duckdb.connect() as db:
        rejected = db.execute(f"SELECT id FROM {sample} WHERE NOT ({order_status_scope()}) ORDER BY id").fetchall()
        assert [row[0] for row in rejected] == [4, 5, 6, 8, 10]
        for system, model in models.items():
            path = tmp_path / "models/staging" / system / "schema.yml"
            schema = yaml.safe_load(path.read_text(encoding="utf-8"))
            columns = {column["name"]: column for entry in schema["models"] if entry["name"] == model
                       for column in entry["columns"]}
            for name, expected in expected_checks.items():
                where = columns[name]["tests"][0]["not_null"]["config"]["where"]
                assert where == contract["event_checks"][f"not_null_{model}_{name}"]["where"]
                rows = db.execute(f"""
                    SELECT id FROM {sample} WHERE {where} ORDER BY id
                """).fetchall()
                assert [row[0] for row in rows] == expected
            status_check = f"platform_release_order_status_{model}"
            assert status_check in contract["order_status_checks"]
            assert f"WHERE NOT ({order_status_scope()})" in (
                tmp_path / "tests" / f"{status_check}.sql"
            ).read_text(encoding="utf-8")
        for check, field, excluded, retained in (
            ("not_null_stg_sap__pa0001_termination_date", "status", " A ", "terminated"),
            ("not_null_stg_sfdc__contacts_verified_at", "is_verified", "0", "1"),
            ("not_null_stg_ga__reviews_moderated_at", "status", "pending", "p"),
        ):
            where = contract["event_checks"][check]["where"]
            actual = db.execute(f"SELECT {where} FROM (VALUES (?), (?), (NULL)) t({field})",
                                [excluded, retained]).fetchall()
            assert actual == [(False,), (True,), (True,)]
        db.execute("""
            CREATE SCHEMA HR;
            CREATE TABLE HR.EMPLOYEE_POSITIONS(assignment_id VARCHAR, employee_id VARCHAR,
                position_id VARCHAR, end_date DATE);
            INSERT INTO HR.EMPLOYEE_POSITIONS VALUES
                ('open', 'e', 'p', NULL), ('closed', 'e', 'p', DATE '2026-01-01'),
                ('dup', 'e', 'p', NULL), ('dup', 'e', 'p', NULL)
        """)
        where = contract["event_checks"]["not_null_stg_sap__hrp1000_end_date"]["where"]
        result = db.execute(f"""
            SELECT rownum FROM (VALUES
                (1, ' open ', 'e', 'p'), (2, 'closed', 'e', 'p'), (3, 'dup', 'e', 'p'),
                (4, 'open', 'other', 'p'), (5, NULL, 'e', 'p')
            ) AS assignments(rownum, assignment_id, employee_id, position_id)
            WHERE {where} ORDER BY rownum
        """).fetchall()
        assert result == [(2,), (3,), (4,), (5,)]
    schema = yaml.safe_load((tmp_path / "models/marts/schema.yml").read_text(encoding="utf-8"))
    products = next(model for model in schema["models"] if model["name"] == "dim_products")
    price = next(column for column in products["columns"] if column["name"] == "unit_price")
    assert price["tests"][0] == {"not_null": {"config": {"severity": "warn"}}}
    assert "dbt_utils.accepted_range" in price["tests"][1]


def test_retail_correction_targets_exclude_non_applicable_time_fields():
    with duckdb.connect() as db:
        db.execute("""
            CREATE SCHEMA raw_pos;
            CREATE TABLE raw_pos.transactions AS
            SELECT row_number() OVER () AS _row_number, 'pos' AS _source_system, 1 AS _batch_id,
                   status AS _row_hash, status, NULL::TIMESTAMP AS cancelled_at
            FROM (VALUES ('delivered'), ('cancelled'), ('c')) AS input(status)
        """)
        issue = null_issue(db, 3, ("raw_pos", "transactions", "cancelled_at"),
                           transaction_time_release_filter("cancelled_at"))
        targets = correction_targets(db, [issue])
        already_repaired = next(row for row in targets["corrections"] if row["identity"]["_row_hash"] == "c")
        remaining = correction_targets(db, [issue], [already_repaired])
    assert issue["all_source_null_rows"] == 3
    assert issue["source_null_rows"] == 2
    assert {row["identity"]["_row_hash"] for row in targets["corrections"]} == {"cancelled", "c"}
    assert targets["rows_without_unique_identity"] == {}
    assert [row["identity"]["_row_hash"] for row in remaining["corrections"]] == ["cancelled"]
    assert remaining["rows_without_unique_identity"] == {}


def test_retail_correction_locator_uses_other_keys_when_capture_identity_is_missing():
    with duckdb.connect() as db:
        db.execute("""
            CREATE SCHEMA raw;
            CREATE TABLE raw.events AS SELECT * FROM (VALUES
                ('a', NULL, NULL, NULL, 'order-a', NULL),
                ('a', NULL, NULL, NULL, 'order-b', NULL),
                ('a', NULL, NULL, NULL, 'order-b', 9)
            ) t(_source_system, _batch_id, _row_number, _row_hash, order_id, event_id)
        """)
        issue = null_issue(db, 2, ("raw", "events", "event_id"))
        report = correction_targets(db, [issue])
    assert [x["identity"] for x in report["corrections"]] == [{"_source_system": "a", "order_id": "order-a"}]
    assert report["rows_without_unique_identity"] == {"raw.events.event_id": 1}


def test_retail_correction_locator_accepts_exact_capture_timestamp():
    with duckdb.connect() as db:
        db.execute("""
            CREATE SCHEMA raw;
            CREATE TABLE raw.events AS SELECT * FROM (VALUES
                ('sap', NULL, NULL, NULL, TIMESTAMPTZ '2026-01-01 00:00:01+00', NULL::int),
                ('sap', NULL, NULL, NULL, TIMESTAMPTZ '2026-01-01 00:00:02+00', NULL::int)
            ) t(_source_system, _batch_id, _row_number, _row_hash, _loaded_at, event_id)
        """)
        issue = null_issue(db, 2, ("raw", "events", "event_id"))
        report = correction_targets(db, [issue])
        capture_values = db.execute("SELECT _loaded_at::VARCHAR FROM raw.events ORDER BY _loaded_at").fetchall()
    assert [row["identity"]["_loaded_at"] for row in report["corrections"]] == [value for value, in capture_values]
    assert report["rows_without_unique_identity"] == {}


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_scheduled_projection_reproduces_verified_line_endings(monkeypatch, tmp_path, newline):
    from hashlib import sha256
    from platform_app import retail

    sql = ("SELECT warehouse_id, trim(warehouse_type) AS warehouse_type, "
           "trim(country_code) AS country_code FROM RAW_WMS.WAREHOUSES")
    expected = sha256(retail.warehouse_projection_text(sql).replace("\n", newline).encode()).hexdigest()
    payload = {"artifact_id": "model", "sql": sql, "snapshot_sha256": retail.RETAIL_SOURCE_SHA,
               "source_sql_sha256": sha256(sql.encode()).hexdigest(), "dbt_sql_sha256": expected}

    def fake_dbt(output, timeout, *, workspace_root, packages_from, model_sql, model_newline):
        assert model_sql == sql
        assert model_newline == newline
        return {"candidate_projection": {"sql_sha256": expected}}

    monkeypatch.setattr(retail, "run_dbt", fake_dbt)
    assert retail.replay_warehouse_projection(tmp_path, 1, payload)["scheduled_projection_artifact"] == "model"
    with pytest.raises(ValueError, match="cannot reproduce"):
        retail.replay_warehouse_projection(tmp_path, 1, {**payload, "dbt_sql_sha256": "changed"})


def test_retail_replay_corrections_reject_conflicts_before_updating(tmp_path):
    from platform_app.lever import sha256

    database = tmp_path / "retail.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE SCHEMA raw;
            CREATE TABLE raw.events AS SELECT * FROM (VALUES
                (NULL::VARCHAR, 'unit', 'sap', 'batch', '3', 'hash', 1),
                (NULL::VARCHAR, 'other', 'sap', 'batch', '3', 'hash', 2)
            ) t(code, unit, _source_system, _batch_id, _row_number, _row_hash, _loaded_at)
        """)
    review = tmp_path / "review.json"
    review.write_text(json.dumps({"snapshot_sha256": "pin", "issues": [
        {"cause": "source_null_reproduced", "source": "raw.events", "source_column": "code"},
    ]}), encoding="utf-8")
    corrections = tmp_path / "corrections.json"
    corrections.write_text(json.dumps({
        "snapshot_sha256": "pin", "review_sha256": sha256(review),
        "corrections": [{"source": "raw.events", "column": "code", "value": "G", "evidence": "reference",
                         "exact_replay_count": 2, "identity": {"_source_system": "sap", "_batch_id": "batch",
                                                               "_row_number": "3", "_row_hash": "hash"}}],
    }), encoding="utf-8")
    with pytest.raises(ValueError, match="Conflicting replay payloads"):
        apply_source_corrections(database, corrections, review, "pin")
    with duckdb.connect(str(database)) as db:
        assert db.execute("SELECT count(code) FROM raw.events").fetchone() == (0,)
        db.execute("UPDATE raw.events SET unit='unit'")
    result = apply_source_corrections(database, corrections, review, "pin")
    assert result["updated_by_field"] == {"raw.events.code": 2}


def test_retail_quality_uses_current_offline_gate_over_historical_workflow(monkeypatch, tmp_path):
    from platform_app import api
    from platform_app.lever import sha256

    def save(directory, name, payload):
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / name
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    historical = tmp_path / "workflow"
    old_quality = save(historical, "dbt_quality.json", {"statuses": {"fail": 74}})
    old_build = save(historical, "dbt_report.json", {"project_contract": {"sha256": "outdated"}})
    local = tmp_path / "workspaces/retail/project-gate-current"
    save(local, "dbt_quality.json", {"statuses": {"fail": 58}, "issues": []})
    save(local, "dbt_report.json", {
        "snapshot_sha256": api.RETAIL_SOURCE_SHA,
        "native_statuses": {"fail": 58},
        "project_contract": {"version": 5, "sha256": sha256(api.PROJECT_RELEASE_CONTRACT)},
    })
    monkeypatch.setattr(api, "ROOT", tmp_path)
    monkeypatch.setattr(api, "latest_project_path",
                        lambda actor, project, name, **options: {old_quality.name: old_quality, old_build.name: old_build}[name])
    result = api.retail_quality_details(actor="local-operator")
    assert result["report_origin"] == "local"
    assert result["project_contract_version"] == 5
    assert result["statuses"] == {"fail": 58}
