from contextlib import closing

import duckdb
import pytest
from pydantic import ValidationError

from platform_app.contract_runner import (
    ProjectionContract, approved_projection_guidance, knowledge_db, list_repair_patterns, review_repair_pattern, run,
    approved_contract_guidance, compile_relational, list_repair_evidence, profile_dataset, registered_dataset,
)


def test_profile_uses_declared_constraints_and_observed_keys(tmp_path):
    database = tmp_path / "fleet.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE depots(depot_id INTEGER PRIMARY KEY);
            CREATE TABLE inspections(check_id INTEGER PRIMARY KEY, depot_id INTEGER REFERENCES depots(depot_id),
                                     external_key VARCHAR, outcome VARCHAR);
            INSERT INTO depots VALUES (1);
            INSERT INTO inspections VALUES (1, 1, 'a', NULL), (2, 1, 'b', 'pass');
        """)
    profile = profile_dataset(database, "main", "inspections")
    assert profile["rows"] == 2
    assert profile["quality_candidates"] == {
        "declared_grain": ["check_id"], "declared_not_null": ["check_id"],
        "observed_unique_columns": ["external_key"],
    }
    assert profile["columns"][-1]["null_rows"] == 1
    assert profile["constraints"][-1]["referenced_table"] == "depots"


def test_globally_reviewed_pattern_can_transfer_to_new_contract_shape(tmp_path):
    source = tmp_path / "energy.duckdb"
    knowledge = tmp_path / "knowledge.sqlite3"
    with duckdb.connect(str(source)) as db:
        db.execute("CREATE TABLE meter(region VARCHAR, reading INTEGER); INSERT INTO meter VALUES ('north', 8)")
    fields = {"region": {"source": "region"}, "reading": {"source": "reading", "aggregate": "sum"}}
    contract = ProjectionContract(schema_name="main", table="meter", fields=fields, group_by=["region"])
    draft = compile_relational(contract).replace("sum(", "avg(")
    assert run(source, contract, draft, knowledge)["repair"]["category"] == "AGGREGATION_CONTRACT"
    review_repair_pattern("AGGREGATION_CONTRACT", True, knowledge)
    other = ProjectionContract(schema_name="main", table="meter",
                               fields={"reading": fields["reading"]}, group_by=[])
    report = run(source, other, None, knowledge, preflight=True)
    assert report["next_action"] == "verify_output"
    assert report["guidance"][0]["evidence_origin"] == "global_review"


def test_contract_checkpoint_resumes_after_interrupted_preview(tmp_path, monkeypatch):
    from platform_app import contract_runner as runner

    source = tmp_path / "laboratory.duckdb"
    knowledge = tmp_path / "repair.sqlite3"
    with duckdb.connect(str(source)) as db:
        db.execute("CREATE TABLE samples(id INTEGER); INSERT INTO samples VALUES (1), (2)")
    contract = ProjectionContract(schema_name="main", table="samples", grain=["id"],
                                  fields={"id": {"source": "id"}})
    preflight = run(source, contract, None, knowledge, preflight=True, checkpoint_scope="lab-a")

    def interrupted(*args):
        raise TimeoutError

    with monkeypatch.context() as patch:
        patch.setattr(runner, "preview_output", interrupted)
        with pytest.raises(TimeoutError):
            run(source, contract, None, knowledge, preview_limit=1, checkpoint_scope="lab-a",
                revision=preflight["input_revision"])
    resumed = run(source, contract, None, knowledge, preview_limit=1, checkpoint_scope="lab-a")
    assert resumed["resumed_stages"] == ["inputs", "output_quality"]
    assert resumed["preview"]["rows"] == [("1",)]
    other_workspace = run(source, contract, None, knowledge, checkpoint_scope="lab-b")
    assert "resumed_stages" not in other_workspace

    with duckdb.connect(str(source)) as db:
        db.execute("INSERT INTO samples VALUES (2)")
    changed = run(source, contract, None, knowledge, checkpoint_scope="lab-a")
    assert changed["status"] == "OUTPUT_CONTRACT_FAILED"
    assert "resumed_stages" not in changed


def test_validated_projection_repairs_transfer_across_domains(tmp_path):
    knowledge = tmp_path / "learning.sqlite3"
    source = tmp_path / "new_domain.duckdb"
    with duckdb.connect(str(source)) as db:
        db.execute("""
            CREATE SCHEMA fleet; CREATE SCHEMA facilities;
            CREATE TABLE fleet.inspection(asset_id INTEGER, result VARCHAR);
            INSERT INTO fleet.inspection VALUES (1, ' pass '), (2, 'review');
            CREATE TABLE facilities.sensor(device_id INTEGER, facility_id INTEGER, reading INTEGER);
            INSERT INTO facilities.sensor VALUES (1, 2, 31), (1, 4, 8), (2, 2, 11);
        """)
    fleet = ProjectionContract(schema_name="fleet", table="inspection", grain=["id"],
                              fields={"id": {"source": "asset_id"}, "result": {"source": "result", "trim": True}})
    first = run(source, fleet, "SELECT asset_id FROM fleet.inspection", knowledge)
    assert first["status"] == "PASSED" and first["model_calls"] == 0
    assert first["repair"]["knowledge_status"] == "CANDIDATE"
    assert approved_projection_guidance(knowledge) == []
    assert run(source, fleet, "SELECT asset_id FROM fleet.inspection", knowledge)["status"] == "PASSED"
    with closing(knowledge_db(knowledge)) as db, db:
        assert db.execute("SELECT verified_occurrences FROM repair_patterns").fetchone()[0] == 1
    assert list_repair_patterns(knowledge)[0]["status"] == "CANDIDATE"
    assert review_repair_pattern("PROJECTION_CONTRACT", True, knowledge) == "APPROVED"

    facilities = ProjectionContract(schema_name="facilities", table="sensor", grain=["device", "site"],
                                    fields={"device": {"source": "device_id"}, "site": {"source": "facility_id"},
                                            "value": {"source": "reading"}})
    second = run(source, facilities, "SELECT device_id FROM facilities.sensor", knowledge)
    assert second["status"] == "PASSED" and second["checks"]["rows"] == 3
    assert second["repair"]["knowledge_status"] == "APPROVED"
    assert approved_projection_guidance(knowledge)[0]["code"] == "PROJECTION_CONTRACT"
    with closing(knowledge_db(knowledge)) as db:
        assert tuple(db.execute("SELECT verified_occurrences,reuse_count FROM repair_patterns").fetchone()) == (2, 1)

    # A duplicate business key is evidence of an input/grain problem, not permission to discard rows.
    with duckdb.connect(str(source)) as db:
        db.execute("INSERT INTO facilities.sensor VALUES (1,2,55)")
    failed = run(source, facilities, "SELECT device_id FROM facilities.sensor", knowledge)
    assert failed["status"] == "OUTPUT_CONTRACT_FAILED" and failed["checks"]["duplicate_grain_groups"] == 1
    with closing(knowledge_db(knowledge)) as db:
        assert db.execute("SELECT verified_occurrences FROM repair_patterns").fetchone()[0] == 2


@pytest.fixture
def transit(tmp_path):
    database = tmp_path / "transit.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE SCHEMA transit;
            CREATE TABLE transit.transit.tickets(operator_id INTEGER, route_id INTEGER, fare INTEGER);
            CREATE TABLE transit.transit.routes(operator_id INTEGER, id INTEGER, label VARCHAR);
            INSERT INTO transit.transit.tickets VALUES (1, 4, 5), (1, 4, 7), (2, 4, 9), (1, 8, 3);
            INSERT INTO transit.transit.routes VALUES (1, 4, 'Airport'), (2, 4, 'Museum');
        """)
    contract = {
        "schema_name": "transit", "table": "tickets",
        "joins": [{
            "schema_name": "transit", "table": "routes", "alias": "route",
            "keys": [{"left": "operator_id", "right": "operator_id"}, {"left": "route_id", "right": "id"}],
        }],
        "group_by": ["route_name"],
        "fields": {
            "route_name": {"source": "label", "relation": "route"},
            "tickets": {"aggregate": "count_rows"},
            "revenue": {"source": "fare", "aggregate": "sum"},
        },
    }
    return database, contract


def test_composite_join_and_aggregation_repair(transit, tmp_path):
    database, raw = transit
    contract = ProjectionContract.model_validate(raw)
    sql = compile_relational(contract)
    knowledge = tmp_path / "learning.sqlite3"
    assert "repair" not in run(database, contract, sql, knowledge)
    joined = run(database, contract, sql.replace("LEFT JOIN", "INNER JOIN"), knowledge)
    aggregated = run(database, contract, sql.replace("sum(", "avg("), knowledge)
    assert joined["repair"]["category"] == "JOIN_CONTRACT"
    assert aggregated["repair"]["category"] == "AGGREGATION_CONTRACT"
    assert aggregated["join_checks"][0]["unmatched_left_rows"] == 1
    assert aggregated["model_calls"] == 0
    assert registered_dataset("transit.duckdb", tmp_path) == database
    with pytest.raises(LookupError):
        registered_dataset("../transit.duckdb", tmp_path)
    with duckdb.connect(str(database), read_only=True) as db:
        assert set(db.execute(aggregated["sql"]).fetchall()) == {("Airport", 2, 12), ("Museum", 1, 9), (None, 1, 3)}
    assert review_repair_pattern("JOIN_CONTRACT", True, knowledge) == "APPROVED"
    assert review_repair_pattern("AGGREGATION_CONTRACT", False, knowledge) == "REJECTED"
    assert approved_projection_guidance(knowledge) == []

    # The approved join repair matches another business domain with different schemas and keys.
    other_database = tmp_path / "energy.duckdb"
    with duckdb.connect(str(other_database)) as db:
        db.execute("CREATE TABLE readings(meter INTEGER, kwh INTEGER); INSERT INTO readings VALUES (2, 50)")
        db.execute("CREATE TABLE meters(id INTEGER, zone VARCHAR); INSERT INTO meters VALUES (2, 'North')")
    other = ProjectionContract.model_validate({
        "schema_name": "main", "table": "readings", "group_by": ["zone"],
        "joins": [{"schema_name": "main", "table": "meters", "alias": "meter", "keys": [{"left": "meter", "right": "id"}]}],
        "fields": {"zone": {"source": "zone", "relation": "meter"}, "total": {"source": "kwh", "aggregate": "sum"}},
    })
    other_sql = compile_relational(other)
    assert run(other_database, other, other_sql.replace("LEFT JOIN", "INNER JOIN"), knowledge)["repair"][
        "knowledge_status"
    ] == "APPROVED"
    assert run(other_database, other, other_sql.replace("sum(", "avg("), knowledge)["repair"][
        "knowledge_status"
    ] == "REJECTED"
    patterns = {pattern["code"]: pattern for pattern in list_repair_patterns(knowledge)}
    assert patterns["JOIN_CONTRACT"]["reuse_count"] == 1
    assert patterns["AGGREGATION_CONTRACT"]["reuse_count"] == 0


def test_join_failures_do_not_create_learning(transit, tmp_path):
    database, raw = transit
    raw["joins"][0]["require_match"] = True
    contract = ProjectionContract.model_validate(raw)
    knowledge = tmp_path / "learning.sqlite3"
    candidate = "SELECT 1"
    unmatched = run(database, contract, candidate, knowledge)
    assert unmatched["status"] == "JOIN_DATA_CONTRACT_FAILED"
    assert unmatched["join_checks"][0]["unmatched_left_rows"] == 1

    with duckdb.connect(str(database)) as db:
        db.execute("INSERT INTO transit.transit.routes VALUES (1, 4, 'Second label')")
    duplicate = run(database, contract, candidate, knowledge)
    assert duplicate["status"] == "JOIN_DATA_CONTRACT_FAILED"
    assert duplicate["join_checks"][0]["duplicate_right_key_groups"] == 1

    raw["joins"][0]["keys"][1]["right"] = "label"
    invalid = run(database, ProjectionContract.model_validate(raw), candidate, knowledge)
    assert invalid["status"] == "SOURCE_CONTRACT_FAILED"
    assert invalid["source_checks"]["invalid_join_keys"] == [{"join": "route", "left": "route_id", "right": "label"}]
    assert list_repair_patterns(knowledge) == []

    raw["joins"][0]["where"] = "ignored by older contracts"
    with pytest.raises(ValidationError, match="extra_forbidden"):
        ProjectionContract.model_validate(raw)


def test_filtered_join_repairs_all_findings_and_keeps_preview_out_of_evidence(transit, tmp_path):
    database, raw = transit
    raw["joins"][0]["require_match"] = True
    raw["filters"] = [{"column": "fare", "op": "gte", "values": [5]}]
    raw["min_input_rows"] = 3
    raw["min_rows"] = 2
    contract = ProjectionContract.model_validate(raw)
    sql = compile_relational(contract)
    draft = sql.replace("LEFT JOIN", "INNER JOIN").replace(">= 5", "> 5").replace("sum(", "avg(")
    knowledge = tmp_path / "learning.sqlite3"
    result = run(database, contract, draft, knowledge, preview_limit=1)
    assert result["status"] == "PASSED"
    assert result["input_checks"]["qualified_rows"] == 3
    assert result["join_checks"][0]["unmatched_left_rows"] == 0
    assert result["preview"]["rows"] == [("Airport", "2", "12")]
    assert result["preview"]["limited"]
    assert [item["category"] for item in result["repairs"]] == [
        "JOIN_CONTRACT", "FILTER_CONTRACT", "AGGREGATION_CONTRACT",
    ]
    assert all(item["knowledge_status"] == "CANDIDATE" for item in result["repairs"])
    run(database, contract, draft, knowledge)
    assert {pattern["verified_occurrences"] for pattern in list_repair_patterns(knowledge)} == {1}


def test_library_date_text_null_and_empty_input_contracts(tmp_path):
    database = tmp_path / "library.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE loans(branch VARCHAR, checkout DATE, fee DECIMAL(9,2), returned BOOLEAN);
            INSERT INTO loans VALUES
              ('King''s Cross', '2026-02-01', NULL, true),
              ('King''s Cross', '2026-01-31', 8.75, true),
              ('King''s Cross', '2026-02-02', 7.00, false),
              ('Central', '2026-02-01', 9.50, true)
        """)
    raw = {
        "schema_name": "main", "table": "loans",
        "fields": {
            "loans": {"aggregate": "count_rows"},
            "fees": {"source": "fee", "aggregate": "sum", "zero_if_empty": True},
            "observed_fees": {"source": "fee", "aggregate": "sum"},
        },
        "filters": [
            {"column": "checkout", "op": "gte", "values": ["2026-02-01"]},
            {"column": "branch", "op": "in", "values": ["King's Cross"]},
            {"column": "returned", "op": "eq", "values": [True]},
            {"column": "fee", "op": "is_null"},
        ],
        "min_input_rows": 1,
    }
    result = run(database, ProjectionContract.model_validate(raw), None, preview_limit=2)
    assert result["status"] == "PASSED"
    assert result["preview"]["rows"] == [("1", "0.00", None)]
    raw["filters"][0]["values"] = ["2026-02-30"]
    invalid = run(database, ProjectionContract.model_validate(raw), None)
    assert invalid["status"] == "SOURCE_CONTRACT_FAILED"
    assert invalid["source_checks"]["invalid_filters"] == [{"index": 0, "column": "checkout", "type": "DATE"}]
    raw["filters"][0]["values"] = ["2026-03-01"]
    short = run(database, ProjectionContract.model_validate(raw), "SELECT 1", preview_limit=2)
    assert short["status"] == "INPUT_CONTRACT_FAILED" and "preview" not in short
    raw["min_input_rows"] = 0
    raw["min_rows"] = 2
    output = run(database, ProjectionContract.model_validate(raw), None, preview_limit=2)
    assert output["status"] == "OUTPUT_CONTRACT_FAILED"
    assert output["checks"]["rows"] == 1 and "preview" not in output


def test_parcel_metrics_repair_check_counts_and_keep_shared_population(tmp_path):
    database = tmp_path / "parcel.duckdb"
    knowledge = tmp_path / "learning.sqlite3"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE parcels(hub VARCHAR, scanner_id INTEGER, state VARCHAR, mass INTEGER);
            CREATE TABLE scanners(id INTEGER, active BOOLEAN);
            INSERT INTO scanners VALUES (1, true), (2, false);
            INSERT INTO parcels VALUES
                ('North', 1, 'delivered', 5), ('North', 2, 'delivered', 7),
                ('North', 3, 'pending', 3), ('South', 1, 'pending', 9);
        """)
    conditions = [{"column": "state", "op": "eq", "values": ["delivered"]},
                  {"relation": "scanner", "column": "active", "op": "eq", "values": [True]}]
    raw = {
        "schema_name": "main", "table": "parcels", "group_by": ["hub"],
        "joins": [{"schema_name": "main", "table": "scanners", "alias": "scanner",
                   "keys": [{"left": "scanner_id", "right": "id"}]}],
        "fields": {
            "hub": {"source": "hub"}, "total": {"aggregate": "count_rows"},
            "completed": {"aggregate": "count_rows", "conditions": conditions},
            "shipped_mass": {"aggregate": "sum", "source": "mass", "conditions": conditions, "zero_if_empty": True},
        },
        "metric_checks": {"subset_of_all": {"left": "completed", "right": "total", "op": "lte"}},
    }
    contract = ProjectionContract.model_validate(raw)
    sql = compile_relational(contract)
    reordered = contract.model_copy(deep=True)
    for field in reordered.fields.values():
        field.conditions.reverse()
    assert "repairs" not in run(database, contract, compile_relational(reordered), knowledge)
    draft = sql.replace("'delivered'", "'pending'").replace("sum(", "avg(")
    result = run(database, contract, draft, knowledge, preview_limit=2)
    assert result["status"] == "PASSED" and result["model_calls"] == 0
    assert result["join_checks"][0]["unmatched_left_rows"] == 1
    assert result["checks"]["metric_violations"] == {"subset_of_all": 0}
    assert result["preview"]["rows"] == [("North", "3", "1", "5"), ("South", "1", "0", "0")]
    assert [item["category"] for item in result["repairs"]] == ["METRIC_FILTER_CONTRACT", "AGGREGATION_CONTRACT"]
    assert result["repairs"][0]["affected_outputs"] == ["completed", "shipped_mass"]
    assert result["repairs"][0]["scope"] == "conditional_aggregate"

    raw["metric_checks"]["subset_of_all"]["op"] = "gte"
    failed = run(database, ProjectionContract.model_validate(raw), draft, knowledge, preview_limit=2)
    assert failed["status"] == "OUTPUT_CONTRACT_FAILED"
    assert failed["checks"]["metric_violations"] == {"subset_of_all": 2}
    assert all(not item["verified"] for item in failed["repairs"]) and "preview" not in failed
    assert {item["verified_occurrences"] for item in list_repair_patterns(knowledge)} == {1}

    conditions[1]["values"] = ["true"]
    invalid = run(database, ProjectionContract.model_validate(raw), None)
    assert invalid["status"] == "SOURCE_CONTRACT_FAILED"
    assert [item["output"] for item in invalid["source_checks"]["invalid_metric_conditions"]] == [
        "completed", "shipped_mass",
    ]


def test_museum_and_conservation_reviews_isolate_aggregate_scopes(tmp_path):
    knowledge = tmp_path / "learning.sqlite3"
    museum = tmp_path / "museum.duckdb"
    conservation = tmp_path / "conservation.duckdb"
    for database, table in [(museum, "admissions"), (conservation, "samples")]:
        with duckdb.connect(str(database)) as db:
            db.execute(f"CREATE TABLE {table}(area VARCHAR, verified BOOLEAN, amount INTEGER)")
            db.execute(f"INSERT INTO {table} VALUES ('east', true, 3), ('east', false, 4)")

    def run_case(database, table, conditional):
        metric = {"aggregate": "sum", "source": "amount"}
        if conditional:
            metric["conditions"] = [{"column": "verified", "op": "eq", "values": [True]}]
        contract = ProjectionContract(schema_name="main", table=table, group_by=["area"],
                                      fields={"area": {"source": "area"}, "units": metric})
        draft = compile_relational(contract).replace("sum(", "avg(")
        return run(database, contract, draft, knowledge)["repair"]

    assert run_case(museum, "admissions", True)["knowledge_status"] == "CANDIDATE"
    assert run_case(museum, "admissions", False)["knowledge_status"] == "CANDIDATE"
    code = "AGGREGATION_CONTRACT"
    assert review_repair_pattern(code, True, knowledge, scope="conditional_aggregate") == "APPROVED"
    assert review_repair_pattern(code, False, knowledge, scope="grouped_aggregate") == "REJECTED"
    approved = run_case(conservation, "samples", True)
    rejected = run_case(conservation, "samples", False)
    assert approved["knowledge_status"] == "APPROVED" and approved["approved_guidance"]
    assert rejected["knowledge_status"] == "REJECTED" and "approved_guidance" not in rejected
    pattern = list_repair_patterns(knowledge)[0]
    assert pattern["status"] == "CANDIDATE"
    scopes = {item["scope"]: item for item in pattern["scopes"]}
    assert scopes["conditional_aggregate"]["reuse_count"] == 1
    assert scopes["grouped_aggregate"]["reuse_count"] == 0
    assert [item["status"] for item in pattern["history"]] == ["REJECTED", "APPROVED"]
    with pytest.raises(LookupError):
        review_repair_pattern(code, True, knowledge, scope="projection")


def test_theater_ratio_repairs_named_output_at_group_grain(tmp_path):
    database = tmp_path / "theater.duckdb"
    knowledge = tmp_path / "learning.sqlite3"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE performances(stage VARCHAR, capacity INTEGER, sold INTEGER);
            INSERT INTO performances VALUES ('main', 100, 20), ('main', 200, 160), ('studio', 0, 0);
        """)
    contract_data = {
        "schema_name": "main", "table": "performances", "group_by": ["stage"],
        "fields": {
            "stage": {"source": "stage"}, "capacity": {"source": "capacity", "aggregate": "sum"},
            "sold": {"source": "sold", "aggregate": "sum"},
        },
        "ratios": {
            "occupancy": {"numerator": "sold", "denominator": "capacity", "unit": "percent", "zero_denominator": "zero"},
            "occupancy_fraction": {"numerator": "sold", "denominator": "capacity", "zero_denominator": "null"},
        },
        "metric_checks": {"rate_order": {"left": "occupancy_fraction", "right": "occupancy", "op": "lte", "allow_null": True}},
    }
    contract = ProjectionContract.model_validate(contract_data)
    sql = compile_relational(contract)
    assert "repair" not in run(database, contract, sql, knowledge)
    draft = sql.replace("* 100.0", "* 10.0").replace('sum("base"."sold")', 'avg("base"."sold")')
    report = run(database, contract, draft, knowledge, preview_limit=5)
    assert report["status"] == "PASSED" and report["model_calls"] == 0
    assert report["preview"]["columns"] == ["stage", "capacity", "sold", "occupancy", "occupancy_fraction"]
    assert report["preview"]["rows"] == [("main", "300", "180", "60.0", "0.6"), ("studio", "0", "0", "0.0", None)]
    assert report["checks"]["ratio_checks"]["occupancy"]["zero_denominator_rows"] == 1
    assert report["repair"]["affected_outputs"] == ["occupancy"]
    assert [item["category"] for item in report["repairs"]] == ["RATIO_CONTRACT", "AGGREGATION_CONTRACT"]
    assert report["repair"]["evidence_kind"] == "NEW_SOURCE"
    assert run(database, contract, draft, knowledge)["repair"]["evidence_kind"] == "REPLAY"
    with duckdb.connect(str(database)) as db:
        db.execute("INSERT INTO performances VALUES ('new stage', 100, 60)")
    assert run(database, contract, draft, knowledge)["repair"]["evidence_kind"] == "ADDITIONAL_CHECK"
    contract_data["ratios"]["occupancy"]["zero_denominator"] = "fail"
    blocked = run(database, ProjectionContract.model_validate(contract_data), draft, knowledge, preview_limit=5)
    assert blocked["status"] == "OUTPUT_CONTRACT_FAILED"
    assert "preview" not in blocked and all(not item["verified"] for item in blocked["repairs"])
    assert {item["verified_occurrences"] for item in list_repair_patterns(knowledge)} == {2}


def test_materials_ratio_transfer_and_nonfinite_gate(tmp_path):
    knowledge = tmp_path / "learning.sqlite3"
    confirmed = tmp_path / "plant_a.duckdb"
    fresh = tmp_path / "plant_b.duckdb"
    for database in (confirmed, fresh):
        with duckdb.connect(str(database)) as db:
            db.execute("CREATE TABLE materials(recovered DOUBLE, processed DOUBLE)")
            db.execute("INSERT INTO materials VALUES (15, 20)")
    contract = ProjectionContract(
        schema_name="main", table="materials",
        fields={"recovered": {"source": "recovered", "aggregate": "sum"},
                "processed": {"source": "processed", "aggregate": "sum"}},
        ratios={"yield": {"numerator": "recovered", "denominator": "processed", "zero_denominator": "fail"}},
    )
    draft = compile_relational(contract).replace('nullif("metrics"."processed", 0)', 'nullif("metrics"."recovered", 0)')
    assert run(confirmed, contract, draft, knowledge)["repair"]["knowledge_status"] == "CANDIDATE"
    review_repair_pattern("RATIO_CONTRACT", True, knowledge, scope="ratio_aggregate")
    reused = run(fresh, contract, draft, knowledge)
    assert reused["repair"]["knowledge_status"] == "APPROVED"
    assert reused["repair"]["evidence_kind"] == "NEW_SOURCE"
    scoped = list_repair_patterns(knowledge)[0]["scopes"][0]
    assert scoped["verified_sources"] == 2
    assert scoped["approved_sources"] == 1
    assert scoped["verified_occurrences"] == 1  # Both sources produced the same verification summary.
    with duckdb.connect(str(fresh)) as db:
        db.execute("UPDATE materials SET recovered=1e308, processed=1e-308")
    invalid = run(fresh, contract, draft, knowledge, preview_limit=2)
    assert invalid["status"] == "OUTPUT_CONTRACT_FAILED" and "preview" not in invalid
    assert invalid["checks"]["ratio_checks"]["yield"]["non_finite_rows"] == 1
    with duckdb.connect(str(fresh)) as db:
        db.execute("UPDATE materials SET recovered=2, processed='Infinity'::DOUBLE")
    invalid_operands = run(fresh, contract, draft, knowledge)
    assert invalid_operands["status"] == "OUTPUT_CONTRACT_FAILED"
    assert invalid_operands["checks"]["ratio_checks"]["yield"]["non_finite_operand_rows"] == 1


def test_ocean_buoy_period_boundaries_and_missing_group(tmp_path):
    database = tmp_path / "ocean.duckdb"
    knowledge = tmp_path / "learning.sqlite3"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE buoy(site VARCHAR, taken_at TIMESTAMP, reading INTEGER, usable BOOLEAN);
            INSERT INTO buoy VALUES
                ('north', '2024-01-31 23:59:59', 1000, true),
                ('north', '2024-02-01 00:00:00', 3, true),
                ('north', '2024-02-29 23:59:59.999999', 4, true),
                ('north', '2024-03-01 00:00:00', 9, true),
                ('north', '2024-03-31 23:59:59', 99, false),
                ('north', '2024-04-01 00:00:00', 1000, true),
                ('south', '2024-03-01 00:00:00', 5, true);
        """)
    period = {
        "column": "taken_at", "baseline": {"start": "2024-02-01", "end": "2024-03-01"},
        "comparison": {"start": "2024-03-01", "end": "2024-04-01"}, "metrics": ["reading_sum"],
        "require_both": False,
    }
    contract_data = {
        "schema_name": "main", "table": "buoy", "group_by": ["site"], "fields": {
            "site": {"source": "site"},
            "reading_sum": {"source": "reading", "aggregate": "sum", "zero_if_empty": True,
                            "conditions": [{"column": "usable", "op": "eq", "values": [True]}]},
        }, "periods": period,
    }
    contract = ProjectionContract.model_validate(contract_data)
    canonical = compile_relational(contract)
    assert "repair" not in run(database, contract, canonical)
    draft = canonical.replace("DATE '2024-03-01'", "DATE '2024-03-02'")
    report = run(database, contract, draft, knowledge, preview_limit=5)
    assert report["status"] == "PASSED" and report["model_calls"] == 0
    assert report["input_checks"]["baseline_rows"] == 2 and report["input_checks"]["comparison_rows"] == 3
    assert report["preview"]["rows"] == [("north", "16", "2", "2", "7", "9", "2"), ("south", "5", "0", "1", None, "5", None)]
    assert report["checks"]["period_checks"]["baseline_empty_groups"] == 1
    assert [repair["category"] for repair in report["repairs"]] == ["PERIOD_COMPARISON_CONTRACT"]
    assert "reading_sum_delta" in report["repair"]["affected_outputs"]
    period["require_both"] = True
    blocked = run(database, ProjectionContract.model_validate(contract_data), draft, knowledge, preview_limit=5)
    assert blocked["status"] == "OUTPUT_CONTRACT_FAILED" and "preview" not in blocked
    assert list_repair_patterns(knowledge)[0]["verified_occurrences"] == 1
    with duckdb.connect(str(database)) as db:
        db.execute("ALTER TABLE buoy ADD COLUMN taken_tz TIMESTAMPTZ")
    period["column"] = "taken_tz"
    invalid = run(database, ProjectionContract.model_validate(contract_data), None)
    assert invalid["status"] == "SOURCE_CONTRACT_FAILED"
    assert invalid["source_checks"]["invalid_period_column"][0]["column"] == "taken_tz"
    period["comparison"]["start"] = "2024-02-28"
    with pytest.raises(ValidationError, match="Baseline must finish"):
        ProjectionContract.model_validate(contract_data)


def test_period_guidance_requires_verified_scope_and_can_inherit_again(tmp_path):
    knowledge = tmp_path / "learning.sqlite3"
    databases = [(tmp_path / "instruments.duckdb", "runs", "completed_on"),
                 (tmp_path / "archives.duckdb", "scans", "scanned_on")]
    for database, table, column in databases:
        with duckdb.connect(str(database)) as db:
            db.execute(f"CREATE TABLE {table}({column} DATE)")
            db.execute(f"INSERT INTO {table} VALUES ('2024-02-13'), ('2024-03-15')")

    def contract_for(table, column):
        return ProjectionContract(
            schema_name="main", table=table, fields={"activities": {"aggregate": "count_rows"}},
            periods={"column": column, "baseline": {"start": "2024-02-01", "end": "2024-03-01"},
                     "comparison": {"start": "2024-03-01", "end": "2024-04-01"}, "metrics": ["activities"]},
        )

    first, table, column = databases[0]
    first_contract = contract_for(table, column)
    assert approved_contract_guidance(first_contract, knowledge) == []
    assert not knowledge.exists()
    sql = compile_relational(first_contract).replace("DATE '2024-04-01'", "DATE '2024-03-20'")
    assert run(first, first_contract, sql, knowledge)["status"] == "PASSED"
    assert approved_contract_guidance(first_contract, knowledge) == []
    code, scope = "PERIOD_COMPARISON_CONTRACT", "period_comparison"
    review_repair_pattern(code, True, knowledge, scope=scope)
    second, table, column = databases[1]
    second_contract = contract_for(table, column)
    assert [item["code"] for item in approved_contract_guidance(second_contract, knowledge)] == [code]
    assert approved_contract_guidance(second_contract.model_copy(update={"periods": None}), knowledge) == []
    repeat = compile_relational(second_contract).replace("DATE '2024-04-01'", "DATE '2024-03-20'")
    assert run(second, second_contract, repeat, knowledge)["repair"]["knowledge_status"] == "APPROVED"
    review_repair_pattern(code, False, knowledge, scope=scope)
    review_repair_pattern(code, True, knowledge)
    assert approved_contract_guidance(second_contract, knowledge) == []
    assert review_repair_pattern(code, None, knowledge, scope=scope) == "APPROVED"
    assert approved_contract_guidance(second_contract, knowledge)[0]["code"] == code
    assert list_repair_patterns(knowledge)[0]["history"][0]["status"] == "INHERITED"
    with duckdb.connect(str(second)) as db:
        db.execute("DELETE FROM scans WHERE scanned_on < DATE '2024-03-01'")
    empty = run(second, second_contract, repeat, knowledge)
    assert empty["status"] == "INPUT_CONTRACT_FAILED"
    assert empty["input_checks"]["missing_required_period"]


@pytest.fixture
def irrigation(tmp_path):
    database = tmp_path / "irrigation.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE readings(id INTEGER, district INTEGER, meter INTEGER, sampled DATE);
            CREATE TABLE rules(district INTEGER, meter INTEGER, starts DATE, ends DATE, rate INTEGER);
            INSERT INTO readings VALUES (1, 1, 2, '2024-01-31'), (2, 1, 2, '2024-02-01'),
                (3, 2, 2, '2024-02-01'), (4, 1, 2, '2023-12-31'), (5, 1, 2, NULL);
            INSERT INTO rules VALUES (1, 2, '2024-01-01', '2024-02-01', 10),
                (1, 2, '2024-02-01', NULL, 20), (2, 2, '2024-01-01', NULL, 30);
        """)
    return database, {
        "schema_name": "main", "table": "readings", "grain": ["id"],
        "fields": {"id": {"source": "id"}, "rate": {"source": "rate", "relation": "rule"}},
        "joins": [{
            "schema_name": "main", "table": "rules", "alias": "rule",
            "keys": [{"left": "district", "right": "district"}, {"left": "meter", "right": "meter"}],
            "validity": {"event_time": "sampled", "valid_from": "starts", "valid_to": "ends"},
        }],
    }


def test_irrigation_temporal_join_repairs_boundary_and_audits_source(irrigation, tmp_path):
    database, raw = irrigation
    contract = ProjectionContract.model_validate(raw)
    canonical = compile_relational(contract)
    assert "repair" not in run(database, contract, canonical)
    reordered = contract.model_copy(deep=True)
    reordered.joins[0].keys.reverse()
    assert "repair" not in run(database, contract, compile_relational(reordered))
    draft = canonical.replace('< "rule"."ends"', '<= "rule"."ends"')
    knowledge = tmp_path / "learning.sqlite3"
    result = run(database, contract, draft, knowledge, preview_limit=5)
    assert result["status"] == "PASSED" and result["model_calls"] == 0
    assert result["preview"]["rows"] == [("1", "10"), ("2", "20"), ("3", "30"), ("4", None), ("5", None)]
    assert result["join_checks"][0]["validity"]["no_active_version_rows"] == 1
    assert result["join_checks"][0]["validity"]["invalid_event_time_rows"] == 1
    assert result["join_checks"][0]["input_rows"] == 5
    assert result["repair"]["affected_joins"] == ["rule"]
    code, scope = "TEMPORAL_JOIN_CONTRACT", "temporal_join"
    assert [repair["category"] for repair in result["repairs"]] == [code]
    evidence = list_repair_evidence(code, scope, knowledge, limit=1)
    assert len(evidence[0]["source_sha256"]) == len(evidence[0]["evidence_sha256"]) == 64
    assert not evidence[0]["approved_match"]
    assert run(database, contract, draft, knowledge)["repair"]["evidence_kind"] == "REPLAY"
    assert list_repair_evidence(code, scope, knowledge) == evidence

    raw["joins"][0]["require_match"] = True
    failed = run(database, ProjectionContract.model_validate(raw), draft, knowledge, preview_limit=5)
    assert failed["status"] == "JOIN_DATA_CONTRACT_FAILED" and "preview" not in failed
    assert failed["join_checks"][0]["unmatched_left_rows"] == 2
    assert list_repair_evidence(code, scope, knowledge) == evidence


def test_temporal_join_rejects_nested_overlaps_invalid_bounds_and_mixed_types(irrigation, tmp_path):
    database, raw = irrigation
    knowledge = tmp_path / "learning.sqlite3"
    contract = ProjectionContract.model_validate(raw)
    with duckdb.connect(str(database)) as db:
        db.execute("INSERT INTO rules VALUES (1, 2, '2024-01-03', '2024-01-04', 88),"
                   "(1, 2, '2024-01-20', '2024-01-22', 99), (1, 2, '2024-03-01', NULL, 70)")
    nested = run(database, contract, "SELECT 1", knowledge)
    assert nested["status"] == "JOIN_DATA_CONTRACT_FAILED"
    assert nested["join_checks"][0]["validity"]["overlapping_history_rows"] == 3
    with duckdb.connect(str(database)) as db:
        db.execute("INSERT INTO rules VALUES (3, 2, '2024-01-02', '2024-01-01', 80), (4, 2, NULL, NULL, 90)")
        db.execute("ALTER TABLE readings ADD COLUMN sampled_tz TIMESTAMPTZ")
    invalid = run(database, contract, "SELECT 1", knowledge)
    assert invalid["join_checks"][0]["validity"]["invalid_history_rows"] == 2
    assert invalid["join_checks"][0]["validity"]["overlapping_history_rows"] is None
    raw["joins"][0]["validity"]["event_time"] = "sampled_tz"
    bad_type = run(database, ProjectionContract.model_validate(raw), None, knowledge)
    assert bad_type["status"] == "SOURCE_CONTRACT_FAILED"
    assert bad_type["source_checks"]["invalid_validity_columns"][0]["types"]["valid_from"] == "DATE"
    assert not knowledge.exists()


def test_temporal_knowledge_transfers_to_media_licensing(irrigation, tmp_path):
    first, raw = irrigation
    knowledge = tmp_path / "learning.sqlite3"
    contract = ProjectionContract.model_validate(raw)
    assert run(first, contract, compile_relational(contract).replace('>= "rule"."starts"', '> "rule"."starts"'),
               knowledge)["status"] == "PASSED"
    code, scope = "TEMPORAL_JOIN_CONTRACT", "temporal_join"
    review_repair_pattern(code, True, knowledge, scope=scope)

    media = tmp_path / "media.duckdb"
    with duckdb.connect(str(media)) as db:
        db.execute("""
            CREATE TABLE plays(asset_id INTEGER, viewed_at TIMESTAMPTZ);
            CREATE TABLE rights(asset_id INTEGER, start_at TIMESTAMPTZ, end_at TIMESTAMPTZ, bundle VARCHAR);
            INSERT INTO rights VALUES
                (9, '2024-02-01 00:00:00+00', '2024-03-01 00:00:00+00', 'trial'),
                (9, '2024-03-01 00:00:00+00', NULL, 'annual');
            INSERT INTO plays VALUES (9, '2024-02-29 19:00:00-05');
        """)
    target = ProjectionContract.model_validate({
        "schema_name": "main", "table": "plays",
        "fields": {"bundle": {"source": "bundle", "relation": "license"}},
        "joins": [{"schema_name": "main", "table": "rights", "alias": "license", "require_match": True,
                   "keys": [{"left": "asset_id", "right": "asset_id"}],
                   "validity": {"event_time": "viewed_at", "valid_from": "start_at", "valid_to": "end_at"}}],
    })
    assert [item["code"] for item in approved_contract_guidance(target, knowledge)] == [code]
    plain = target.model_copy(update={"joins": [target.joins[0].model_copy(update={"validity": None})]})
    assert approved_contract_guidance(plain, knowledge) == []
    draft = compile_relational(target).replace('>= "license"."start_at"', '> "license"."start_at"')
    report = run(media, target, draft, knowledge, preview_limit=1)
    assert report["preview"]["rows"] == [("annual",)]
    assert report["repair"]["knowledge_status"] == "APPROVED"
    evidence = list_repair_evidence(code, scope, knowledge)
    assert [item["approved_match"] for item in evidence] == [True, False]
    assert len({item["source_sha256"] for item in evidence}) == 2


def test_workbench_contract_api(transit, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api, contract_runner

    database, raw = transit
    monkeypatch.setattr(api.store, "setting", lambda _: "offline-test-token")
    monkeypatch.setattr(contract_runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(contract_runner, "DEFAULT_KNOWLEDGE", tmp_path / "learning.sqlite3")
    client = TestClient(api.app)
    assert client.get("/v1/contract-runner/datasets").status_code == 401
    headers = {"Authorization": "Bearer offline-test-token"}
    datasets = client.get("/v1/contract-runner/datasets", headers=headers).json()
    assert datasets == {"datasets": [database.name]}
    catalog = client.get("/v1/contract-runner/catalog", params={"dataset": database.name}, headers=headers).json()
    assert catalog["tables"][0]["columns"][-1] == {"name": "label", "type": "VARCHAR"}
    profile_url = "/v1/contract-runner/profile"
    table_input = {"dataset": database.name, "schema_name": raw["schema_name"], "table": raw["table"]}
    assert client.post(profile_url, json=table_input).status_code == 401
    assert client.post(profile_url, headers=headers, json=table_input).json()["rows"] > 0
    assert client.post(profile_url, headers=headers, json=table_input | {"table": "missing"}).status_code == 404
    payload = {"dataset": database.name, "contract": raw, "preview_limit": 1}
    response = client.post("/v1/contract-runner/run", headers=headers, json=payload)
    assert response.status_code == 200 and response.json()["status"] == "PASSED"
    assert response.json()["preview"]["rows"] == [["Airport", "2", "12"]]
    response = client.post("/v1/contract-runner/run", headers=headers, json=payload | {"preview_limit": 51})
    assert response.status_code == 422
    response = client.post("/v1/contract-runner/run", headers=headers, json={"dataset": "other.duckdb", "contract": raw})
    assert response.status_code == 404

    repairable = payload | {"candidate": compile_relational(ProjectionContract.model_validate(raw)).replace(
        "LEFT JOIN", "INNER JOIN")}
    response = client.post("/v1/contract-runner/run", headers=headers, json=repairable)
    assert response.json()["repair"]["scope"] == "grouped_aggregate"
    decision = client.post("/v1/knowledge/repair-patterns/JOIN_CONTRACT/decision", headers=headers,
                           json={"approved": True, "scope": "grouped_aggregate"})
    assert decision.status_code == 200
    patterns = client.get("/v1/knowledge/repair-patterns", headers=headers).json()
    assert patterns[0]["scopes"][0]["effective_status"] == "APPROVED"
    evidence_url = "/v1/knowledge/repair-patterns/JOIN_CONTRACT/evidence"
    assert client.get(evidence_url, params={"scope": "grouped_aggregate"}).status_code == 401
    evidence = client.get(evidence_url, headers=headers, params={"scope": "grouped_aggregate", "limit": 1}).json()
    assert len(evidence["evidence"]) == 1
    assert set(evidence["evidence"][0]) == {"source_sha256", "evidence_sha256", "verified_at", "approved_match"}
    matched = client.post("/v1/contract-runner/guidance", headers=headers, json=raw).json()
    assert [item["code"] for item in matched["guidance"]] == ["JOIN_CONTRACT"]
    inherited = client.post("/v1/knowledge/repair-patterns/JOIN_CONTRACT/decision", headers=headers,
                            json={"approved": None, "scope": "grouped_aggregate"})
    assert inherited.json()["status"] == "CANDIDATE"
    assert client.post("/v1/contract-runner/guidance", headers=headers, json=raw).json()["guidance"] == []

    before = client.post("/v1/contract-runner/preflight", headers=headers, json=repairable).json()
    assert before["status"] == "PREFLIGHT_READY"
    assert before["draft_findings"] == [{"category": "JOIN_CONTRACT", "affected": [], "approved_guidance": False}]
    decision = client.post("/v1/knowledge/repair-patterns/JOIN_CONTRACT/decision", headers=headers,
                           json={"approved": True, "scope": "grouped_aggregate"})
    assert decision.status_code == 200
    after = client.post("/v1/contract-runner/preflight", headers=headers, json=repairable).json()
    assert after["draft_findings"][0]["approved_guidance"]
    assert client.get("/v1/knowledge/repair-patterns", headers=headers).json()[0]["verified_occurrences"] == 1
