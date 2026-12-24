import json
from pathlib import Path
import subprocess
import sys

import duckdb

from platform_app.harbor_contract import (
    COHORT_OUTPUT_CHECK, DBT_MISSING_PREREQUISITES, DBT_NULL_CONTRACT_CHECK, DBT_REPAIR_INPUTS,
    DEFERRED_REVENUE_CHECK, LEDGER_OUTPUT_CHECK,
    LIFECYCLE_OUTPUT_CHECK, STANDALONE_DUCKDB_SETUP,
    PAYMENT_ANALYTICS_CHECK, PROMOTION_CSV_EXPORT, WAREHOUSE_INVENTORY_CHECK,
    bind_promotion_source_refs, bind_standalone_source_refs, cohort_output_columns, compact_dbt_diagnostics,
    apply_null_rules, dbt_delivery_issues, dbt_infrastructure_issue, dbt_target_selection, declared_dbt_nodes,
    declared_null_rules,
    declared_project_files, delivered_sql_after_truncation, fill_receivables_payment_count,
    qualify_ambiguous_order_column, rebind_missing_unnest_alias, relevant_duckdb_relations,
    repair_public_source_calls, select_snapshot_strategy, restore_preserved_source_filters, harbor_attribution,
    finding_recheck_outcome, local_validation_outcome, repair_prompt_sections, repair_recheck_decision,
    declares_inventory_sales_reconciliation,
    missing_dbt_nodes, missing_source_filters, normalize_customer_lifecycle_sources, preserve_order_population,
    preserve_zero_sales_stockout, restore_customer_snapshot_source, restore_source_exclusion,
    restore_wishlist_reference, source_filter_contract, standalone_duckdb_profile, standalone_duckdb_sources,
    workforce_model_batches,
)


def test_single_repair_message_keeps_independent_failures_and_excludes_unproven_checks():
    prompt = repair_prompt_sections([
        ({"action": "observed"}, "Fix cohort grain", "cohort_id differs\n" * 500),
        ({"action": "observed"}, "Fix null output", "revenue has 4 violations\n" * 500),
        ({"action": "evidence_incomplete"}, "Do not infer a fault", "output log unavailable"),
    ], limit=180)
    assert len(prompt) <= 180
    assert "cohort_id differs" in prompt and "revenue has 4 violations" in prompt
    assert "output log unavailable" not in prompt
    assert repair_prompt_sections([({"action": "observed"}, "No evidence", "")]) == ""


def test_recheck_reports_persistent_issue_without_marking_other_issues_passed():
    checks = [{"check_id": "cohort.log", "action": "observed"}]
    assert finding_recheck_outcome(checks[0], checks, "local_checks_failed") == "local_checks_failed"
    assert finding_recheck_outcome({"check_id": "other.log"}, checks, "local_checks_failed") == "not_seen_on_recheck"


def test_repair_recheck_uses_saved_project_inputs_even_after_cli_failure(tmp_path):
    def fingerprint():
        return subprocess.check_output([sys.executable, "-c", DBT_REPAIR_INPUTS, str(tmp_path)],
                                       text=True).strip()
    model = tmp_path / "input.sql"
    model.write_text("select not_a_column", encoding="utf-8")
    baseline = fingerprint()
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "dbt.log").write_text("CLI completed", encoding="utf-8")
    assert repair_recheck_decision(baseline, fingerprint(), 0) == "no_project_changes"
    (tmp_path / "custom_models").mkdir()
    (tmp_path / "custom_models" / "upstream.sql").write_text("select 1 as id", encoding="utf-8")
    assert repair_recheck_decision(baseline, fingerprint(), 1) == "recheck"
    assert repair_recheck_decision(None, None, 1) == "not_rechecked"
    assert repair_recheck_decision(None, None, 0) == "recheck"


def test_parse_or_missing_build_cannot_be_reported_as_successful_recheck():
    assert local_validation_outcome({"dbt_parse_exit_code": 0}, []) == "parse_only"
    assert local_validation_outcome({"dbt_parse_exit_code": 0}, ["report"]) == "local_checks_incomplete"
    result = {"dbt_parse_exit_code": 0, "dbt_build_exit_code": 0, "missing_dbt_nodes": []}
    assert local_validation_outcome(result, ["report"]) == "local_checks_passed"
    assert local_validation_outcome({**result, "null_contract_check_exit_code": 1}, ["report"]) == "local_checks_incomplete"


def test_new_model_gets_its_own_numeric_null_rule_and_preserves_unknown_thresholds():
    intro = """### Movement (`models/marts/arrival_spread.sql`)
| Column | Type | Description |
| spread | DECIMAL | Range in days (NULL if known_days < 3) |
### Lag (`models/marts/arrival_lag.sql`)
| Column | Type | Description |
| spread | INTEGER | Range in days (NULL if known_days = 0) |
| position | INTEGER | NULL if known_days < 2 or owner = 'unknown' |"""
    paths = [f"/app/dbt_project/models/marts/{model}.sql" for model in ("arrival_spread", "arrival_lag")]
    rules = declared_null_rules(intro, paths)
    assert rules == {
        "dbt_project/models/marts/arrival_spread.sql": {"spread": ("known_days", "<", "3")},
        "dbt_project/models/marts/arrival_lag.sql": {"spread": ("known_days", "=", "0")},
    }
    sql = "select known_days, value as spread from (values (1, 5), (3, 6), (null, 7)) as v(known_days, value)"
    fixed, fields = apply_null_rules(sql, rules["dbt_project/models/marts/arrival_spread.sql"])
    assert fields == ["spread"]
    with duckdb.connect() as db:
        assert db.execute(fixed).fetchall() == [(1, None), (3, 6), (None, 7)]
    assert apply_null_rules(fixed, rules["dbt_project/models/marts/arrival_spread.sql"]) == (fixed, [])
    assert declared_null_rules("| spread | INTEGER | 当 known_days < 3 时为空 |", paths[:1]) == {
        "dbt_project/models/marts/arrival_spread.sql": {"spread": ("known_days", "<", "3")},
    }


def test_built_output_contract_counts_proven_violations_and_marks_missing_fields(tmp_path):
    database = tmp_path / "retail.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("CREATE TABLE report AS SELECT * FROM (VALUES (1,6),(3,8),(NULL,1)) AS v(days,spread)")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"nodes": {"report": {
        "resource_type": "model", "database": "retail", "schema": "main",
        "alias": "report", "original_file_path": "models/report.sql",
    }}}), encoding="utf-8")
    model = "/app/dbt_project/models/report.sql"
    info = subprocess.check_output([sys.executable, "-c", DBT_NULL_CONTRACT_CHECK, str(manifest),
                                    str(database), "/app/dbt_project", json.dumps({
                                        model: {"spread": ["or", [["days", "<", "3"], ["days", "=", "3"]]],
                                                "other": ["days", "<", "3"]},
                                    })], text=True)
    assert json.loads(info) == {model: {"violations": {"spread": 2}, "unchecked": ["other"]}}


def test_compound_numeric_rule_handles_both_branches_and_unknown_values():
    path = "/app/dbt_project/models/report.sql"
    rules = declared_null_rules("| spread | INTEGER | NULL if days < 3 or units = 0 |", [path])
    sql = ("select days, units, spread from "
           "(values (1,7,9),(4,0,9),(4,3,9),(NULL,3,9)) as v(days,units,spread)")
    fixed, fields = apply_null_rules(sql, rules[path.removeprefix("/app/")])
    assert fields == ["spread"]
    with duckdb.connect() as db:
        assert db.execute(fixed).fetchall() == [(1, 7, None), (4, 0, None), (4, 3, 9), (None, 3, 9)]


def test_source_catalog_repairs_only_unique_live_names():
    sql = """select * from {{ ref('stg_logistics__arrivals') }}
    join {{ source('logistics','depots') }} using (site_id)
    join {{ ref('stg_logistics__routes') }} using (route_id)
    {# {{ ref('stg_logistics__arrivals') }} #}"""
    fixed, bindings = repair_public_source_calls(
        sql, [("logistics", "ARRIVALS"), ("logistics", "DEPOTS"), ("logistics", "ROUTES")],
        {"stg_logistics__routes"},
    )
    assert bindings == [{"reference": "stg_logistics__arrivals", "source": "logistics.ARRIVALS"},
                        {"reference": "logistics.depots", "source": "logistics.DEPOTS"}]
    assert "{{ ref('stg_logistics__routes') }}" in fixed
    assert "{# {{ ref('stg_logistics__arrivals') }} #}" in fixed
    uncertain = "select * from {{ ref('stg_logistics__arrivals') }}"
    assert repair_public_source_calls(uncertain, [("logistics", "ARRIVALS"), ("logistics", "Arrivals")], set()) == (
        uncertain, [],
    )


def test_snapshot_uses_verified_source_without_inventing_a_timestamp():
    sql = """{% snapshot vendor_history %}
    {{ config(unique_key='vendor_key', strategy='timestamp', updated_at='changed_at', target_schema='snapshots') }}
    select * from {{ ref('stg_vendors') }}
    {% endsnapshot %}"""
    columns = [("vendor_key", "BIGINT"), ("status", "VARCHAR")]
    fixed = select_snapshot_strategy("Record every vendor change.", sql, "stg_vendors", columns)
    assert "strategy='check', check_cols='all'" in fixed and "updated_at=" not in fixed
    assert select_snapshot_strategy("Must use the timestamp strategy.", sql, "stg_vendors", columns) == sql
    assert select_snapshot_strategy("", sql, "stg_vendors", columns + [("changed_at", "TIMESTAMP")]) == sql
    assert select_snapshot_strategy("", sql, "unverified_other_model", columns) == sql


def test_explicit_filter_preservation_is_model_independent():
    sql = ("with q as (select * from {{ ref('stg_shipments') }}\nwhere shipment_id is not null\n)\nselect * from q")
    expected = {"stg_shipments": ["status <> 'VOID'"]}
    fixed = restore_preserved_source_filters("Preserve all original source filters.", sql, expected)
    assert "AND status <> 'VOID'" in fixed
    assert restore_preserved_source_filters("Use the new inclusion rules.", sql, expected) == sql
    uncertain = sql.replace("shipment_id is not null", "shipment_id is not null or status = 'VOID'")
    assert restore_preserved_source_filters("Preserve all original source filters.", uncertain, expected) == uncertain


def test_attribution_distinguishes_evidence_and_score_outcome():
    metadata = {
        "validation_findings": [{"category": "COLUMN_BINDING", "phase": "build", "action": "model_continuation",
                                 "evidence": "initial-dbt-build.log"}],
        "local_contract_repairs": {"models/example.sql": {"null_fields": ["spread"], "snapshot_strategy_changed": False}},
    }
    assert [item["category"] for item in harbor_attribution(metadata, False)] == [
        "COLUMN_BINDING", "EXPLICIT_NULL_RULE", "OFFICIAL_CHECKS_NOT_PASSED",
    ]
    assert not any(item["phase"] == "verification" for item in harbor_attribution(metadata, None))


def test_only_missing_buildable_prerequisites_are_selected(tmp_path):
    database = tmp_path / "retail.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("CREATE TABLE existing AS SELECT 1 AS id")

    def node(name, dependencies=(), materialized="table", kind="model"):
        return {"name": name, "resource_type": kind, "database": "retail", "schema": "main", "alias": name,
                "fqn": ["project", name], "config": {"materialized": materialized},
                "depends_on": {"nodes": list(dependencies)}}

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"nodes": {
        "one": node("deliverable", ["existing", "temp", "source.raw"]),
        "existing": node("existing", ["unused"]),
        "temp": node("cte_only", ["missing"], materialized="ephemeral"),
        "missing": node("missing", ["seed"]),
        "seed": node("seed", kind="seed"),
        "unused": node("unrelated"),
    }}), encoding="utf-8")
    result = subprocess.check_output(
        [sys.executable, "-c", DBT_MISSING_PREREQUISITES,
         str(manifest), str(database), '["fqn:project.deliverable"]', "4"],
        text=True,
    )
    assert json.loads(result) == {
        "selectors": ["fqn:project.missing", "fqn:project.seed"], "missing_count": 2, "limit_exceeded": False,
    }


def test_unnest_binding_repair_requires_one_explicit_column_in_the_same_scope():
    sql = "with periods as (select missing.month from unnest(range(3)) as t(month)) select * from periods"
    error = 'Binder Error: Referenced table "missing" not found!'
    amended = rebind_missing_unnest_alias(sql, error)
    assert amended == sql.replace("missing.month", "t.month")
    with duckdb.connect() as db:
        assert db.execute(amended).fetchall() == [(0,), (1,), (2,)]
    assert rebind_missing_unnest_alias(sql, error.replace("missing", "elsewhere")) == sql
    ambiguous = sql.replace("as t(month)", "as t(month) cross join unnest(range(3)) as u(month)")
    assert rebind_missing_unnest_alias(ambiguous, error) == ambiguous
    unproven = sql.replace("as t(month)", "as t(other_column)")
    assert rebind_missing_unnest_alias(unproven, error) == unproven


def test_distinct_count_repair_preserves_left_rows_and_unrelated_nullable_columns():
    instruction = """One row per invoice_id (do not drop invoices with no payments/credits).
| payment_count | Count of distinct payment_id from filtered applications |"""
    sql = """with invoices as (select * from (values (1),(2)) as i(id)),
    payments as (select * from (values (1, 7, date '2026-01-01')) as p(inv, payment_id, paid_at)),
    counts as (select inv, count(distinct payment_id) as payment_count, max(paid_at) as paid_at
      from payments group by inv),
    projected as (select i.id, a.payment_count, a.paid_at from invoices i left join counts a on a.inv=i.id)
    select id, payment_count, paid_at from projected order by id"""
    fixed = fill_receivables_payment_count(instruction, sql)
    assert fixed == sql.replace("select id, payment_count,", "select id, coalesce(payment_count, 0) as payment_count,")
    with duckdb.connect() as db:
        assert db.execute(sql).fetchall()[1] == (2, None, None)
        assert db.execute(fixed).fetchall()[1] == (2, 0, None)
    assert fill_receivables_payment_count("Payment count is derived elsewhere", sql) == sql
    for unproven in (sql.replace("count(distinct payment_id)", "count(*)"), sql.replace("left join", "inner join")):
        assert fill_receivables_payment_count(instruction, unproven) == unproven


def test_dbt_runner_failure_is_distinguished_from_sql_binding_failure():
    assert dbt_infrastructure_issue('IO Error: Could not set lock on file "retail.duckdb"') == "DBT_DATABASE_LOCKED"
    assert dbt_infrastructure_issue("hub.getdbt.com: certificate verify failed") == "DBT_PACKAGE_NETWORK_ERROR"
    assert dbt_infrastructure_issue("Binder Error: Referenced column payment_count not found") is None


def test_binder_repair_preserves_jinja_and_qualifies_only_the_proven_order_field():
    sql = """{{ config(materialized='table') }}
with x as (
  select {% if target.type == 'snowflake' %} TO_VARCHAR(cohort_month)
         {% else %} strftime(cohort_month, '%Y-%m') {% endif %} as cohort_month
  from {{ ref('upstream') }}
)
select k.cohort_month, cs.amount
from x k join control cs on cs.cohort_month = k.cohort_month
order by cohort_month desc, amount asc"""
    diagnostic = ('Binder Error: Ambiguous reference to column name "cohort_month" '
                  '(use: "k.cohort_month" or "cs.cohort_month")')
    repaired = qualify_ambiguous_order_column(sql, diagnostic)
    assert repaired == sql.replace("order by cohort_month", "order by k.cohort_month")
    assert qualify_ambiguous_order_column(repaired, diagnostic) == repaired
    for uncertain in (
        sql.replace("select k.cohort_month", "select lower(k.cohort_month) as cohort_month"),
        sql.replace("select k.cohort_month", "select *, k.cohort_month"),
        sql.replace("select k.cohort_month", "select k.cohort_month, cs.cohort_month"),
        sql.replace("target.type == 'snowflake'", "var('keep_original')"),
    ):
        assert qualify_ambiguous_order_column(uncertain, diagnostic) == uncertain


def test_truncated_response_can_use_local_build_when_all_deliverables_were_saved():
    targets = ["/app/dbt_project/models/one.sql", "/app/dbt_project/models/two.sql"]
    original = {"dbt_project/models/one.sql": {"exists": True, "sha256": "starter"}}
    complete = {**original, "dbt_project/models/two.sql": {"exists": True, "sha256": "saved"}}
    assert delivered_sql_after_truncation(targets, original, complete)
    assert not delivered_sql_after_truncation(targets, complete, complete)
    assert not delivered_sql_after_truncation(targets, original, original)
    assert not delivered_sql_after_truncation([], {}, {})


def test_public_catalog_context_prefers_exact_relations_and_uses_a_fixed_limit():
    relations = [("raw_order", "payments"), ("raw_order", "orders"), ("raw_wms", "warehouses"),
                 ("raw_legacy", "accounting"), ("raw_archive", "payments")]
    assert relevant_duckdb_relations(
        'Use "RAW_ORDER"."ORDERS" and payments for the reconciliation.', relations, limit=2,
    ) == [("raw_order", "orders"), ("raw_archive", "payments")]
    assert relevant_duckdb_relations("Read RAW_WMS for inventory", relations) == [("raw_wms", "warehouses")]
    assert relevant_duckdb_relations("Compute the cohort metric", relations) == []


def test_dbt_alias_is_built_by_its_unique_manifest_selector():
    manifest = {"nodes": {
        "model.warehouse.internal": {
            "resource_type": "model", "name": "internal", "alias": "public_report",
            "fqn": ["warehouse", "analytics", "internal"],
        },
        "model.warehouse.other": {"resource_type": "model", "name": "other", "alias": "shared"},
        "model.warehouse.third": {"resource_type": "model", "name": "third", "alias": "shared"},
    }}
    assert dbt_target_selection(["public_report", "shared", "missing"], manifest) == {
        "public_report": "fqn:warehouse.analytics.internal",
    }


def test_generic_dbt_repair_only_requests_missing_deliverables():
    assert dbt_delivery_issues(
        ["/app/dbt_project/models/new_model.sql", "/app/dbt_project/models/saved.sql",
         "/app/dbt_project/profiles.yml"],
        {"dbt_project/models/saved.sql": {"exists": True}},
        ["new_model"],
    ) == {"missing_files": ["dbt_project/models/new_model.sql"], "missing_nodes": ["new_model"]}


def test_compact_dbt_diagnostics_keeps_error_and_bounds_prompt():
    output = "\n".join([
        "12:01:00 \x1b[31mDatabase Error in model daily_orders\x1b[0m",
        "12:01:01 Binder Error: Referenced column not found",
        "12:01:02 Binder Error: Referenced column not found",
        *[f"Information line {number}" for number in range(250)],
    ])
    result = compact_dbt_diagnostics(output, limit=600)
    assert len(result) <= 600
    assert result.count("Binder Error: Referenced column not found") == 1
    assert "Database Error in model daily_orders" in result
    assert "\x1b" not in result


def test_product_month_endpoints_follow_public_null_contract():
    query = "select\n  months_active,\n  first_month_units,\n  last_month_units,\n  month_velocity_change,\n  monthly_trend\nfrom calculated"
    task = instruction("dbt-product-sales-velocity")
    rules = declared_null_rules(task, declared_project_files(task))
    chosen = rules["dbt_models_duckdb/models/marts/product_sales_velocity.sql"]
    repaired, fields = apply_null_rules(query, chosen)
    assert "case when months_active < 2 then null else first_month_units end as first_month_units," in repaired
    assert fields == ["first_month_units", "last_month_units", "month_velocity_change"]
    assert apply_null_rules(repaired, chosen) == (repaired, [])


TASKS = Path(__file__).resolve().parents[1] / "vendor/data-eng-bench/tasks"


def instruction(task):
    return (TASKS / task / "instruction.md").read_text(encoding="utf-8")


def test_public_harbor_deliverables_cover_all_four_primary_tasks():
    assert declared_dbt_nodes(instruction("dbt-daily-order-summary")) == ["daily_order_summary"]
    assert declared_dbt_nodes(instruction("dbt-fix-division-by-zero")) == ["rpt_customer_metrics"]
    assert declared_dbt_nodes(instruction("dbt-fix-customer-snapshot-and-build-dimension")) == [
        "customer_snapshot", "dim_customer_current",
    ]
    assert declared_dbt_nodes(instruction("web-session-quality-scoring")) == [
        "int_session_cart_activity", "int_session_engagement", "int_session_product_interest",
        "session_quality_scores", "visitor_product_affinity",
    ]
    assert declared_project_files(instruction("dbt-fix-customer-snapshot-and-build-dimension")) == [
        "/app/dbt_models_duckdb/models/dim_customer_current.sql",
        "/app/dbt_models_duckdb/snapshots/customer_snapshot.sql",
    ]
    assert declared_project_files(instruction("web-session-quality-scoring")) == [
        "/app/dbt_models_duckdb/models/intermediate/digital/int_session_cart_activity.sql",
        "/app/dbt_models_duckdb/models/intermediate/digital/int_session_engagement.sql",
        "/app/dbt_models_duckdb/models/intermediate/digital/int_session_product_interest.sql",
        "/app/dbt_models_duckdb/models/marts/digital/session_quality_scores.sql",
        "/app/dbt_models_duckdb/models/marts/digital/visitor_product_affinity.sql",
    ]
    assert declared_project_files("Read /app/dbt_models_duckdb/../../tests/solution.sql") == []


def test_valid_manifest_with_missing_dimension_does_not_count_as_delivery():
    manifest = {"nodes": {
        "snapshot.example.customer_snapshot": {"resource_type": "snapshot", "name": "customer_snapshot"},
        "test.example.dim_customer_current": {"resource_type": "test", "name": "dim_customer_current"},
    }}
    required = ["customer_snapshot", "dim_customer_current"]
    assert missing_dbt_nodes(required, manifest) == ["dim_customer_current"]
    manifest["nodes"]["model.example.customer_current"] = {
        "resource_type": "model", "name": "customer_current", "alias": "dim_customer_current",
    }
    assert missing_dbt_nodes(required, manifest) == []


def test_standalone_deliverable_uses_its_project_when_reference_project_is_also_named():
    task = instruction("dbt-inventory-turnover-analysis")
    assert declared_dbt_nodes(task) == ["rpt_inventory_turnover_analysis"]
    assert declared_project_files(task) == [
        "/app/dbt_project/dbt_project.yml",
        "/app/dbt_project/models/marts/inventory/rpt_inventory_turnover_analysis.sql",
        "/app/dbt_project/profiles.yml",
    ]
    task = instruction("dbt-web-session-analytics")
    assert standalone_duckdb_profile(task) == ("dbt_project", "web_analytics")
    assert declared_dbt_nodes(task) == ["fct_session_quality", "rpt_session_summary", "rpt_visitor_segments"]
    assert all(path.startswith("/app/dbt_project/") for path in declared_project_files(task))
    task = instruction("dbt-customer-cohort-retention")
    assert declared_dbt_nodes(task) == ["cohort_retention", "cohort_revenue", "cohort_summary"]
    assert all(path.startswith("/app/dbt_models_duckdb/models/marts/") for path in declared_project_files(task))
    task = instruction("dbt-fix-email-attribution")
    assert standalone_duckdb_profile(task) == ("dbt_project", "analytics")
    assert declared_dbt_nodes(task) == ["rpt_email_attribution_fixed"]
    assert '/app/dbt_project/models/marts/marketing/rpt_email_attribution_fixed.sql' in declared_project_files(task)
    task = instruction("dbt-customer-churn-early-warning")
    assert standalone_duckdb_profile(task) == ("retail_dw_master", "analytics")
    assert declared_dbt_nodes(task) == ["rpt_customer_churn_early_warning_fixed"]
    task = instruction("dbt-customer-order-analytics")
    assert standalone_duckdb_profile(task) == ("retail_dw_master", "customer_analytics")
    assert declared_dbt_nodes(task) == ["dim_customer_tiers", "int_customer_order_metrics", "stg_customers", "stg_orders"]
    task = instruction("dbt-customer-risk-scoring")
    assert standalone_duckdb_profile(task) == ("dbt_project", "risk_analytics")
    assert declared_dbt_nodes(task) == ["customer_risk_scores", "stg_customers_risk", "stg_orders_risk"]
    task = instruction("dbt-loyalty-points-analysis")
    assert standalone_duckdb_profile(task) == ("dbt_project", "loyalty_analytics")
    assert declared_dbt_nodes(task) == ["int_loyalty_metrics", "program_loyalty_summary", "stg_lp_customers", "stg_lp_programs", "stg_lp_transactions"]
    task = instruction("dbt-three-way-matching")
    assert declared_project_files(task) == ["/app/dbt_models_duckdb/models/marts/three_way_match.sql"]
    assert declared_dbt_nodes(task) == ["three_way_match"]
    task = instruction("dbt-customer-churn-cohorts")
    assert declared_dbt_nodes(task) == ["cohort_retention", "customer_clv", "customer_cohorts", "int_analytics__fact_sales", "int_customer__customers"]
    task = instruction("dbt-fix-cac-payback-waterfall")
    assert standalone_duckdb_profile(task) == ("retail_dw_master", "analytics")
    assert declared_dbt_nodes(task) == ["rpt_cac_payback_waterfall_fixed"]


def test_inventory_sales_check_requires_the_public_grain_and_staging_relations():
    task = instruction("dbt-inventory-turnover-analysis")
    assert declares_inventory_sales_reconciliation(task)
    assert not declares_inventory_sales_reconciliation(task.replace("`main.stg_orders__order_lines`", "order lines"))
    assert not declares_inventory_sales_reconciliation(instruction("dbt-product-sales-velocity"))


def test_existing_repair_model_is_recognized_when_only_its_name_is_declared():
    assert declared_dbt_nodes(instruction("dbt-fix-customer-ltv")) == ["dim_customers"]


def test_workforce_batches_cover_every_public_model_in_dependency_order():
    task = instruction('workforce-analytics')
    batches = workforce_model_batches(task)
    assert [len(batch) for batch in batches] == [6, 6, 4, 4, 5, 5]
    models = [name for batch in batches for name, _ in batch]
    paths = declared_project_files(task)
    assert len(paths) == len(set(models)) == 30
    assert set(models) == {Path(path).stem for path in paths} == set(declared_dbt_nodes(task))
    assert all(name.startswith('int_') for name in models[:12])
    assert models.index('dim_hr__employees') < models.index('fct_hr__payroll') < models.index('rpt_hr__payroll_summary')


def test_supplier_model_naming_covers_all_three_layers():
    task = instruction('dbt-supplier-scorecard')
    assert standalone_duckdb_profile(task) == ('dbt_project', 'supplier_analytics')
    paths = declared_project_files(task)
    assert len(declared_dbt_nodes(task)) == 10
    assert sum('/models/staging/' in path for path in paths) == 5
    assert sum('/models/intermediate/' in path for path in paths) == 3
    assert sum('/models/marts/' in path for path in paths) == 2


def test_promotional_csv_has_stable_header_order_and_blank_null(tmp_path):
    task = instruction('promotional-lift-analysis')
    sql = "{{ source('retail_staging', 'promotions') }} {{ source('external', 'products') }}"
    fixed_sql = "{{ source('marketing', 'PROMOTIONS') }} {{ source('external', 'products') }}"
    assert bind_promotion_source_refs(sql) == fixed_sql
    assert bind_promotion_source_refs(fixed_sql) == fixed_sql
    assert standalone_duckdb_profile(task) == ('retail_dw_master', 'promo_analytics')
    assert declared_dbt_nodes(task) == ['promo_lift_analysis']
    database = tmp_path / 'promo.duckdb'
    with duckdb.connect(str(database)) as db:
        db.execute('create schema promo_analytics')
        db.execute("""create table promo_analytics.promo_lift_analysis as
                      select *, 2 promotion_duration_days, 1 targeted_products_count, 0 total_discount_given,
                             0 avg_discount_per_order, 2 baseline_daily_avg, 50 redeemed_order_revenue,
                             46 estimated_lift, null roi_pct
                      from (values ('1','Zulu',3), ('2','Alpha',3), ('3','First',1))
                      t(promotion_id,promotion_name,redemption_count)""")
    output = tmp_path / 'promo.csv'
    result = subprocess.check_output([sys.executable, '-c', PROMOTION_CSV_EXPORT, str(database), str(output)], text=True)
    assert json.loads(result) == {'exported_rows': 3}
    header, *rows = output.read_text().splitlines()
    assert header.startswith('promotion_id,promotion_name,promotion_duration_days,targeted_products_count,redemption_count,')
    assert [row.split(',')[1] for row in rows] == ['Alpha','Zulu','First']
    assert all(row.endswith(',') for row in rows)


def test_payment_analytics_reconciliation_counts_eligible_payments_once(tmp_path):
    assert declared_dbt_nodes(instruction('dbt-payment-analytics')) == ['rpt_payment_analytics']
    database = tmp_path / 'payments.duckdb'
    with duckdb.connect(str(database)) as db:
        db.execute("""create table int_sales__orders_enriched as select * from
                   (values ('a','COMPLETED'), ('a','CAPTURED'), ('a','C'), ('b','c')) v(order_id,status)""")
        db.execute("""create table stg_orders__order_payments as select * from
                  (values ('a','VISA','CAPTURED'), ('b','VISA','FAILED')) v(order_id,payment_method,status)""")
        db.execute("""create table rpt_payment_analytics as select 'VISA' payment_method, 'CARD' provider_type,
                   1 total_transactions, 1 total_orders, 0 failed_transactions, 0 pending_transactions,
                   1.0 success_rate, 0.0 failure_rate, 100.0 avg_transaction_amount, 1 provider_success_rank,
                   1 provider_method_count, 0.0 provider_volume_percentile, 73.015 reliability_score""")
    command = [sys.executable, '-c', PAYMENT_ANALYTICS_CHECK, str(database)]
    assert not any(json.loads(subprocess.check_output(command, text=True)).values())
    with duckdb.connect(str(database)) as db:
        db.execute('update rpt_payment_analytics set total_transactions=2, provider_success_rank=2')
    assert json.loads(subprocess.check_output(command, text=True)) == {
        'method_key_differences': 0, 'transaction_differences': 1, 'peer_score_differences': 1,
    }


def test_warehouse_inventory_profiles_and_checks_positive_weighted_rows(tmp_path):
    task = instruction('dbt-inventory-analysis')
    assert declared_dbt_nodes(task) == ['fct_warehouse_inventory']
    assert '/app/dbt_project/models/marts/fct_warehouse_inventory.sql' in declared_project_files(task)
    database = tmp_path / 'stock.duckdb'
    with duckdb.connect(str(database)) as db:
        db.execute('create schema INVENTORY')
        db.execute("create table INVENTORY.WAREHOUSES as select ' A' warehouse_id union all select 'B'")
        db.execute("""create table INVENTORY.INVENTORY_LEVELS as select * from
                    (values ('A', 'x', 100, 3.0), ('A', 'y', 1, 10.0), ('A', 'x', 0, 90.0), ('B', 'z', 0, 2.0))
                    v(warehouse_id, variant_id, quantity_on_hand, unit_cost)""")
        db.execute('create schema inventory_analytics')
        db.execute("""create table inventory_analytics.fct_warehouse_inventory as select 'A' warehouse_id, 3.07 avg_unit_cost,
                      'name' warehouse_name, 'type' warehouse_type, 'city' city, 'state' state_province,
                      101 total_quantity, 310 inventory_value, 2 distinct_product_count,
                      300 max_single_item_value, 0.9677 inventory_concentration""")
    project = tmp_path / 'project'
    subprocess.run([sys.executable, '-c', STANDALONE_DUCKDB_SETUP, str(database),
                    json.dumps(['inventory_levels', 'warehouses']), str(project), *standalone_duckdb_profile(task),
                    'INVENTORY', 'inventory', 'sources.yml'], capture_output=True, check=True)
    assert (project / 'models/sources.yml').is_file()
    command = [sys.executable, '-c', WAREHOUSE_INVENTORY_CHECK, str(database)]
    assert not any(json.loads(subprocess.check_output(command, text=True)).values())
    with duckdb.connect(str(database)) as db:
        db.execute("update inventory_analytics.fct_warehouse_inventory set avg_unit_cost=6.50")
        db.execute("insert into inventory_analytics.fct_warehouse_inventory (warehouse_id, avg_unit_cost) values ('B', 0)")
    assert json.loads(subprocess.check_output(command, text=True)) == {
        'warehouse_key_differences': 1, 'weighted_cost_differences': 1, 'inventory_metric_differences': 0,
        'missing_columns': [],
    }


def test_deferred_revenue_checks_leap_day_and_cent_reconciliation(tmp_path):
    assert declared_dbt_nodes(instruction('deferred-revenue-recognition')) == ['deferred_revenue_schedule']
    database = tmp_path / 'revenue.duckdb'
    with duckdb.connect(str(database)) as db:
        db.execute('create schema finance')
        db.execute("""create table finance.deferred_revenue as select 'd' deferred_id,
                      date '2024-02-29' recognition_start, date '2024-03-01' recognition_end""")
        db.execute('create schema main_finance_analytics')
        db.execute("""create table main_finance_analytics.deferred_revenue_schedule as select * from
                      (values ('d',date '2024-02-01',date '2024-02-29',1,2,10.01,10.01,0.00,10.01),
                              ('d',date '2024-03-01',date '2024-03-31',1,2,0.00,10.01,0.00,10.01))
                      v(deferred_id,period_start_date,period_end_date,days_in_period,total_recognition_days,
                        calculated_recognition_amount,cumulative_recognized,deferred_remaining,total_deferred_amount)""")
    command = [sys.executable, '-c', DEFERRED_REVENUE_CHECK, str(database)]
    assert not any(json.loads(subprocess.check_output(command, text=True)).values())
    with duckdb.connect(str(database)) as db:
        db.execute('update main_finance_analytics.deferred_revenue_schedule set calculated_recognition_amount=0.01 where month(period_start_date)=3')
    result = json.loads(subprocess.check_output(command, text=True))
    assert result['total_differences'] == result['balance_differences'] == 1


def test_lifecycle_contract_separates_macro_from_nodes_and_checks_stage_waterfall(tmp_path):
    task = instruction("dbt-customer-lifecycle-journey")
    assert '/app/dbt_models_duckdb/macros/calculate_journey_velocity.sql' in declared_project_files(task)
    assert len(declared_project_files(task)) == 4
    assert declared_dbt_nodes(task) == ["int_customer__journey_metrics", "mart_customer__lifecycle_scorecard",
                                        "stg_customer__lifecycle_events"]
    candidate = "{{ source('customer', 'customer_segments') }} {{ source('other', 'customer_segments') }}"
    assert normalize_customer_lifecycle_sources(candidate, {'customer_segments': 'CUSTOMER_SEGMENTS'}) == (
        "{{ source('customer', 'CUSTOMER_SEGMENTS') }} {{ source('other', 'customer_segments') }}"
    )
    database = tmp_path / 'lifecycle.duckdb'
    with duckdb.connect(str(database)) as db:
        db.execute('create schema customer')
        db.execute("""create table customer.customer_lifecycle_events as
                      select 'old' as customer_id, date '2024-01-01' event_date, 'CREATED' event_type
                      union all select 'recent', date '2024-12-31', 'FIRST_PURCHASE'""")
        db.execute("""create table stg_customer__lifecycle_events as
                      select customer_id, event_date first_event_date, event_date last_event_date,
                             date '2024-12-31' reference_date,
                             case when customer_id='recent' then event_date end as activation_date,
                             1 total_lifecycle_events, 0 reactivation_count, date '2024-12-31'-event_date days_since_last_event,
                             case when customer_id='recent' then 0 end as days_since_activation,
                             case when customer_id='recent' then 'ACTIVATED' else 'NEW' end lifecycle_stage
                      from customer.customer_lifecycle_events""")
        db.execute("""create table mart_customer__lifecycle_scorecard as
                      select customer_id, 50 journey_velocity_score, 40 customer_lifecycle_index, 40 churn_risk_score,
                             0 velocity_percentile, 0 engagement_percentile, 0 value_percentile,
                             0 consistency_percentile, 0 segment_percentile from stg_customer__lifecycle_events""")
    command = [sys.executable, '-c', LIFECYCLE_OUTPUT_CHECK, str(database)]
    assert not any(json.loads(subprocess.check_output(command, text=True)).values())
    with duckdb.connect(str(database)) as db:
        db.execute("update stg_customer__lifecycle_events set lifecycle_stage='DORMANT' where customer_id='old'")
    assert json.loads(subprocess.check_output(command, text=True))['staging_differences'] == 1


def test_cohort_contract_detects_missing_customers_and_extra_columns(tmp_path):
    task = instruction("cohort-retention-matrix")
    columns = cohort_output_columns(task)
    assert len(columns) == 30 and columns[-1] == "avg_days_to_second_purchase"
    assert declared_dbt_nodes(task) == ["cohort_retention_matrix"]
    database = tmp_path / "retail.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("create schema customer")
        db.execute("""create table customer.customers as
                      select date '2025-01-01' + (i % 2)::int * interval 1 month as created_at,
                             case when i < 10 then null else 'tiny' end as acquisition_source
                      from range(12) r(i)""")
        db.execute("create schema main_marketing_analytics")
        db.execute("""create table main_marketing_analytics.cohort_retention_matrix as
                      select '2025-01' as cohort_month, 'UNKNOWN' as acquisition_source,
                             5 as cohort_size, 1 as debug_column""")
    actual = json.loads(subprocess.check_output(
        [sys.executable, '-c', COHORT_OUTPUT_CHECK, str(database), json.dumps(columns)], text=True,
    ))
    assert actual == {"missing_columns": sorted(set(columns[3:])), "extra_columns": ["debug_column"],
                      "duplicate_cohorts": 0, "cohort_size_mismatches": 1, "early_churn_mismatches": 0,
                      "cumulative_mismatches": 0}


def test_ledger_profile_and_reconciliation_cover_cent_rounding_and_same_day_order(tmp_path):
    task = instruction("dbt-calculate-running-balance")
    assert declared_dbt_nodes(task) == ["customer_running_balance", "rpt_customer_account_summary", "rpt_risk_assessment"]
    assert len(declared_project_files(task)) == 5
    assert standalone_duckdb_profile(task) == ("retail_dw_master", "finance_analytics")
    sources = standalone_duckdb_sources(task)
    assert sources == ["customer_payments", "orders"]
    database = tmp_path / "ledger.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""create table orders as select 'B' order_id, 'u' customer_id,
                      timestamp '2025-01-01 10:00:00' ordered_at, 10.005::decimal(18,4) grand_total, 'COMPLETED' status""")
        db.execute("""create table CUSTOMER_PAYMENTS as select 'A' payment_id, 'u' customer_id,
                      date '2025-01-01' payment_date, 2.004::decimal(18,4) amount, 'POSTED' status""")
        db.execute("create schema FINANCE_ANALYTICS")
        db.execute("""create table finance_analytics.customer_running_balance as
                      select * from (values ('A','u','PAYMENT', date '2025-01-01',-2.00,0.00,-2.00,1,'CREDIT',0,1),
                                           ('B','u','ORDER',date '2025-01-01',10.01,-2.00,8.01,2,'DEBIT',1,0))
                      v(transaction_id,customer_id,transaction_type,transaction_date,transaction_amount,
                        previous_balance,running_balance,transaction_sequence,balance_status,consecutive_orders,consecutive_payments)""")
        db.execute("create table finance_analytics.rpt_customer_account_summary as select 'u' customer_id, 8.01 final_balance, 'DEBIT' final_status")
        db.execute("create table finance_analytics.rpt_risk_assessment as select 'u' customer_id, 8.01 final_balance")

    project = tmp_path / "project"
    subprocess.run([sys.executable, '-c', STANDALONE_DUCKDB_SETUP, str(database), json.dumps(sources),
                    str(project), *standalone_duckdb_profile(task)], check=True, capture_output=True)
    assert 'schema: FINANCE_ANALYTICS' in (project / 'profiles.yml').read_text()
    results = json.loads(subprocess.check_output([sys.executable, '-c', LEDGER_OUTPUT_CHECK, str(database)], text=True))
    assert not any(results.values())
    with duckdb.connect(str(database)) as db:
        db.execute("update finance_analytics.customer_running_balance set transaction_sequence = 3, running_balance = 8.00 where transaction_id = 'B'")
    results = json.loads(subprocess.check_output([sys.executable, '-c', LEDGER_OUTPUT_CHECK, str(database)], text=True))
    assert results['ordering_differences'] == results['balance_differences'] == results['summary_differences'] == 1


def test_source_binding_leaves_refs_to_project_local_models_intact():
    sql = "select * from {{ ref('stg_orders__orders') }} join {{ ref('int_local') }} using (order_id)"
    expected = "select * from {{ source('retail_staging', 'stg_orders__orders') }} join {{ ref('int_local') }} using (order_id)"
    assert bind_standalone_source_refs(sql, ['stg_orders__orders']) == expected


def test_zero_sales_takes_precedence_over_zero_stock():
    task = instruction("dbt-inventory-turnover-analysis")
    sql = "case\n  when current_quantity_on_hand = 0 then 0\n  when total_units_sold = 0 then null\nend as estimated_days_until_stockout"
    repaired = preserve_zero_sales_stockout(task, sql)
    assert repaired.index("total_units_sold") < repaired.index("current_quantity_on_hand")
    assert preserve_zero_sales_stockout(task, repaired) == repaired
    assert preserve_zero_sales_stockout("Other task", sql) == sql


def test_source_filter_check_preserves_the_input_rule_separately_from_the_final_filter():
    source = """
        {{ config(materialized='table') }}
        with orders as (
            select customer_id, sum(grand_total) as total_revenue from {{ ref('orders') }}
            where status != 'CANCELLED' group by customer_id
        )
        select * from orders where total_revenue > 0
    """
    expected = {"orders": ["status <> 'CANCELLED'"]}
    assert source_filter_contract(source) == expected
    compatible = """
        select o.customer_id from {{ ref('orders') }} o
        where o.status <> 'CANCELLED' and o.customer_id is not null
    """
    assert missing_source_filters(expected, source_filter_contract(compatible)) == {}
    parenthesized = compatible.replace("where o.status <> 'CANCELLED' and o.customer_id is not null",
                                        "where (o.status <> 'CANCELLED' and o.customer_id is not null)")
    assert missing_source_filters(expected, source_filter_contract(parenthesized)) == {}
    for change in (
        compatible.replace("o.status <> 'CANCELLED' and ", ""),
        compatible.replace(" and ", " or "),
        compatible.replace("ref('orders')", "ref('unrelated_orders')"),
        compatible + " union all select customer_id from {{ ref('orders') }}",
        compatible + " union all select x.customer_id from extra x join {{ ref('orders') }} o on true",
    ):
        assert missing_source_filters(expected, source_filter_contract(change)) == expected
    assert source_filter_contract("select from (") is None


def test_restore_source_exclusion_is_limited_to_the_public_starter_rule():
    instruction_text = instruction("dbt-fix-division-by-zero")
    candidate = """with valid_orders as (
        select * from {{ ref('orders') }}
        where customer_id is not null

    )
    select * from valid_orders"""
    expected = {"orders": ["status <> 'CANCELLED'"]}
    assert restore_source_exclusion(instruction_text, candidate, expected, expected) == candidate.replace(
        "customer_id is not null", "customer_id is not null AND status <> 'CANCELLED'",
    )
    for excluded in (
        candidate.replace("is not null", "is not null or status is null"),
        candidate + " union all select * from {{ ref('orders') }}",
    ):
        assert restore_source_exclusion(instruction_text, excluded, expected, expected) == excluded
    explicit = instruction_text + "\nInclude cancelled orders."
    assert restore_source_exclusion(explicit, candidate, expected, expected) == candidate


def test_wishlist_source_repair_leaves_existing_staging_refs_intact():
    candidate = """
        select wi.variant_id, w.customer_id
        from {{ ref('stg_digital__wishlist_items') }} wi
        join {{ ref('stg_digital__wishlists') }} w on wi.wishlist_id = w.wishlist_id
    """
    repaired = restore_wishlist_reference(candidate)
    assert repaired == candidate.replace("ref('stg_digital__wishlists')", "source('digital', 'WISHLISTS')")
    assert restore_wishlist_reference(repaired) == repaired


def test_order_population_repair_only_removes_the_direct_source_date_filter():
    model = """with orders as (
        select * from {{ ref('int_sales__orders_enriched') }}
        where status <> 'CANCELLED'
          and customer_id is not null
          and ordered_at is not null
    )
    select
      {% if target.type == 'duckdb' %}
      date_diff('day', min(ordered_at), max(ordered_at)) as span,
      {% else %}
      datediff(day, min(ordered_at), max(ordered_at)) as span,
      {% endif %}
      count(*) filter (where ordered_at is not null) from orders"""
    task = instruction("dbt-fix-division-by-zero")
    assert preserve_order_population(task, model) == model.replace("          and ordered_at is not null\n", "", 1)
    assert preserve_order_population("A different task", model) == model
    assert source_filter_contract(model) == {"int_sales__orders_enriched": ["status <> 'CANCELLED'"]}


def test_snapshot_source_repair_only_changes_the_known_incompatible_shape():
    raw = """{% snapshot customer_snapshot %}
    {{ config(strategy='timestamp', updated_at='updated_at', unique_key='customer_id') }}
    with source_data as (
        select customer_id, updated_at, created_at
        from {{ source('customer', 'CUSTOMERS') }}
    )
    select customer_id, coalesce(updated_at, created_at) as updated_at from source_data
    {% endsnapshot %}"""
    fixed = restore_customer_snapshot_source(raw, ["customer_id"])
    assert "ref('stg_customers')" in fixed and "strategy='check'" in fixed
    assert "updated_at" not in fixed and "created_at" not in fixed
    assert restore_customer_snapshot_source(raw, ["customer_id", "updated_at"]) == raw
    assert restore_customer_snapshot_source(fixed, ["customer_id"]) == fixed


def test_paid_stop(tmp_path, monkeypatch):
    import json
    import sys
    from types import SimpleNamespace
    from evaluation import run_deepseek

    plan = tmp_path / "evaluation/plan.yaml"
    plan.parent.mkdir()
    plan.write_text("primary_suite: {}\n", encoding="utf-8")
    runtime = tmp_path / "workspaces/workbench-runtime"
    runtime.mkdir(parents=True)
    monkeypatch.setattr(run_deepseek, "ROOT", tmp_path)
    monkeypatch.setattr(run_deepseek, "primary_suite",
                        lambda: {"tasks": ["first", "next"], "groups": ["full_platform"], "rounds": 1})
    monkeypatch.setattr(run_deepseek, "acceptance_snapshot", lambda: (plan, "accepted"))
    monkeypatch.setattr(run_deepseek, "harness_sha256", lambda _: "current")
    monkeypatch.setattr(run_deepseek, "summarize", lambda rows, _: {
        "cases": [{"passed": False if row["result_ids"] else None} for row in rows],
    })
    monkeypatch.setattr(sys, "argv", ["run_deepseek", "--fresh"])
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        result = tmp_path / "workspaces/evaluations" / command[command.index("--run-id") + 1]
        result.mkdir(parents=True)
        receipt = {
            "suite": "harbor", "tasks": [command[command.index("--task") + 1]],
            "experiment_group": "full_platform", "rounds": 1, "model": "deepseek-flash",
            "budget": {"provider": "deepseek", "harness_sha256": "current"}, "returncode": 0,
        }
        (result / "run.json").write_text(json.dumps(receipt), encoding="utf-8")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(run_deepseek.subprocess, "run", run)
    assert run_deepseek.main() == 1
    assert len(calls) == 1 and "first" in calls[0] and "next" not in calls[0]
    report = json.loads(next(runtime.glob("*.json")).read_text(encoding="utf-8"))
    assert [request["status"] for request in report["requests"]] == ["COMPLETED", "QUEUED"]
    calls.clear()
    monkeypatch.setattr(sys, "argv", ["run_deepseek", "--fresh", "--finish-batch"])
    assert run_deepseek.main() == 1
    assert len(calls) == 2 and "first" in calls[0] and "next" in calls[1]


def test_interrupted_harbor_run_requires_matching_evidence(tmp_path, monkeypatch):
    from uuid import uuid4

    from evaluation import run_deepseek

    run_id = uuid4()
    output = tmp_path / run_id.hex
    output.mkdir()
    row = {"run_id": run_id.hex, "status": "RUNNING", "result_ids": [],
           "spec": {"task": "first", "group": "full_platform", "rounds": 1, "model": "deepseek-flash"}}
    receipt = {
        "suite": "harbor", "tasks": ["first"], "experiment_group": "full_platform",
        "rounds": 1, "model": "deepseek-flash", "returncode": 0,
        "budget": {"provider": "deepseek", "harness_sha256": "current"},
    }
    verdict = {"passed": False}
    monkeypatch.setattr(run_deepseek, "summarize", lambda *_: {"cases": [verdict]})
    assert run_deepseek.recorded_attempt(row, tmp_path, "current") is None
    (output / "run.json").write_text(json.dumps(receipt), encoding="utf-8")
    recovered = run_deepseek.recorded_attempt(row, tmp_path, "current")
    assert recovered["result_ids"] == [run_id] and recovered["status"] == "COMPLETED"
    assert row["status"] == "RUNNING"
    assert run_deepseek.recorded_attempt(row, tmp_path, "other-version") is None
    verdict["error_category"] = "RUN_EVIDENCE_MISMATCH"
    assert run_deepseek.recorded_attempt(row, tmp_path, "current") is None


def test_harbor_evaluation_disallows_simultaneous_workspace_writers(tmp_path):
    import pytest
    from evaluation.run_deepseek import EvaluationBusy, evaluation_lock

    with evaluation_lock(tmp_path):
        with pytest.raises(EvaluationBusy), evaluation_lock(tmp_path):
            pytest.fail("A second report writer acquired the lock")
    with evaluation_lock(tmp_path):
        assert (tmp_path / "deepseek-harbor.lock").is_file()


def test_division_reference_fix_changes_only_the_offline_copy(tmp_path):
    import shutil

    from evaluation.harbor_preflight import adapt_reference
    from platform_app.lever import sha256

    source = TASKS / "dbt-fix-division-by-zero/solution/solve.sh"
    before = sha256(source)
    task = tmp_path / "dbt-fix-division-by-zero"
    copy = task / "solution/solve.sh"
    copy.parent.mkdir(parents=True)
    shutil.copyfile(source, copy)
    result = adapt_reference(task)
    original = source.read_text(encoding="utf-8")
    assert copy.read_text(encoding="utf-8") == original.replace(
        "    group by customer_id\n", "    group by customer_id, ref.ref_date\n", 1,
    )
    assert result["before"] == sha256(source) == before
    assert result["after"] == sha256(copy) != before


def test_oracle_timeout(tmp_path, monkeypatch):
    import json
    import sys
    from types import SimpleNamespace

    from evaluation import harbor_preflight

    task = "probe"
    plan = tmp_path / "evaluation/plan.yaml"
    plan.parent.mkdir()
    plan.write_text("primary_suite: {}\n", encoding="utf-8")
    monkeypatch.setattr(harbor_preflight, "ROOT", tmp_path)
    monkeypatch.setattr(harbor_preflight, "uuid4", lambda: SimpleNamespace(hex="run"))
    monkeypatch.setattr(harbor_preflight, "primary_suite", lambda: {"tasks": [task]})
    monkeypatch.setattr(harbor_preflight, "harbor_base_image", lambda: "pinned-base")
    monkeypatch.setattr(harbor_preflight, "verifier_snapshot", lambda task: {"tests/test.sh": "hash"})
    def prepare(source, output, **_):
        task_path = output / "task" / source.name
        compose = task_path / "environment/docker-compose.yaml"
        compose.parent.mkdir(parents=True)
        compose.write_text("services:\n  main:\n    network_mode: bridge\n", encoding="utf-8")
        return task_path
    monkeypatch.setattr(harbor_preflight, "prepare_harbor_task", prepare)
    monkeypatch.setattr(harbor_preflight.subprocess, "check_output", lambda *args, **kwargs: "pinned-runtime")
    monkeypatch.setattr(sys, "argv", ["harbor_preflight"])

    def timeout(command, **options):
        assert options["env"]["LITELLM_LOCAL_MODEL_COST_MAP"] == "True"
        raise harbor_preflight.subprocess.TimeoutExpired(command, options["timeout"])

    monkeypatch.setattr(harbor_preflight.subprocess, "run", timeout)
    assert harbor_preflight.main() == 124
    report = next(tmp_path.glob("workspaces/harbor-preflight/*/preflight.json"))
    recorded = json.loads(report.read_text(encoding="utf-8"))
    assert recorded["returncode"] == 124
    assert recorded["model_calls"] == 0
    assert recorded["cases"][0]["passed"] is None


def test_mixed_harbor_revision_is_not_included_in_batch_pass_rate(tmp_path, monkeypatch):
    import json
    from uuid import uuid4

    from evaluation import run_primary

    run_id = uuid4()
    output = tmp_path / "workspaces/evaluations" / run_id.hex
    output.mkdir(parents=True)
    (output / "run.json").write_text(json.dumps({"budget": {"harness_sha256": "old"}}), encoding="utf-8")
    monkeypatch.setattr(run_primary, "ROOT", tmp_path)
    request = {"spec": {"task": "sample", "group": "full_platform", "rounds": 1},
               "status": "COMPLETED", "result_ids": [run_id]}
    result = run_primary.summarize([request], expected_harness="current")
    assert result["cases"][0]["error_category"] == "HARNESS_REVISION_MISMATCH"
    assert result["groups"]["full_platform"]["pass_rate"] is None


def test_batch_rounds_and_evidence(tmp_path, monkeypatch):
    import json
    from uuid import uuid4

    from evaluation import run_primary
    from platform_app.lever import sha256

    run_id = uuid4()
    output = tmp_path / "workspaces/evaluations" / run_id.hex
    native = output / "harbor/result.json"
    native.parent.mkdir(parents=True)
    trial = {
        "task_name": "sample", "trial_name": "sample__trial",
        "verifier_result": {"rewards": {"reward": 1}},
        "agent_result": {"metadata": {"experiment_group": "full_platform"}},
    }
    native.write_text(json.dumps(trial), encoding="utf-8")
    recorded = {
        "budget": {"harness_sha256": "current"}, "tasks": ["sample"],
        "experiment_group": "full_platform", "rounds": 2, "model": "example",
        "evidence_sha256": {native.relative_to(output).as_posix(): sha256(native)},
    }
    (output / "run.json").write_text(json.dumps(recorded), encoding="utf-8")
    monkeypatch.setattr(run_primary, "ROOT", tmp_path)
    request = {
        "spec": {"task": "sample", "group": "full_platform", "rounds": 2, "model": "example"},
        "status": "FAILED", "result_ids": [run_id],
    }
    pending = {"spec": request["spec"], "status": "QUEUED", "result_ids": []}
    result = run_primary.summarize([request, pending], expected_harness="current")
    assert [case["round"] for case in result["cases"]] == [1, 2, 1, 2]
    group = result["groups"]["full_platform"]
    assert (group["passed"], group["graded"], group["scheduled"], group["pass_rate"]) == (1, 1, 4, None)

    trial["verifier_result"]["rewards"]["reward"] = 0
    native.write_text(json.dumps(trial), encoding="utf-8")
    result = run_primary.summarize([request], expected_harness="current")
    assert {case["error_category"] for case in result["cases"]} == {"RUN_EVIDENCE_MISMATCH"}
    assert result["groups"]["full_platform"]["graded"] == 0

    native.write_text("{", encoding="utf-8")
    result = run_primary.summarize([request], expected_harness="current")
    assert {case["error_category"] for case in result["cases"]} == {"RUN_EVIDENCE_UNAVAILABLE"}
    assert result["groups"]["full_platform"]["graded"] == 0


def test_local_harbor_digest_detects_verifier_edits(tmp_path):
    from platform_app.harbor_contract import local_task_sha256

    verifier = tmp_path / "tests" / "test_outputs.py"
    verifier.parent.mkdir()
    verifier.write_text("assert True\n", encoding="utf-8")
    first = local_task_sha256(tmp_path)
    verifier.write_text("assert False\n", encoding="utf-8")
    assert local_task_sha256(tmp_path) != first
