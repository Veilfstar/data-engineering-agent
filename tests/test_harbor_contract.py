import json
from pathlib import Path
import subprocess
import sys

import duckdb

from platform_app.harbor_contract import (
    COHORT_OUTPUT_CHECK, DEFERRED_REVENUE_CHECK, LEDGER_OUTPUT_CHECK, LIFECYCLE_OUTPUT_CHECK, STANDALONE_DUCKDB_SETUP,
    PAYMENT_ANALYTICS_CHECK, PROMOTION_CSV_EXPORT, WAREHOUSE_INVENTORY_CHECK,
    bind_promotion_source_refs, bind_standalone_source_refs, cohort_output_columns, declared_dbt_nodes, declared_project_files,
    declares_inventory_sales_reconciliation,
    missing_dbt_nodes, missing_source_filters, normalize_customer_lifecycle_sources, normalize_new_product_months, preserve_order_population,
    preserve_zero_sales_stockout, restore_customer_snapshot_source, restore_source_exclusion,
    restore_wishlist_reference, source_filter_contract, standalone_duckdb_profile, standalone_duckdb_sources,
    workforce_model_batches,
)


def test_product_month_endpoints_follow_public_null_contract():
    query = "select\n  months_active,\n  first_month_units,\n  last_month_units,\n  month_velocity_change,\n  monthly_trend\nfrom calculated"
    task = instruction("dbt-product-sales-velocity")
    repaired = normalize_new_product_months(task, query)
    assert "case when months_active >= 2 then first_month_units end as first_month_units," in repaired
    assert "case when months_active >= 2 then last_month_units end as last_month_units," in repaired
    assert normalize_new_product_months(task, repaired) == repaired
    assert normalize_new_product_months("Other task", query) == query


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
    from uuid import uuid4

    from evaluation import run_deepseek

    plan = tmp_path / "evaluation/plan.yaml"
    plan.parent.mkdir()
    plan.write_text("primary_suite: {}\n", encoding="utf-8")
    runtime = tmp_path / "workspaces/workbench-runtime"
    runtime.mkdir(parents=True)
    result = tmp_path / "workspaces/evaluations" / uuid4().hex
    result.mkdir(parents=True)
    (result / "run.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(run_deepseek, "ROOT", tmp_path)
    monkeypatch.setattr(run_deepseek, "primary_suite",
                        lambda: {"tasks": ["first", "next"], "groups": ["full_platform"], "rounds": 1})
    monkeypatch.setattr(run_deepseek, "acceptance_snapshot", lambda: (plan, "accepted"))
    monkeypatch.setattr(run_deepseek, "harness_sha256", lambda _: "current")
    monkeypatch.setattr(run_deepseek, "uuid4", lambda: SimpleNamespace(hex="sample"))
    monkeypatch.setattr(run_deepseek, "summarize", lambda rows, _: {
        "cases": [{"passed": False if row["result_ids"] else None} for row in rows],
    })
    monkeypatch.setattr(sys, "argv", ["run_deepseek", "--fresh"])
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout=str(result), stderr="")

    monkeypatch.setattr(run_deepseek.subprocess, "run", run)
    assert run_deepseek.main() == 1
    assert len(calls) == 1 and "first" in calls[0] and "next" not in calls[0]
    report = json.loads(next(runtime.glob("*.json")).read_text(encoding="utf-8"))
    assert [request["status"] for request in report["requests"]] == ["COMPLETED", "QUEUED"]
    calls.clear()
    monkeypatch.setattr(sys, "argv", ["run_deepseek", "--fresh", "--finish-batch"])
    assert run_deepseek.main() == 1
    assert len(calls) == 2 and "first" in calls[0] and "next" in calls[1]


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


def test_oracle_timeout_preserves_preflight_evidence(tmp_path, monkeypatch):
    import json
    import sys

    from evaluation import harbor_preflight

    task = "dbt-daily-order-summary"
    plan = tmp_path / "evaluation/plan.yaml"
    plan.parent.mkdir()
    plan.write_text("primary_suite: {}\n", encoding="utf-8")
    monkeypatch.setattr(harbor_preflight, "ROOT", tmp_path)
    monkeypatch.setattr(harbor_preflight, "primary_suite", lambda: {"tasks": [task]})
    monkeypatch.setattr(harbor_preflight, "harbor_base_image", lambda: "pinned-base")
    monkeypatch.setattr(harbor_preflight, "prepare_harbor_task",
                        lambda source, output, **_: output / "task" / source.name)
    monkeypatch.setattr(harbor_preflight.subprocess, "check_output", lambda *args, **kwargs: "pinned-runtime")
    monkeypatch.setattr(sys, "argv", ["harbor_preflight"])

    def timeout(command, **options):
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
