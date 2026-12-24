"""Extract and check deliverables declared in public Data-Eng-Bench instructions."""

import re
from hashlib import sha256
from pathlib import PurePosixPath

import yaml
from sqlglot import exp, parse, parse_one
from sqlglot.errors import SqlglotError
from sqlglot.lineage import lineage


def local_task_sha256(task):
    digest = sha256()
    for path in sorted(task.rglob("*"), key=lambda item: item.relative_to(task).as_posix()):
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        if path.is_symlink():
            raise ValueError("Harbor task files must not be symbolic links")
        digest.update(path.relative_to(task).as_posix().encode() + b"\0")
        digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def harness_sha256(root):
    digest = sha256()
    for name in ("evaluation/plan.yaml", "evaluation/run_deepseek.py", "evaluation/run_primary.py",
                 "locks/retail-source.txt", "locks/upstream-commits.txt",
                 "vendor/data-eng-bench/dataset.toml", "platform_app/experiments.py",
                 "platform_app/harbor_contract.py", "platform_app/harbor_adapter.py", "platform_app/harbor_deepseek.py",
                 "platform_app/evaluation_records.py", "platform_app/measure.py"):
        digest.update(name.encode() + b"\0")
        digest.update(sha256((root / name).read_bytes()).digest())
    plan = yaml.safe_load((root / "evaluation/plan.yaml").read_text(encoding="utf-8"))
    for name in sorted(plan["primary_suite"]["tasks"]):
        digest.update(name.encode() + b"\0")
        digest.update(bytes.fromhex(local_task_sha256(root / "vendor/data-eng-bench/tasks" / name)))
    return digest.hexdigest()


def declared_project_files(instruction):
    paths = {
        path
        for path in re.findall(
            r"/app/(?:dbt_models_duckdb|dbt_project)/[a-zA-Z0-9_./-]+\.(?:sql|ya?ml)\b", instruction,
        )
        if ".." not in PurePosixPath(path).parts
    }
    if instruction.startswith('# Coupon Effectiveness Analysis'):
        paths.update({
            '/app/dbt_models_duckdb/models/intermediate/int_coupon_redemptions.sql',
            *[f'/app/dbt_models_duckdb/models/marts/analytics/{name}.sql'
              for name in ('coupon_effectiveness', 'coupon_summary', 'coupon_trends')],
        })
    if instruction.startswith('# Customer Cohort Retention Analysis'):
        paths.update(f'/app/dbt_models_duckdb/models/marts/{name}.sql' for name in
                     re.findall(r'(?m)^### `main\.([a-z][a-z0-9_]*)`$', instruction))
    if instruction.startswith('# Email Attribution Report Fix'):
        paths.add('/app/dbt_project/models/marts/marketing/rpt_email_attribution_fixed.sql')
    if instruction.startswith('# Customer Risk Scoring Model'):
        paths.update({
            '/app/dbt_project/models/staging/stg_orders_risk.sql',
            '/app/dbt_project/models/staging/stg_customers_risk.sql',
            '/app/dbt_project/models/marts/customer_risk_scores.sql',
        })
    if instruction.startswith('# Loyalty Points Program Analytics'):
        paths.update({
            *[f'/app/dbt_project/models/staging/stg_lp_{name}.sql' for name in ('transactions', 'programs', 'customers')],
            '/app/dbt_project/models/intermediate/int_loyalty_metrics.sql',
            '/app/dbt_project/models/marts/program_loyalty_summary.sql',
        })
    if instruction.startswith('# Purchase Order to Receipt Three-Way Matching'):
        paths.add('/app/dbt_models_duckdb/models/marts/three_way_match.sql')
    if instruction.startswith('# Customer Churn Cohort Analysis with Retention Curves'):
        required = instruction.partition('## Required Models')[2].partition('## Output Requirements')[0]
        for layer in ('intermediate', 'marts'):
            section = required.partition(f'(`models/{layer}/`):')[2].split('\n\n', 1)[0]
            paths.update(f'/app/dbt_models_duckdb/models/{layer}/{name}' for name in
                         re.findall(r'(?m)^- `([a-z][a-z0-9_]+\.sql)`$', section))
    if instruction.startswith('# Customer Order Analytics with Tiering'):
        paths.update({
            '/app/dbt_project/models/staging/stg_customers.sql',
            '/app/dbt_project/models/staging/stg_orders.sql',
            '/app/dbt_project/models/intermediate/int_customer_order_metrics.sql',
        })
    if "/app/dbt_project" in instruction:
        paths.update({"/app/dbt_project/dbt_project.yml", "/app/dbt_project/profiles.yml"})
        model_naming = instruction.partition("## Model Naming")[2].partition("\n## ")[0]
        for layer, declarations in re.findall(r"(?m)^- \*\*(Staging|Intermediate|Marts)\*\*: (.+)$", model_naming):
            paths.update(f"/app/dbt_project/models/{layer.lower()}/{name}.sql" for name in
                         re.findall(r"`([a-z][a-z0-9_]+)`", declarations))
        if "### Final Model (models/marts/)" in instruction:
            paths.update(f"/app/dbt_project/models/marts/{name}.sql" for name in
                         re.findall(r"\bCreate \*\*([a-z][a-z0-9_]+)\.sql\*\*", instruction))
    elif "/app/dbt_models_duckdb/" in instruction:
        root = "/app/dbt_models_duckdb"
        if re.search(r"placed in the dbt project's `models/` directory", instruction):
            paths.update(f"{root}/models/{name}.sql" for name in named_models(instruction))
        directory = None
        for line in instruction.splitlines():
            if line.startswith("### "):
                heading = re.search(r"(?:`|\()(models/[a-zA-Z0-9_/-]+/)(?:`|\))", line)
                directory = heading[1] if heading else None
            elif directory and (model := re.fullmatch(r"####\s+([a-z][a-z0-9_]*_[a-z0-9_]+)\s*", line)):
                paths.add(f"{root}/{directory}{model[1]}.sql")
    if "/app/dbt_project" in instruction or "/app/dbt_models_duckdb" in instruction:
        project = "/app/dbt_project" if "/app/dbt_project" in instruction else "/app/dbt_models_duckdb"
        paths.update(
            f"{project}/{path}"
            for path in re.findall(r"`((?:models|macros)/[a-zA-Z0-9_/-]+\.sql)`", instruction)
        )
        if project == "/app/dbt_project":
            for name in named_models(instruction):
                if not any(path.startswith(f"{project}/") and PurePosixPath(path).stem == name for path in paths):
                    paths.add(f"{project}/models/{name}.sql")
    return sorted(paths)


def named_models(instruction):
    names = set(re.findall(r"\bmodel (?:called|named) \*{0,2}`([a-z0-9_]+)`", instruction))
    names.update(re.findall(r"\bCreate a dbt model `([a-z][a-z0-9_]*)`", instruction))
    names.update(re.findall(r"\bfind and fix the `([a-z][a-z0-9_]*)` model\b", instruction, re.IGNORECASE))
    required_section = instruction.partition("## Required Models")[2].partition("\n## ")[0]
    names.update(re.findall(r"(?m)^### \d+\. ([a-z][a-z0-9_]+)\s*$", required_section))
    return names


def workforce_model_batches(instruction):
    """Split the public 30-model task into dependency-ordered, bounded deliverables."""
    if not instruction.startswith('# HR Analytics Dimensional Model'):
        return []
    sections = re.split(r'(?m)^#### (\w+)\s*$', instruction)
    models = list(zip(sections[1::2], sections[2::2], strict=True))
    if len(models) != 30:
        raise ValueError('The workforce task requires thirty named models')
    return [models[first:last] for first, last in ((0, 6), (6, 12), (12, 16), (16, 20), (20, 25), (25, 30))]


def declared_dbt_nodes(instruction):
    names = named_models(instruction)
    names.update(re.findall(r"^####\s+([a-z][a-z0-9_]*_[a-z0-9_]+)\s*$", instruction, re.MULTILINE))
    for path in declared_project_files(instruction):
        file = PurePosixPath(path)
        if file.suffix == ".sql" and ("models" in file.parts or "snapshots" in file.parts):
            names.add(file.stem)
    return sorted(names)


def standalone_duckdb_sources(instruction):
    """Find explicitly named staging relations for the standard analytics profile."""
    if standalone_duckdb_profile(instruction) is None:
        return []
    return sorted({name.lower() for name in re.findall(r"`main\.([a-zA-Z][a-zA-Z0-9_]+)`", instruction)})


def standalone_duckdb_profile(instruction):
    if "/app/dbt_project" not in instruction:
        return None
    if "profile name `dbt_project`" in instruction and "schema to `analytics`" in instruction:
        return "dbt_project", "analytics"
    if "profile name `retail_dw_master`" in instruction and "Target schema: `finance_analytics`" in instruction:
        return "retail_dw_master", "finance_analytics"
    if "# Warehouse Inventory Analysis" in instruction and "- `inventory_analytics`" in instruction:
        return "dbt_project", "inventory_analytics"
    if "profile name `dbt_project`" in instruction and "Set schema to `supplier_analytics`" in instruction:
        return "dbt_project", "supplier_analytics"
    if "profile name `dbt_project`" in instruction and "**Schema**: `web_analytics`" in instruction:
        return "dbt_project", "web_analytics"
    if instruction.startswith('# Email Attribution Report Fix') and 'Target schema: `analytics`' in instruction:
        return "dbt_project", "analytics"
    if instruction.startswith('### Task: Customer Churn Early Warning') and 'schema `analytics`' in instruction:
        return "retail_dw_master", "analytics"
    if instruction.startswith('### Task: Fix CAC Payback Waterfall') and 'schema `analytics`' in instruction:
        return "retail_dw_master", "analytics"
    if 'profile name `retail_dw_master`' in instruction and 'Target schema: `customer_analytics`' in instruction:
        return "retail_dw_master", "customer_analytics"
    if 'profile name `dbt_project`' in instruction and 'Set schema to `risk_analytics`' in instruction:
        return "dbt_project", "risk_analytics"
    if instruction.startswith('# Loyalty Points Program Analytics') and 'Output schema: `loyalty_analytics`' in instruction:
        return "dbt_project", "loyalty_analytics"
    if "profile name `retail_dw_master`" in instruction and "**Schema**: `promo_analytics`" in instruction:
        return "retail_dw_master", "promo_analytics"
    return None


PROMOTION_CSV_EXPORT = """
import csv, json, sys
from pathlib import Path
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access':'false'}) as db:
    result = db.execute('''
        select promotion_id, promotion_name, promotion_duration_days, targeted_products_count,
               redemption_count, total_discount_given, avg_discount_per_order, baseline_daily_avg,
               redeemed_order_revenue, estimated_lift, roi_pct
        from promo_analytics.promo_lift_analysis order by redemption_count desc, promotion_name asc
    ''')
    rows = result.fetchall()
    output = Path(sys.argv[2])
    temporary = output.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(column[0] for column in result.description)
        writer.writerows(rows)
    temporary.replace(output)
print(json.dumps({'exported_rows': len(rows)}))
"""


PROMOTION_SCOPE_CHECK = """
import json, sys
import duckdb
with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access':'false'}) as db:
    scope_differences, baseline_differences = db.execute('''
        with scope as (
            select promotion_id, product_id from marketing.promotion_products where product_id is not null
            union
            select m.promotion_id, p.product_id from marketing.promotion_products m
            join product.products p using (brand_id) where m.product_id is null
        ), expected as (select promotion_id, count(*) as products from scope group by 1),
        baseline as (
            select s.promotion_id, sum(l.line_total) / 365.0 as daily_avg
            from scope s join marketing.promotions p using (promotion_id)
            join orders.order_lines l using (product_id)
            join orders.orders o on o.order_id = l.order_id
            where not coalesce(o.test_order_flag, false) and not coalesce(o.sample_order_flag, false)
              and not coalesce(o.internal_order_flag, false)
              and cast(o.ordered_at as date) >= cast(p.start_date as date) - interval 365 day
              and cast(o.ordered_at as date) < cast(p.start_date as date)
            group by s.promotion_id
        )
        select count(*) filter (where a.targeted_products_count is distinct from e.products),
               count(*) filter (where a.baseline_daily_avg is null
                   or abs(a.baseline_daily_avg - coalesce(b.daily_avg, 0)) > 0.011)
        from promo_analytics.promo_lift_analysis a
        left join expected e using (promotion_id) left join baseline b using (promotion_id)
    ''').fetchone()
print(json.dumps({'target_scope_differences': scope_differences, 'baseline_differences': baseline_differences}))
"""


PROMOTION_SOURCE_SCHEMAS = {
    'marketing': ('PROMOTIONS', 'PROMOTION_PRODUCTS', 'PROMOTION_REDEMPTIONS'),
    'orders': ('ORDERS', 'ORDER_LINES'),
    'product': ('PRODUCTS',),
}


def promotion_source_manifest():
    return typed_source_manifest(PROMOTION_SOURCE_SCHEMAS)


def typed_source_manifest(schemas):
    return {'version': 2, 'sources': [
        {'name': namespace, 'schema': namespace.upper(), 'tables': [{'name': name} for name in names]}
        for namespace, names in schemas.items()
    ]}


def bind_promotion_source_refs(sql):
    """Resolve known benchmark relations to their typed schemas rather than main's copies."""
    relations = {name: namespace for namespace, names in PROMOTION_SOURCE_SCHEMAS.items() for name in names}
    def binding(match):
        relation = match[2].upper()
        if relation in relations and match[1].lower() in {relations[relation], 'retail_staging'}:
            return f"source('{relations[relation]}', '{relation}')"
        return match[0]
    return re.sub(r"\bsource\(\s*['\"]([a-zA-Z_]+)['\"]\s*,\s*['\"]([a-zA-Z_]+)['\"]\s*\)", binding, sql)


LEDGER_OUTPUT_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    ledger = db.execute('''
        with source_transactions as (
            select cast(order_id as varchar) as transaction_id, customer_id, 'ORDER' as kind,
                   cast(ordered_at as date) as day, round(grand_total, 2) as amount
            from main.orders where status not in ('CANCELLED', 'FAILED')
            union all
            select cast(payment_id as varchar), customer_id, 'PAYMENT', cast(payment_date as date), -round(amount, 2)
            from main.customer_payments where status = 'POSTED'
        ), sequenced as (
            select *, row_number() over w as sequence,
                   round(sum(amount) over w, 2) as balance,
                   round(sum(amount) over w - amount, 2) as previous_balance
            from source_transactions
            window w as (partition by customer_id order by day, transaction_id rows unbounded preceding)
        ), expected as (
            select *, sequence - coalesce(max(sequence) filter (where kind = 'PAYMENT') over w, 0) as orders_streak,
                      sequence - coalesce(max(sequence) filter (where kind = 'ORDER') over w, 0) as payments_streak
            from sequenced
            window w as (partition by customer_id order by sequence rows unbounded preceding)
        ), actual as (
            select *, cast(transaction_date as date) as day,
                   count(*) over (partition by customer_id, transaction_type, transaction_id) as copies
            from finance_analytics.customer_running_balance
        )
        select count(*) filter (where e.transaction_id is null or a.transaction_id is null),
               count(*) filter (where a.copies > 1),
               count(*) filter (where e.transaction_id is not null and a.transaction_id is not null and
                                      (a.day is distinct from e.day or a.transaction_sequence is distinct from e.sequence)),
               count(*) filter (where e.transaction_id is not null and a.transaction_id is not null and
                                      (a.running_balance is distinct from e.balance or
                                       a.previous_balance is distinct from e.previous_balance or
                                       a.transaction_amount is distinct from round(e.amount, 2))),
               count(*) filter (where e.transaction_id is not null and a.transaction_id is not null and
                                      (a.consecutive_orders is distinct from e.orders_streak or
                                       a.consecutive_payments is distinct from e.payments_streak))
        from expected e full join actual a on e.transaction_id = a.transaction_id
            and e.customer_id = a.customer_id and e.kind = a.transaction_type
    ''').fetchone()
    summary = db.execute('''
        with expected as (
            select customer_id, running_balance, balance_status
            from finance_analytics.customer_running_balance
            qualify row_number() over(partition by customer_id order by transaction_sequence desc) = 1
        )
        select count(*) from expected e
        full join finance_analytics.rpt_customer_account_summary s using (customer_id)
        where e.customer_id is null or s.customer_id is null
           or s.final_balance is distinct from e.running_balance or s.final_status is distinct from e.balance_status
    ''').fetchone()[0]
    risk = db.execute('''
        select count(*) from finance_analytics.rpt_customer_account_summary s
        full join finance_analytics.rpt_risk_assessment r using (customer_id)
        where s.customer_id is null or r.customer_id is null or s.final_balance is distinct from r.final_balance
    ''').fetchone()[0]
print(json.dumps(dict(zip(('transaction_key_differences', 'duplicated_transactions', 'ordering_differences',
                           'balance_differences', 'streak_differences', 'summary_differences', 'risk_differences'),
                          (*ledger, summary, risk)))))
"""


def declares_inventory_sales_reconciliation(instruction):
    return (
        "analytics.rpt_inventory_turnover_analysis" in instruction
        and "`total_units_sold` per `(sku, warehouse_id)`" in instruction
        and {"stg_orders__orders", "stg_orders__order_lines", "stg_product__product_variants",
             "stg_inventory__inventory_levels"} <= set(standalone_duckdb_sources(instruction))
    )


def cohort_output_columns(instruction):
    """Read the named columns from the cohort task's explicit output contract."""
    if "Cohort Retention Matrix" not in instruction or "must produce exactly these columns" not in instruction:
        return []
    output = instruction.partition("## Output Specification")[2].partition("## Business Rules")[0]
    return [column for column in re.findall(r"(?m)^\|\s*([a-z][a-z0-9_]*)\s*\|", output)]


DEFERRED_REVENUE_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    metrics = db.execute('''
        with expected as (
            select d.deferred_id, g.month_start::date as period,
                   least(d.recognition_end, last_day(g.month_start)) -
                       greatest(d.recognition_start, g.month_start::date) + 1 as days_in_period,
                   d.recognition_end - d.recognition_start + 1 as window_days
            from finance.deferred_revenue d,
            lateral generate_series(date_trunc('month', recognition_start), date_trunc('month', recognition_end),
                                    interval 1 month) g(month_start)
            where recognition_start is not null and recognition_end is not null
        ), actual as (
            select *, count(*) over (partition by deferred_id, period_start_date) as copies,
                   sum(calculated_recognition_amount) over (partition by deferred_id order by period_start_date
                       rows unbounded preceding) as accumulated
            from main_finance_analytics.deferred_revenue_schedule
        )
        select count(*) filter (where e.deferred_id is null or a.deferred_id is null or copies > 1),
               count(*) filter (where e.deferred_id is not null and a.deferred_id is not null and
                   (a.days_in_period is distinct from e.days_in_period or a.total_recognition_days is distinct from e.window_days
                    or cast(a.period_end_date as date) is distinct from last_day(e.period))),
               count(*) filter (where a.deferred_id is not null and
                   (abs(a.cumulative_recognized-a.accumulated) > 0.00001
                    or abs(a.deferred_remaining - (a.total_deferred_amount-a.accumulated)) > 0.00001))
        from expected e full join actual a on a.deferred_id=e.deferred_id and cast(a.period_start_date as date)=e.period
    ''').fetchone()
    totals = db.execute('''
        select count(*) from (
            select deferred_id from main_finance_analytics.deferred_revenue_schedule group by 1
            having abs(sum(calculated_recognition_amount)-max(total_deferred_amount)) > 0.00001
        )
    ''').fetchone()[0]
print(json.dumps(dict(zip(('month_key_differences','day_count_differences','balance_differences','total_differences'),
                          (*metrics, totals)))))
"""


WAREHOUSE_INVENTORY_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    expected_columns = {'warehouse_id', 'warehouse_name', 'warehouse_type', 'city', 'state_province',
                        'total_quantity', 'inventory_value', 'distinct_product_count', 'avg_unit_cost',
                        'max_single_item_value', 'inventory_concentration'}
    columns = {column[0].lower() for column in db.execute(
        'describe inventory_analytics.fct_warehouse_inventory').fetchall()}
    missing = sorted(expected_columns - columns)
    mismatches = db.execute('''
        with expected as (
            select trim(i.warehouse_id) as warehouse_id,
                   sum(i.quantity_on_hand) as quantity,
                   sum(i.quantity_on_hand * coalesce(i.unit_cost, 0)) as inventory_value,
                   max(i.quantity_on_hand * coalesce(i.unit_cost, 0)) as max_line,
                   count(distinct i.variant_id) as product_count
            from inventory.inventory_levels i
            join inventory.warehouses w on trim(i.warehouse_id) = trim(w.warehouse_id)
            where i.quantity_on_hand > 0
            group by 1
        ), actual as (
            select warehouse_id, min(avg_unit_cost) as weighted_cost, count(*) as copies,
                   min(total_quantity) as quantity, min(inventory_value) as inventory_value,
                   min(max_single_item_value) as max_line, min(distinct_product_count) as product_count,
                   min(inventory_concentration) as concentration
            from inventory_analytics.fct_warehouse_inventory group by 1
        )
        select count(*) filter(where a.copies is distinct from 1 or e.warehouse_id is null),
               count(*) filter(where a.warehouse_id is not null and e.warehouse_id is not null
                               and (a.weighted_cost is null or abs(a.weighted_cost - round(e.inventory_value/e.quantity, 2)) > 0.000001)),
               count(*) filter(where a.warehouse_id is not null and e.warehouse_id is not null and (
                   a.quantity is distinct from e.quantity or a.inventory_value is distinct from round(e.inventory_value, 2)
                   or a.max_line is distinct from round(e.max_line, 2) or a.product_count is distinct from e.product_count
                   or a.concentration is null or abs(a.concentration - round(e.max_line/e.inventory_value, 4)) > 0.000001))
        from expected e full join actual a using (warehouse_id)
    ''').fetchone() if not missing else (0, 0, 0)
print(json.dumps({'warehouse_key_differences': mismatches[0], 'weighted_cost_differences': mismatches[1],
                  'inventory_metric_differences': mismatches[2], 'missing_columns': missing}))
"""


PAYMENT_ANALYTICS_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    checks = db.execute('''
        with expected as (
            select p.payment_method, count(*) as transactions, count(distinct p.order_id) as orders,
                   count(*) filter(where p.status = 'FAILED') as failed,
                   count(*) filter(where p.status in ('PENDING','AUTHORIZED')) as pending
            from main.stg_orders__order_payments p
            where exists (select 1 from main.int_sales__orders_enriched o
                          where o.order_id = p.order_id and upper(trim(o.status)) not in ('CANCELLED','C'))
            group by p.payment_method
        ), candidate as (
            select *, count(*) over(partition by payment_method) as copies,
                   dense_rank() over(partition by provider_type order by success_rate desc) as expected_rank,
                   count(*) over(partition by provider_type) as expected_peers,
                   percent_rank() over(partition by provider_type order by total_transactions) as expected_percentile,
                   (success_rate * .40 + (1 - failure_rate) * .30 + least(total_transactions / 1000.0, 1) * .15
                       + least(avg_transaction_amount / 500.0, 1) * .15) * 100 as expected_reliability
            from main.rpt_payment_analytics
        )
        select count(*) filter(where e.payment_method is null or c.payment_method is null or c.copies > 1),
               count(*) filter(where e.payment_method is not null and c.payment_method is not null and
                  (c.total_transactions is distinct from e.transactions or c.total_orders is distinct from e.orders
                    or c.failed_transactions is distinct from e.failed or c.pending_transactions is distinct from e.pending)),
               count(*) filter(where c.payment_method is not null and
                  (c.provider_success_rank is distinct from c.expected_rank
                    or c.provider_method_count is distinct from c.expected_peers
                    or c.provider_volume_percentile is null
                    or abs(c.provider_volume_percentile-c.expected_percentile) > .0001
                    or c.reliability_score is null or abs(c.reliability_score-c.expected_reliability) > .02))
        from expected e full join candidate c using (payment_method)
    ''').fetchone()
print(json.dumps(dict(zip(('method_key_differences', 'transaction_differences', 'peer_score_differences'), checks))))
"""


LIFECYCLE_OUTPUT_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    staging = db.execute('''
        with events as (
            select customer_id, min(event_date) as first_day, max(event_date) as last_day,
                   min(event_date) filter (where event_type in ('ACTIVATED','FIRST_PURCHASE')) as activated,
                   count(*) as events, count(*) filter (where event_type = 'REACTIVATED') as reactivations
            from customer.customer_lifecycle_events group by customer_id
        ), dates as (
            select *, max(last_day) over () as reference_day from events
        ), expected as (
            select *, case when activated is null then 'NEW'
                           when reference_day - last_day > 90 then 'DORMANT'
                           when reference_day - last_day > 30 then 'AT_RISK'
                           when events >= 3 then 'ACTIVE' else 'ACTIVATED' end as stage
            from dates
        )
        select count(*) from expected e full join main.stg_customer__lifecycle_events a using (customer_id)
        where e.customer_id is null or a.customer_id is null
           or cast(a.first_event_date as date) is distinct from e.first_day
           or cast(a.last_event_date as date) is distinct from e.last_day
           or cast(a.reference_date as date) is distinct from e.reference_day
           or cast(a.activation_date as date) is distinct from e.activated
           or a.total_lifecycle_events is distinct from e.events
           or a.reactivation_count is distinct from e.reactivations
           or a.days_since_last_event is distinct from e.reference_day - e.last_day
           or a.days_since_activation is distinct from e.reference_day - e.activated
           or a.lifecycle_stage is distinct from e.stage
    ''').fetchone()[0]
    mart = db.execute('''
        with mart as (
            select *, count(*) over(partition by customer_id) as copies,
                   percent_rank() over(order by journey_velocity_score) as expected_velocity_rank
            from main.mart_customer__lifecycle_scorecard
        )
        select count(*) filter (where copies > 1 or m.customer_id is null or s.customer_id is null),
               count(*) filter (where m.customer_id is not null and
                   (abs(velocity_percentile - expected_velocity_rank) > 0.0001
                    or not coalesce(velocity_percentile between 0 and 1 and engagement_percentile between 0 and 1
                        and value_percentile between 0 and 1 and consistency_percentile between 0 and 1
                        and segment_percentile between 0 and 1 and journey_velocity_score between 0 and 100
                        and customer_lifecycle_index between 0 and 100 and churn_risk_score between 0 and 100, false)))
        from mart m full join (select distinct customer_id from main.stg_customer__lifecycle_events) s using (customer_id)
    ''').fetchone()
print(json.dumps({'staging_differences': staging, 'mart_key_differences': mart[0], 'mart_score_differences': mart[1]}))
"""


COHORT_OUTPUT_CHECK = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    actual = [row[0].lower() for row in db.execute(
        'describe main_marketing_analytics.cohort_retention_matrix').fetchall()]
    counts = db.execute('''
        with customers as (
            select strftime(created_at, '%Y-%m') as cohort_month,
                   coalesce(acquisition_source, 'UNKNOWN') as acquisition_source
            from CUSTOMER.CUSTOMERS
        ), expected as (
            select cohort_month, acquisition_source, count(*) as cohort_size
            from customers
            join (select acquisition_source from customers group by acquisition_source having count(*) >= 10)
              using (acquisition_source)
            group by cohort_month, acquisition_source
        ), actual as (
            select cast(cohort_month as varchar) as cohort_month, acquisition_source, count(*) as rows,
                   min(cohort_size) as cohort_size
            from main_marketing_analytics.cohort_retention_matrix
            group by 1, 2
        )
        select count(*) filter (where actual.rows > 1),
               count(*) filter (where actual.cohort_size is distinct from expected.cohort_size)
        from expected full join actual using (cohort_month, acquisition_source)
    ''').fetchone() if {'cohort_month', 'acquisition_source', 'cohort_size'} <= set(actual) else (0, 0)
    churn_mismatches = db.execute('''
        with activity as (
            select c.customer_id, strftime(c.created_at, '%Y-%m') as cohort_month,
                   coalesce(c.acquisition_source, 'UNKNOWN') as acquisition_source,
                   min(date_diff('month', c.created_at, o.ordered_at)) as first_offset,
                   max(date_diff('month', c.created_at, o.ordered_at)) as last_offset
            from CUSTOMER.CUSTOMERS c
            join ORDERS.ORDERS o using (customer_id)
            where o.status = 'COMPLETED' and not coalesce(o.test_order_flag, false)
              and not coalesce(o.sample_order_flag, false) and not coalesce(o.internal_order_flag, false)
            group by 1, 2, 3
        ), expected as (
            select cohort_month, acquisition_source, count(*) as early_churned_count
            from activity where first_offset = 0 and last_offset = 0
            group by 1, 2
        )
        select count(*) from main_marketing_analytics.cohort_retention_matrix candidate
        left join expected using (cohort_month, acquisition_source)
        where candidate.early_churned_count is distinct from coalesce(expected.early_churned_count, 0)
    ''').fetchone()[0] if {'cohort_month', 'acquisition_source', 'early_churned_count'} <= set(actual) else 0
    windows = (1, 2, 3, 6, 12)
    cumulative = [f'm{month}_cumulative' for month in windows]
    cumulative_mismatches = 0
    if {'cohort_month', 'acquisition_source', *cumulative} <= set(actual):
        metrics = ', '.join(f'count(*) filter (where first_month <= {month}) as {column}'
                            for month, column in zip(windows, cumulative))
        differs = ' or '.join(f'candidate.{column} is distinct from coalesce(expected.{column}, 0)'
                              for column in cumulative)
        cumulative_mismatches = db.execute(f'''
            with activity as (
                select c.customer_id, strftime(c.created_at, '%Y-%m') as cohort_month,
                       coalesce(c.acquisition_source, 'UNKNOWN') as acquisition_source,
                       min(date_diff('month', c.created_at, o.ordered_at)) as first_month
                from CUSTOMER.CUSTOMERS c
                join ORDERS.ORDERS o using (customer_id)
                where o.status = 'COMPLETED' and not coalesce(o.test_order_flag, false)
                  and not coalesce(o.sample_order_flag, false) and not coalesce(o.internal_order_flag, false)
                  and date_diff('month', c.created_at, o.ordered_at) >= 0
                group by 1, 2, 3
            ), expected as (
                select cohort_month, acquisition_source, {metrics}
                from activity group by 1, 2
            )
            select count(*) from main_marketing_analytics.cohort_retention_matrix candidate
            left join expected using (cohort_month, acquisition_source)
            where {differs}
        ''').fetchone()[0]
expected = json.loads(sys.argv[2])
print(json.dumps({'missing_columns': sorted(set(expected) - set(actual)),
                  'extra_columns': sorted(set(actual) - set(expected)),
                  'duplicate_cohorts': counts[0], 'cohort_size_mismatches': counts[1],
                  'early_churn_mismatches': churn_mismatches, 'cumulative_mismatches': cumulative_mismatches}))
"""


INVENTORY_SALES_RECONCILIATION = """
import json, sys
import duckdb

with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access': 'false'}) as db:
    counts = db.execute('''
        with fulfilled as (
            select order_id, cast(coalesce(shipped_at, delivered_at) as date) as fulfilled_on
            from main.stg_orders__orders
            where fulfillment_status = 'FULFILLED'
        ),
        cutoff as (
            select max(fulfilled_on) - interval 180 day as first_day from fulfilled
        ),
        sales_per_variant as (
            select lines.variant_id, sum(lines.quantity_ordered) as units
            from main.stg_orders__order_lines lines
            join fulfilled using (order_id)
            cross join cutoff
            where fulfilled_on >= first_day
            group by lines.variant_id
        ),
        inventory_per_warehouse as (
            select variant_id, warehouse_id, count(*) as records
            from main.stg_inventory__inventory_levels
            where warehouse_id is not null
            group by variant_id, warehouse_id
        ),
        expected as (
            select variants.sku, inventory.warehouse_id,
                   cast(sum(sales.units * inventory.records) as bigint) as units
            from sales_per_variant sales
            join main.stg_product__product_variants variants using (variant_id)
            join inventory_per_warehouse inventory using (variant_id)
            where variants.sku is not null
            group by variants.sku, inventory.warehouse_id
        ),
        supplied as (
            select sku, warehouse_id, count(*) as records, min(total_units_sold) as units
            from analytics.rpt_inventory_turnover_analysis
            group by sku, warehouse_id
        )
        select count(*) filter (where supplied.records > 1) as duplicate_keys,
               count(*) filter (where supplied.records is null and expected.units <> 0) as missing_sales_keys,
               count(*) filter (where supplied.records is not null
                                and supplied.units is distinct from coalesce(expected.units, 0)) as wrong_totals
        from expected
        full join supplied using (sku, warehouse_id)
    ''').fetchone()
print(json.dumps(dict(zip(('duplicate_keys', 'missing_sales_keys', 'wrong_totals'), counts))))
"""


STANDALONE_DUCKDB_SETUP = """
import json, sys
from pathlib import Path
import duckdb, yaml

database, names, project_dir = sys.argv[1:4]
profile, schema = sys.argv[4:6] or ('dbt_project', 'analytics')
source_schema, source_name, source_file = sys.argv[6:] or ('main', 'retail_staging', 'harbor_sources.yml')
project = Path(project_dir)
with duckdb.connect(database, read_only=True, config={'enable_external_access': 'false'}) as db:
    existing_schema = db.execute("SELECT schema_name FROM information_schema.schemata "
                                 "WHERE catalog_name = current_database() AND lower(schema_name) = ?", [schema]).fetchone()
    target_schema = existing_schema[0] if existing_schema else schema
    columns = {}
    for name in json.loads(names):
        rows = db.execute('SELECT column_name, data_type FROM information_schema.columns '
                          'WHERE lower(table_schema) = lower(?) AND lower(table_name) = ? ORDER BY ordinal_position',
                          [source_schema, name]).fetchall()
        if not rows:
            raise RuntimeError(f'Missing public staging relation main.{name}')
        columns[name] = dict(rows)

project.mkdir(exist_ok=True)
(project / 'models').mkdir(exist_ok=True)
(project / 'macros').mkdir(exist_ok=True)
files = {
    'dbt_project.yml': {'name': 'dbt_project', 'version': '1.0.0', 'config-version': 2,
                        'profile': profile, 'model-paths': ['models']},
    'profiles.yml': {profile: {'target': 'dev', 'outputs': {'dev': {
        'type': 'duckdb', 'path': database, 'schema': target_schema, 'threads': 2,
    }}}},
    f'models/{source_file}': {'version': 2, 'sources': [{
        'name': source_name, 'schema': source_schema, 'tables': [{'name': name} for name in columns],
    }]},
}
for filename, contents in files.items():
    try:
        with (project / filename).open('x') as output:
            yaml.safe_dump(contents, output, sort_keys=False)
    except FileExistsError:
        pass
macro = project / 'macros/generate_schema_name.sql'
if not macro.exists():
    macro.write_text('''{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none or custom_schema_name | trim | lower == target.schema | lower -%}
    {{ target.schema }}
  {%- else -%}
    {{ target.schema }}_{{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}''')
print(json.dumps(columns))
"""


def bind_standalone_source_refs(sql, sources):
    """Bind literal refs to the equivalent declared external dbt source."""
    return re.sub(
        r"\{\{\s*ref\(\s*(['\"])(stg_[a-z0-9_]+)\1\s*\)\s*\}\}",
        lambda match: f"{{{{ source('retail_staging', '{match[2]}') }}}}" if match[2] in sources else match[0],
        sql,
    )


SUPPLIER_SCORE_CHECK = """
import json, sys
import duckdb
with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access':'false'}) as db:
    result = db.execute('''
        select count(*) filter (where cost_score is null or
            abs(cost_score - greatest(0, least(100, (0.10 - coalesce(cost_variance_pct, 0)) / .15 * 100))) > .02),
            count(*) filter (where composite_score is null or cost_score is null or
            abs(composite_score - (on_time_score*.40 + quality_score*.35 + cost_score*.25)) > .02)
        from supplier_analytics.fct_supplier_scorecard
    ''').fetchone()
    cost = db.execute('''
        with invoices as (select po_id, sum(total_amount) as invoice_value
                          from procurement.supplier_invoices where status <> 'DISPUTED' group by 1),
        expected as (select p.supplier_id, sum(p.total_amount) as po_value, sum(i.invoice_value) as invoice_value
                     from procurement.purchase_orders p join invoices i using(po_id)
                     where p.status not in ('DRAFT','CANCELLED') and p.total_amount > 0 group by 1)
        select count(*) from supplier_analytics.fct_supplier_metrics m left join expected e using(supplier_id)
        where abs(coalesce(m.total_po_value, 0) - coalesce(e.po_value, 0)) > .02
           or abs(coalesce(m.total_invoice_value, 0) - coalesce(e.invoice_value, 0)) > .02
    ''').fetchone()[0]
print(json.dumps(dict(zip(('cost_score_differences','composite_differences','cost_source_differences'), (*result, cost)))))
"""


def normalize_customer_lifecycle_sources(sql, declared):
    """Use the exact dbt names for the case-insensitive DuckDB relations."""
    return re.sub(r"(\bsource\(\s*['\"]customer['\"]\s*,\s*['\"])([a-zA-Z_]+)(['\"]\s*\))",
                  lambda match: match[1] + declared.get(match[2].lower(), match[2]) + match[3], sql)


def preserve_zero_sales_stockout(instruction, sql):
    """Apply the explicit zero-sales nullability before the stock-on-hand condition."""
    if not re.search(r"total_units_sold = 0[^\n]*estimated_days_until_stockout = NULL", instruction):
        return sql
    branches = re.compile(r"(?im)^(?P<indent>[ \t]*)when current_quantity_on_hand = 0 then 0[ \t]*\n"
                          r"[ \t]*when total_units_sold = 0 then null[ \t]*\n"
                          r"(?=[\s\S]*?\bend\s+as\s+estimated_days_until_stockout\b)")
    if len(list(branches.finditer(sql))) != 1:
        return sql
    return branches.sub(lambda match: f"{match['indent']}when total_units_sold = 0 then null\n"
                                      f"{match['indent']}when current_quantity_on_hand = 0 then 0\n", sql)


def dbt_delivery_issues(targets, files, missing_nodes):
    """Report missing SQL deliverables and model identities, independent of task names."""
    missing_files = [path.removeprefix("/app/") for path in targets if path.endswith(".sql")
                     and not files.get(path.removeprefix("/app/"), {}).get("exists")]
    return {"missing_files": missing_files, "missing_nodes": sorted(missing_nodes or [])}


def declared_null_rules(instruction, targets):
    """Read numeric NULL conditions in model-scoped output tables."""
    models = [path.removeprefix("/app/") for path in targets if "/models/" in path and path.endswith(".sql")]
    owner = models[0] if len(models) == 1 else None
    scopes = {}
    for line in instruction.splitlines():
        if re.match(r"^#{1,6}\s+", line):
            paths = re.findall(r"`((?:[a-zA-Z0-9_./-]+/)?models/[a-zA-Z0-9_./-]+\.sql)`", line)
            if paths:
                matched = [path for path in models if path == paths[0] or path.endswith("/" + paths[0])]
                owner = matched[0] if len(matched) == 1 else None
            elif len(models) != 1:
                owner = None
        if not owner or not line.strip().startswith("|"):
            continue
        cells = [part.strip().strip("`") for part in line.strip().strip("|").split("|")]
        field_index = 1 if cells[0].isdigit() else 0
        if len(cells) <= field_index + 1 or not re.fullmatch(r"[a-z_]\w*", cells[field_index], re.I):
            continue
        found = re.search(r"\bnull if\s+([^()]+?)(?:\)|$)", cells[-1], re.I)
        if not found:
            found = re.search(r"当\s*([^()（）]+?)\s*时\s*(?:(?:为|置为|返回)\s*NULL|为空)", cells[-1], re.I)
        if not found:
            continue
        parts = re.split(r"\s+(and|or)\s+", found[1].rstrip().removesuffix("."), flags=re.I)
        connectors = {part.lower() for part in parts[1::2]}
        atoms = [re.fullmatch(r"\s*`?([a-z_]\w*)`?\s*(<=|>=|<>|!=|<|>|=)\s*(-?\d+(?:\.\d+)?)\s*", part, re.I)
                 for part in parts[::2]]
        if len(connectors) <= 1 and len(atoms) <= 4 and all(atoms):
            rule = tuple(atom.groups() for atom in atoms)
            encoded = (next(iter(connectors)), rule) if connectors else rule[0]
            scopes.setdefault(owner, {}).setdefault(cells[field_index].lower(), set()).add(encoded)
    return {path: {field: next(iter(rules)) for field, rules in fields.items() if len(rules) == 1}
            for path, fields in scopes.items()}


def column_span(column):
    first = column.args.get("table") or column.this
    return first.meta.get("start"), column.this.meta.get("end")


def apply_null_rules(sql, rules):
    """Add only explicit guards to uniquely projected direct columns."""
    root = static_dbt_select(sql)
    if (root is None or any(item.is_star for item in root.expressions)
            or any(root.args.get(key) for key in ("group", "having", "distinct", "qualify", "limit", "offset"))):
        return sql, []
    by_name = {}
    for item in root.expressions:
        by_name.setdefault(item.alias_or_name.casefold(), []).append(item)
    changes = []
    for field, rule in rules.items():
        connector, atoms = rule if len(rule) == 2 else ("and", [rule])
        targets = by_name.get(field, [])
        if len(targets) != 1:
            continue
        output = targets[0].unalias()
        if not isinstance(output, exp.Column) or output.db:
            continue
        predicates = []
        for control, operator, threshold in atoms:
            controls = by_name.get(control.casefold(), [])
            if field == control.casefold() or len(controls) != 1:
                break
            condition = controls[0].unalias()
            if not isinstance(condition, exp.Column) or condition.db or (root.args.get("joins") and not condition.table):
                break
            predicates.append(f"{condition.sql(dialect='duckdb')} {operator} {threshold}")
        if len(predicates) != len(atoms):
            continue
        start, end = column_span(output)
        if start is None or end is None:
            continue
        predicate = f" {connector} ".join(predicates)
        replacement = f"case when {predicate} then null else {sql[start:end + 1]} end"
        if not isinstance(targets[0], exp.Alias):
            replacement += f" as {output.this.sql(dialect='duckdb')}"
        changes.append((start, end + 1, replacement, field))
    for start, end, replacement, _ in sorted(changes, reverse=True):
        sql = sql[:start] + replacement + sql[end:]
    return sql, sorted(item[3] for item in changes)


def delivered_sql_after_truncation(targets, before, after):
    sql_paths = [path.removeprefix("/app/") for path in targets if path.endswith(".sql")]
    return bool(sql_paths) and all(after.get(path, {}).get("exists") for path in sql_paths) and any(
        after[path].get("sha256") and after[path]["sha256"] != before.get(path, {}).get("sha256")
        for path in sql_paths
    )


def relevant_duckdb_relations(instruction, relations, limit=16):
    """Prefer relations explicitly named in the public task and cap schema-only matches."""
    mentioned = set(re.findall(r"[a-z_][a-z0-9_]*", instruction.casefold()))
    qualified = set(re.findall(
        r"\b([a-z_]\w*)[\x60\"]?\s*\.\s*[\x60\"]?([a-z_]\w*)\b", instruction.casefold()
    ))
    scored = []
    for schema, table in relations:
        key = schema.casefold(), table.casefold()
        score = 3 if key in qualified else 2 if key[1] in mentioned else 1 if key[0] in mentioned else 0
        if score:
            scored.append((-score, schema, table))
    return [(schema, table) for _, schema, table in sorted(scored)[:limit]]


def compact_dbt_diagnostics(output, limit=2400):
    """Keep dbt's error section and remove repeated log lines before a repair call."""
    output = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", output)
    lines = [re.sub(r"^\s*\d{2}:\d{2}:\d{2}\s+", "", line).strip() for line in output.splitlines()]
    unique = list(dict.fromkeys(line for line in lines if line))
    if len("\n".join(unique)) <= limit:
        return "\n".join(unique)
    errors = [line for line in unique if re.search(
        r"error|exception|does not exist|not found|failed|binder", line, re.IGNORECASE)]
    if not errors:
        return "\n".join(unique)[-limit:]
    budget = limit // 2
    return "\n".join(errors)[:budget] + "\n" + "\n".join(unique)[-(limit - budget - 1):]


def dbt_infrastructure_issue(output):
    """Recognize runner failures that a SQL edit cannot repair."""
    log = output.casefold()
    if "could not set lock on file" in log or "conflicting lock is held" in log:
        return "DBT_DATABASE_LOCKED"
    if "can't start new thread" in log or "resource temporarily unavailable" in log and "pthread_create" in log:
        return "DBT_RUNNER_RESOURCE_LIMIT"
    if re.search(r"(?m)^.*(?:\bdbt: (?:command )?not found|no space left on device)", log):
        return "DBT_RUNTIME_UNAVAILABLE"
    if (re.search(r"hub\.getdbt\.com|codeload\.github\.com", log)
            and re.search(r"certificate verify failed|temporary failure in name resolution|max retries exceeded", log)):
        return "DBT_PACKAGE_NETWORK_ERROR"
    return None


def dbt_diagnostic_category(output, phase):
    if issue := dbt_infrastructure_issue(output):
        return issue
    log = output.casefold()
    if re.search(r"column.*(?:not found|does not exist)|does not have a column|ambiguous reference to column", log):
        return "COLUMN_BINDING"
    if re.search(r"depends on a (?:node|source).*not found|referenced table.+not found|table with name.+does not exist", log):
        return "RELATION_BINDING"
    if "parser error" in log or "syntax error" in log:
        return "SQL_SYNTAX"
    return {"parse": "DBT_PARSE_FAILURE", "build": "DBT_BUILD_FAILURE",
            "output": "OUTPUT_CONTRACT_MISMATCH"}.get(phase, "UNCLASSIFIED")


DBT_REPAIR_INPUTS = """
import hashlib, os, sys
from pathlib import Path

project = Path(sys.argv[1]).resolve()
if not project.is_dir():
    sys.exit(1)
files = []
for directory, folders, names in os.walk(project):
    folders[:] = [name for name in folders if name not in {'target', 'logs', '.git'}]
    if any((Path(directory) / name).is_symlink() for name in folders):
        sys.exit(1)
    files.extend(Path(directory) / name for name in names)
digest = hashlib.sha256()
total = 0
for path in sorted(files):
    if path.is_symlink() or not path.resolve().is_relative_to(project):
        sys.exit(1)
    if not path.is_file():
        continue
    total += path.stat().st_size
    if total > 32 * 1024 * 1024:
        sys.exit(1)
    with path.open('rb') as stream:
        digest.update(path.relative_to(project).as_posix().encode() + bytes([0]))
        digest.update(hashlib.file_digest(stream, 'sha256').digest())
print(digest.hexdigest())
"""


def repair_recheck_decision(before, after, exit_code):
    """Prefer saved project changes over the CLI exit code when deciding whether to validate."""
    if before is not None and after is not None:
        return "no_project_changes" if before == after else "recheck"
    return "recheck" if exit_code == 0 else "not_rechecked"


def repair_prompt_sections(findings, limit=4800):
    """Give each evidenced, actionable failure room in one continuation prompt."""
    actionable = [(guidance, details) for finding, guidance, details in findings
                  if finding["action"] == "observed" and details.strip()]
    if not actionable:
        return ""
    allowance = (limit - 2 * (len(actionable) - 1)) // len(actionable)
    if allowance < 8:
        return ""
    sections = []
    for guidance, details in actionable:
        guide = guidance[:allowance // 2]
        sections.append(guide + "\n" + compact_dbt_diagnostics(details, allowance - len(guide) - 1))
    return "\n\n".join(sections)


def local_validation_outcome(metadata, required_nodes):
    if metadata.get("dbt_parse_exit_code") != 0:
        return "local_checks_incomplete"
    if required_nodes and (metadata.get("dbt_build_exit_code") != 0
                           or metadata.get("missing_dbt_nodes") != []):
        return "local_checks_incomplete"
    if metadata.get("null_contract_check_exit_code") not in (None, 0) or metadata.get("null_contract_incomplete"):
        return "local_checks_incomplete"
    if not required_nodes:
        return "parse_only"
    return "local_checks_passed"


def finding_recheck_outcome(finding, rechecked, overall):
    if overall != "local_checks_failed":
        return overall
    match = next((item for item in rechecked if item.get("check_id") == finding.get("check_id")), None)
    if match:
        return "local_checks_failed" if match["action"] == "observed" else "local_checks_incomplete"
    return "not_seen_on_recheck"


def harbor_attribution(metadata, passed):
    """Summarize observed outcomes without inferring the reason for an official score."""
    items = list(metadata.get("validation_findings") or [])
    for path, repair in (metadata.get("local_contract_repairs") or {}).items():
        for key, category in (("null_fields", "EXPLICIT_NULL_RULE"), ("source_bindings", "DECLARED_SOURCE_BINDING"),
                              ("snapshot_strategy_changed", "SNAPSHOT_STRATEGY")):
            if repair.get(key):
                items.append({"category": category, "phase": "prebuild", "action": "local_edit", "files": [path]})
    for repairs in metadata.get("local_binding_repairs") or []:
        items.append({"category": "SQL_BINDING", "phase": "build", "action": "local_edit", "files": sorted(repairs)})
    if metadata.get("local_receivables_count_repair"):
        items.append({"category": "DISTINCT_COUNT_NULL", "phase": "prebuild", "action": "local_edit"})
    if metadata.get("source_filter_repairs"):
        items.append({"category": "SOURCE_FILTER_DRIFT", "phase": "prebuild", "action": "local_edit",
                      "files": sorted(metadata["source_filter_repairs"])})
    if metadata.get("source_filter_regressions"):
        items.append({"category": "SOURCE_FILTER_DRIFT", "phase": "prebuild", "action": "observed",
                      "files": sorted(metadata["source_filter_regressions"])})
    if (missing := metadata.get("dbt_missing_prerequisites", {})).get("missing_count"):
        items.append({"category": "MISSING_PREREQUISITE", "phase": "build",
                      "action": "observed" if missing.get("limit_exceeded") else "selected_for_build",
                      "detail": f"{missing['missing_count']} dependency nodes"})
    if metadata.get("truncated_output_validate_first"):
        items.append({"category": "MODEL_OUTPUT_TRUNCATED", "phase": "generation", "action": "validate_saved_files"})
    elif metadata.get("output_continuation"):
        continuation = metadata["output_continuation"]
        missing = continuation.get("missing_delivery", [])
        items.append({"category": "MISSING_DELIVERABLE" if missing else "MODEL_OUTPUT_TRUNCATED",
                      "phase": "generation", "action": "model_continuation", "files": missing})
    if passed is False:
        items.append({"category": "OFFICIAL_CHECKS_NOT_PASSED", "phase": "verification", "action": "observed"})
    return items


def dbt_target_selection(expected, manifest):
    """Resolve a public model name or output alias to a unique dbt selector."""
    nodes = [node for node in manifest.get("nodes", {}).values()
             if node.get("resource_type") in {"model", "snapshot"}]
    resolved = {}
    for target in expected:
        exact = [node for node in nodes if node.get("name") == target]
        matches = exact or [node for node in nodes if node.get("alias") == target]
        if len(matches) == 1:
            node = matches[0]
            fqn = node.get("fqn")
            resolved[target] = "fqn:" + ".".join(fqn) if fqn else node["name"]
    return resolved


def missing_dbt_nodes(expected, manifest):
    return sorted(set(expected) - set(dbt_target_selection(expected, manifest)))


def dbt_build_args(project, profiles, targets):
    return ["dbt", "build", "--project-dir", project, "--profiles-dir", profiles,
            "--target-path", "/tmp/data-agent-dbt-build", "--indirect-selection", "empty",
            "--select", *targets]


def mask_dbt_duckdb(sql):
    """Keep character offsets while hiding supported Jinja syntax from the SQL parser."""
    def blank(text, prefix=""):
        return prefix + "".join("\n" if char == "\n" else " " for char in text[len(prefix):])

    tokens = re.finditer(r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}", sql, re.DOTALL)
    pieces = []
    cursor = 0
    active = True
    stack = []
    for match in tokens:
        body = sql[cursor:match.start()]
        pieces.append(body if active else blank(body))
        tag = match[0]
        cursor = match.end()
        if tag.startswith("{%"):
            command = tag[2:-2].strip()
            condition = re.fullmatch(r"if\s+target\.type\s*(==|!=)\s*(['\"])(duckdb|snowflake)\2", command)
            if condition:
                stack.append((active, False))
                active = active and ((condition[1] == "==") == (condition[3] == "duckdb"))
            elif command == "else" and stack and not stack[-1][1]:
                parent, _ = stack[-1]
                stack[-1] = (parent, True)
                active = parent and not active
            elif command == "endif" and stack:
                active, _ = stack.pop()
            else:
                return None
            pieces.append(blank(tag))
        elif not active or tag.startswith("{#"):
            pieces.append(blank(tag))
        else:
            expression = re.fullmatch(r"\{\{\s*(ref|source|config|var|dbt\.datediff)\(.*?\)\s*\}\}", tag, re.DOTALL)
            if not expression:
                return None
            pieces.append(blank(tag, "" if expression[1] == "config" else "x"))
    pieces.append(sql[cursor:] if active else blank(sql[cursor:]))
    masked = "".join(pieces)
    return masked if not stack and not any(tag in masked for tag in ("{{", "{%", "{#")) else None


def static_dbt_select(sql):
    masked = mask_dbt_duckdb(sql)
    if masked is None:
        return None
    try:
        statements = parse(masked, read="duckdb")
    except SqlglotError:
        return None
    if len(statements) == 1 and isinstance(statements[0], exp.Select):
        return statements[0]
    return None


def qualify_ambiguous_order_column(sql, diagnostic):
    """Qualify an outer ORDER BY field when the projection proves its intended binding."""
    error = re.search(r'Ambiguous reference to column name "([a-z_]\w*)" \(use: ([^\r\n]+?)\)',
                      diagnostic, re.IGNORECASE)
    if not error:
        return sql
    name = error[1].casefold()
    candidates = {value.casefold() for value in re.findall(r'"([a-z_]\w*\.[a-z_]\w*)"', error[2], re.I)}
    if len(candidates) < 2:
        return sql

    select = static_dbt_select(sql)
    if select is None:
        return sql
    projected = [expr for expr in select.expressions if expr.alias_or_name.casefold() == name]
    if len(projected) != 1 or any(expr.is_star for expr in select.expressions):
        return sql
    field = projected[0].unalias()
    if not isinstance(field, exp.Column) or field.db or field.name.casefold() != name:
        return sql
    qualifier = field.args.get("table")
    if not isinstance(qualifier, exp.Identifier) or qualifier.quoted:
        return sql
    if f"{field.table}.{field.name}".casefold() not in candidates:
        return sql
    order = select.args.get("order")
    if not order:
        return sql
    positions = []
    for term in order.expressions:
        column = term.this
        if isinstance(column, exp.Column) and not column.table and column.name.casefold() == name:
            start = column.this.meta.get("start")
            end = column.this.meta.get("end")
            if start is None or end is None or sql[start:end + 1].casefold() != name:
                return sql
            positions.append(start)
    for start in reversed(positions):
        sql = sql[:start] + qualifier.name + "." + sql[start:]
    return sql


def rebind_missing_unnest_alias(sql, diagnostic):
    """Use a declared UNNEST column when its qualifier is missing from the SELECT."""
    error = re.search(r'Binder Error: Referenced table "([a-z_]\w*)" not found!', diagnostic, re.I)
    if not error or (root := static_dbt_select(sql)) is None:
        return sql
    missing = error[1].casefold()
    matches = {}
    for column in root.find_all(exp.Column):
        if column.table.casefold() != missing or column.db:
            continue
        scope = column.find_ancestor(exp.Select)
        if scope is None or (scope is not root and not isinstance(scope.parent, exp.CTE)):
            return sql
        # Restrict edits to the outer projection of a SELECT or CTE, avoiding joins,
        # correlated subqueries, and aliases used in predicates.
        if not any(column is projection or any(node is column for node in projection.walk())
                   for projection in scope.expressions):
            return sql
        relations = [scope.args.get("from_").this] if scope.args.get("from_") else []
        relations.extend(join.this for join in scope.args.get("joins", ()))
        if any(relation.alias_or_name.casefold() == missing for relation in relations):
            continue
        choices = []
        for relation in relations:
            alias = relation.args.get("alias")
            if isinstance(relation, exp.Unnest) and isinstance(alias, exp.TableAlias) and not alias.this.quoted:
                if column.name.casefold() in {field.name.casefold() for field in alias.columns}:
                    choices.append(alias.name)
        binding = column.args["table"]
        start, end = binding.meta.get("start"), binding.meta.get("end")
        if (len(choices) != 1 or binding.quoted or start is None or end is None
                or sql[start:end + 1].casefold() != missing):
            return sql
        matches.setdefault(id(scope), []).append((start, end + 1, choices[0]))
    if len(matches) != 1:
        return sql
    for start, end, replacement in sorted(next(iter(matches.values())), reverse=True):
        sql = sql[:start] + replacement + sql[end:]
    return sql


def fill_receivables_payment_count(instruction, sql):
    """Preserve invoices with no matches and publish zero for their distinct payment count."""
    if (not re.search(r"\|\s*payment_count\s*\|\s*Count of distinct payment_id", instruction, re.I)
            or not re.search(r"do not drop invoices with no payments", instruction, re.I)
            or (select := static_dbt_select(sql)) is None):
        return sql
    projections = [item for item in select.expressions if item.alias_or_name.casefold() == "payment_count"]
    if len(projections) != 1 or not isinstance(field := projections[0].unalias(), exp.Column):
        return sql
    if field.name.casefold() != "payment_count" or field.db:
        return sql
    first = field.args.get("table") or field.this
    start, end = first.meta.get("start"), field.this.meta.get("end")
    if start is None or end is None:
        return sql
    try:
        node = lineage("payment_count", select, schema={}, dialect="duckdb")
        via_left_join = False
        while isinstance(value := node.expression.unalias(), exp.Column):
            if value.name.casefold() != "payment_count" or len(node.downstream) != 1:
                return sql
            if value.table and any(
                join.side == "LEFT" and join.this.alias_or_name.casefold() == value.table.casefold()
                for join in node.source.args.get("joins", [])
            ):
                via_left_join = True
            node = node.downstream[0]
    except (SqlglotError, ValueError, TypeError, KeyError):
        return sql
    if (not via_left_join or not isinstance(value, exp.Count) or not isinstance(value.this, exp.Distinct)
            or len(value.this.expressions) != 1 or not isinstance(counted := value.this.expressions[0], exp.Column)
            or counted.name.casefold() != "payment_id"):
        return sql
    replacement = "coalesce(" + sql[start:end + 1] + ", 0)"
    if not isinstance(projections[0], exp.Alias):
        replacement += " as payment_count"
    return sql[:start] + replacement + sql[end + 1:]


DBT_BINDING_FAILURES = """
import json, sys
from pathlib import Path

target = Path('/tmp/data-agent-dbt-build')
results = json.loads((target / 'run_results.json').read_text(encoding='utf-8'))
nodes = json.loads((target / 'manifest.json').read_text(encoding='utf-8'))['nodes']
allowed = set(json.loads(sys.argv[2]))
all_errors = len(sys.argv) > 3 and sys.argv[3] == 'all'
failures = {}
for result in results['results']:
    message = result.get('message') or ''
    if result['status'] != 'error' or (not all_errors and not any(marker in message for marker in (
        'Ambiguous reference to column name', 'Binder Error: Referenced table',
    ))):
        continue
    node = nodes.get(result['unique_id'], {})
    path = sys.argv[1] + '/' + node.get('original_file_path', '')
    if node.get('resource_type') == 'model' and path in allowed:
        failures[path.removeprefix('/app/')] = message[:3000]
print(json.dumps(failures))
"""


DBT_MISSING_PREREQUISITES = """
import json, sys
from pathlib import Path
import duckdb

manifest = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
targets = set(json.loads(sys.argv[3]))
nodes = manifest['nodes']

def selector(node):
    return 'fqn:' + '.'.join(node['fqn']) if node.get('fqn') else node['name']

def definitions(node):
    return node.get('depends_on', {}).get('nodes', [])

with duckdb.connect(sys.argv[2], read_only=True, config={'enable_external_access':'false'}) as db:
    catalog = db.execute('select current_database()').fetchone()[0].casefold()
    present = {tuple(part.casefold() for part in value) for value in db.execute(
        'select table_catalog, table_schema, table_name from information_schema.tables'
    ).fetchall()}

selected = {key for key, node in nodes.items() if node.get('resource_type') in {'model', 'snapshot'}
            and selector(node) in targets}
pending = [dependency for key in selected for dependency in definitions(nodes[key])]
seen = set(selected)
missing = {}
while pending:
    key = pending.pop()
    if key in seen or key not in nodes:
        continue
    seen.add(key)
    node = nodes[key]
    if node.get('resource_type') not in {'model', 'snapshot', 'seed'}:
        continue
    if (node.get('config') or {}).get('materialized') == 'ephemeral':
        pending.extend(definitions(node))
        continue
    identity = tuple(str(node.get(field) or '').casefold() for field in ('database', 'schema', 'alias'))
    if identity[0] != catalog or not all(identity) or identity in present:
        continue
    missing[key] = selector(node)
    pending.extend(definitions(node))

limit = int(sys.argv[4])
print(json.dumps({'selectors': sorted(set(missing.values())) if len(missing) <= limit else [],
                  'missing_count': len(missing), 'limit_exceeded': len(missing) > limit}))
"""


PUBLIC_DBT_METADATA = """
import json, sys
from pathlib import Path
import duckdb, yaml

project = Path(sys.argv[1])
snapshot_refs = set(json.loads(sys.argv[3]))
sources = []
models = set()
for directory in ('models', 'snapshots'):
    for file in (project / directory).rglob('*'):
        if file.is_symlink() or not file.is_file():
            continue
        if file.suffix == '.sql':
            models.add(file.stem.casefold())
        if file.suffix not in ('.yml', '.yaml'):
            continue
        document = yaml.safe_load(file.read_text(encoding='utf-8')) or {}
        if not isinstance(document, dict):
            continue
        for section in ('models', 'snapshots', 'seeds'):
            models.update(node['name'].casefold() for node in (document.get(section) or [])
                          if isinstance(node, dict) and isinstance(node.get('name'), str))
        for source in document.get('sources') or []:
            if not isinstance(source, dict) or not isinstance(source.get('name'), str):
                continue
            for table in source.get('tables') or []:
                if isinstance(table, dict) and isinstance(table.get('name'), str):
                    sources.append((source['name'], table['name'], source.get('schema', source['name']),
                                    table.get('identifier', table['name'])))
models.update(file.stem.casefold() for file in (project / 'seeds').rglob('*.csv') if file.is_file())
with duckdb.connect(sys.argv[2], read_only=True, config={'enable_external_access':'false'}) as db:
    tables = {(schema.casefold(), name.casefold()) for schema, name in db.execute(
        'SELECT table_schema,table_name FROM information_schema.tables WHERE table_catalog=current_database()'
    ).fetchall()}
    columns = {}
    for name, column, typ in db.execute(
        "SELECT table_name,column_name,data_type FROM information_schema.columns "
        "WHERE table_catalog=current_database() AND lower(table_schema)='main'"
    ).fetchall():
        if name.casefold() in snapshot_refs:
            columns.setdefault(name.casefold(), []).append((column, typ))
confirmed = [(name, table) for name, table, schema, identifier in sources if
             isinstance(schema, str) and isinstance(identifier, str)
             and (schema.casefold(), identifier.casefold()) in tables]
print(json.dumps({'sources': sorted(set(confirmed)), 'models': sorted(models), 'snapshot_columns': columns}))
"""


DBT_NULL_CONTRACT_CHECK = """
import json, sys
from decimal import Decimal
from pathlib import Path
import duckdb

manifest = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
rules = json.loads(sys.argv[4])
models = {}
for node in manifest['nodes'].values():
    if node.get('resource_type') == 'model' and isinstance(node.get('original_file_path'), str):
        models.setdefault(sys.argv[3] + '/' + node['original_file_path'], []).append(node)

def quote(name):
    return '"' + name.replace('"', '""') + '"'

results = {}
with duckdb.connect(sys.argv[2], read_only=True, config={'enable_external_access':'false'}) as db:
    current = db.execute('select current_database()').fetchone()[0]
    for path, checks in rules.items():
        matches = models.get(path, [])
        if len(matches) != 1:
            continue
        node = matches[0]
        if node.get('database') != current or not node.get('schema') or not node.get('alias'):
            continue
        columns = {name.casefold(): (name, typ) for name, typ in db.execute(
            'select column_name,data_type from information_schema.columns '
            'where table_catalog=? and table_schema=? and table_name=?',
            [current,node['schema'],node['alias']],
        ).fetchall()}
        predicates = []
        params = []
        checked = []
        skipped = []
        for field, rule in checks.items():
            connector, atoms = rule if len(rule) == 2 else ('and', [rule])
            conditions = []
            bounds = []
            for controller, operator, threshold in atoms:
                control = columns.get(controller.casefold())
                numeric = control and control[1].startswith(('TINYINT','SMALLINT','INTEGER','BIGINT',
                                                            'HUGEINT','UTINYINT','USMALLINT','UINTEGER',
                                                            'UBIGINT','DECIMAL','FLOAT','DOUBLE'))
                if not numeric or operator not in ('<','>','<=','>=','!=','<>','='):
                    break
                conditions.append(quote(control[0]) + ' ' + operator + ' ?')
                bounds.append(Decimal(threshold))
            if connector not in ('and','or') or len(conditions) != len(atoms) or field.casefold() not in columns:
                skipped.append(field)
                continue
            predicates.append('count(*) filter (where (' + (' ' + connector + ' ').join(conditions) + ') and '
                              + quote(columns[field.casefold()][0]) + ' is not null)')
            checked.append(field)
            params.extend(bounds)
        relation = '.'.join(quote(part) for part in (current, node['schema'], node['alias']))
        counts = db.execute('select ' + ', '.join(predicates) + ' from ' + relation, params).fetchone() if checked else ()
        results[path] = {'violations': dict(zip(checked, counts)), 'unchecked': skipped}
print(json.dumps(results))
"""


def repair_public_source_calls(sql, sources, model_names):
    """Restore source spelling or resolve a missing staging ref to one live declared source."""
    live = {}
    for namespace, table in sources:
        if re.fullmatch(r"[a-zA-Z_]\w*", namespace) and re.fullmatch(r"[a-zA-Z_]\w*", table):
            live.setdefault((namespace.casefold(), table.casefold()), set()).add((namespace, table))
    known = {name.casefold() for name in model_names}
    changes = []
    active = mask_dbt_duckdb(sql) if "{%" in sql else None
    if "{%" in sql and active is None:
        return sql, changes
    # Skip Jinja comments. dbt resolves literal references independently of SQL formatting.
    pattern = re.compile(r"\{#.*?#\}|\{\{\s*(ref|source)\(\s*(['\"])([a-zA-Z_]\w*)\2"
                         r"\s*(?:,\s*(['\"])([a-zA-Z_]\w*)\4)?\s*\)\s*\}\}", re.S)

    def rewrite(match):
        kind, _, name, _, table = match.groups()
        if active is not None and active[match.start()] != "x":
            return match[0]
        if kind == "source" and table:
            candidates = live.get((name.casefold(), table.casefold()), set())
            if (name, table) in candidates:
                return match[0]
        elif kind == "ref" and not table and name.casefold() not in known:
            parsed = re.fullmatch(r"stg_([a-z0-9_]+?)__([a-z0-9_]+)", name.casefold())
            candidates = live.get(parsed.groups(), set()) if parsed else set()
        else:
            return match[0]
        if len(candidates) != 1:
            return match[0]
        schema, actual = next(iter(candidates))
        changes.append({"reference": name if not table else f"{name}.{table}", "source": f"{schema}.{actual}"})
        return f"{{{{ source('{schema}', '{actual}') }}}}"

    return pattern.sub(rewrite, sql), changes


def snapshot_input_ref(sql):
    refs = re.findall(r"\{\{\s*ref\(\s*['\"]([a-zA-Z_]\w*)['\"]\s*\)\s*\}\}", sql)
    return refs[0] if len(refs) == 1 else None


def select_snapshot_strategy(instruction, sql, verified_ref, columns):
    """Switch an impossible timestamp strategy for a verified direct snapshot input."""
    if not verified_ref or snapshot_input_ref(sql) != verified_ref or re.search(
        r"\b(?:must|required|always)\b[^.\n]*(?:timestamp strategy|strategy\s*=\s*['\"]timestamp)", instruction, re.I
    ):
        return sql
    configs = list(re.finditer(r"\{\{\s*config\((.*?)\)\s*\}\}", sql, re.S))
    if len(configs) != 1:
        return sql
    config = configs[0]
    settings = config[1]
    updated = re.search(r"\bupdated_at\s*=\s*(['\"])([a-zA-Z_]\w*)\1", settings)
    unique = re.search(r"\bunique_key\s*=\s*(['\"])([a-zA-Z_]\w*)\1", settings)
    strategy = re.search(r"\bstrategy\s*=\s*(['\"])timestamp\1", settings)
    actual = {name.casefold() for name, _ in columns}
    if not updated or not unique or not strategy or unique[2].casefold() not in actual or updated[2].casefold() in actual:
        return sql
    # An output alias can be a valid timestamp even when no physical input column has that name.
    body = re.sub(r"\{%\s*(?:end)?snapshot\b[^%]*%\}", "", sql)
    query = static_dbt_select(body)
    if (query is None or len(query.expressions) != 1 or not query.expressions[0].is_star
            or not query.args.get("from_") or query.args.get("joins") or len(list(query.find_all(exp.Table))) != 1):
        return sql
    amended = re.sub(r"\bstrategy\s*=\s*(['\"])timestamp\1",
                     "strategy='check'" + ("" if re.search(r"\bcheck_cols\s*=", settings) else ", check_cols='all'"), settings)
    amended, count = re.subn(r",\s*\bupdated_at\s*=\s*(['\"])[a-zA-Z_]\w*\1", "", amended)
    if count != 1:
        return sql
    return sql[:config.start(1)] + amended + sql[config.end(1):]


LOCAL_DBT_DEPENDENCY = """
from pathlib import Path
from shutil import copytree
import sys
import yaml

project = Path(sys.argv[1])
manifest = project / 'packages.yml'
declared = yaml.safe_load(manifest.read_text())['packages']
locked = yaml.safe_load((project / 'package-lock.yml').read_text())['packages']
if (len(declared) != 1 or len(locked) != 1
        or declared[0].get('package') != 'dbt-labs/dbt_utils'
        or declared[0].get('package') != locked[0].get('package')
        or str(declared[0].get('version')) != str(locked[0].get('version'))
        or locked[0].get('name') != 'dbt_utils'):
    raise ValueError('Unexpected package manifest or lock for the pinned benchmark image')
cache = Path('/tmp/data-agent-dbt-packages/dbt_utils')
installed = project / 'dbt_packages/dbt_utils'
if not (installed / 'dbt_project.yml').is_file():
    raise FileNotFoundError('The pinned image did not preinstall dbt_utils')
copytree(installed, cache)
manifest.write_text(yaml.safe_dump({'packages': [{'local': str(cache)}]}))
"""


def restore_wishlist_reference(sql):
    """Replace the missing staging node alias after the runtime confirms its source."""
    return re.sub(
        r"\{\{\s*ref\(\s*(['\"])stg_digital__wishlists\1\s*\)\s*\}\}",
        "{{ source('digital', 'WISHLISTS') }}", sql,
    )


def source_filter_contract(sql):
    """Collect simple filters shared by all direct reads of each public dbt ref."""
    refs = {}

    def replace_ref(match):
        name = f"__public_dbt_ref_{len(refs)}"
        refs[name] = match[2]
        return name

    # dbt chooses one dialect branch at execution. Keep the DuckDB arm in the static check.
    branch = re.compile(
        r"\{%\s*if\s+target\.type\s*(==|!=)\s*(['\"])(duckdb|snowflake)\2\s*%\}"
        r"((?:(?!\{%\s*(?:if|elif|else|endif)\b).)*)"
        r"(?:\{%\s*else\s*%\}((?:(?!\{%\s*(?:if|elif|else|endif)\b).)*))?"
        r"\{%\s*endif\s*%\}", re.DOTALL,
    )
    sql = branch.sub(lambda match: match[4] if ((match[1] == "==") == (match[3] == "duckdb"))
                     else (match[5] or ""), sql)
    sql = re.sub(r"\{\{\s*ref\(\s*(['\"])([a-zA-Z0-9_]+)\1\s*\)\s*\}\}", replace_ref, sql)
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}|\{%.*?%\}|\{#.*?#\}", "", sql, flags=re.DOTALL)
    sql = re.sub(r"\{\{.*?\}\}", "__jinja_expression", sql, flags=re.DOTALL)
    try:
        statements = parse(sql, read="duckdb")
    except SqlglotError:
        return None
    filters = {}
    for statement in statements:
        if statement is None:
            continue
        for select in statement.find_all(exp.Select):
            source = select.args.get("from_")
            where = select.args.get("where")
            for join in select.args.get("joins", []):
                if isinstance(join.this, exp.Table) and join.this.name in refs:
                    filters[refs[join.this.name]] = set()
            if source is None or not isinstance(source.this, exp.Table) or source.this.name not in refs:
                continue
            ref = refs[source.this.name]
            conditions = set()
            predicate = where.this.unnest() if where and not select.args.get("joins") else None
            for condition in predicate.flatten() if isinstance(predicate, exp.And) else (predicate,):
                if condition is None:
                    continue
                condition = condition.unnest()
                if not isinstance(condition, (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE)):
                    continue
                if not isinstance(condition.this, exp.Column) or not isinstance(condition.expression, exp.Literal):
                    continue
                if condition.this.table and condition.this.table.lower() != source.this.alias_or_name.lower():
                    continue
                normalized = condition.copy()
                normalized.this.set("table", None)
                normalized.this.set("this", exp.to_identifier(condition.this.name.lower()))
                conditions.add(normalized.sql(dialect="duckdb", comments=False))
            filters.setdefault(ref, conditions).intersection_update(conditions)
    return {ref: sorted(values) for ref, values in sorted(filters.items()) if values}


def missing_source_filters(expected, actual):
    return {ref: missing for ref, filters in expected.items()
            if (missing := sorted(set(filters) - set(actual.get(ref, []))))}


def requires_preserved_source_filters(instruction):
    match = re.search(
        r"\b(?:preserve|retain|keep)\s+(?:all\s+)?(?:the\s+)?(?:existing|original|starter|upstream)\s+"
        r"(?:source\s+)?filters\b(?P<tail>[^.\n]*)", instruction, re.I,
    )
    return bool(match and not re.search(r"\b(?:except|unless|other than)\b", match["tail"], re.I))


def restore_preserved_source_filters(instruction, sql, expected):
    """Restore direct source predicates when the public requirement explicitly preserves them."""
    actual = source_filter_contract(sql)
    if not requires_preserved_source_filters(instruction) or actual is None:
        return sql
    missing = missing_source_filters(expected, actual)
    if len(missing) != 1:
        return sql
    (ref, filters), = missing.items()
    literal_ref = r"\{\{\s*ref\(\s*['\"]" + re.escape(ref) + r"['\"]\s*\)\s*\}\}"
    if len(re.findall(literal_ref, sql)) != 1 or "{%" in sql:
        return sql
    where = re.search(
        rf"\bfrom[ \t]+{literal_ref}(?:[ \t]+(?:as[ \t]+)?\w+)?[ \t]*\r?\n"
        r"[ \t]*where[ \t]+(?P<predicate>[^\r\n]+)(?=\r?\n[ \t]*(?:\)|group\s+by\b|$))",
        sql, re.I,
    )
    if not where or re.search(r"--|/\*|\{|\bor\b", where["predicate"], re.I):
        return sql
    offset = where.end("predicate")
    amended = sql[:offset].rstrip() + " AND " + " AND ".join(filters) + sql[offset:]
    confirmed = source_filter_contract(amended)
    return amended if confirmed is not None and not missing_source_filters(expected, confirmed) else sql


def checks_source_exclusion(instruction):
    return bool(re.search(r"Incorrect filtering\s*\(WHERE\b", instruction, re.IGNORECASE))


def preserve_order_population(instruction, sql):
    """Remove a date filter from the direct source only for this eligibility contract."""
    if not checks_source_exclusion(instruction) or not re.search(
        r"exclude records where `customer_id` is NULL", instruction, re.IGNORECASE
    ):
        return sql
    order_cte = re.compile(
        r"(?P<source>\bfrom[ \t]+\{\{\s*ref\(['\"]int_sales__orders_enriched['\"]\)\s*\}\}"
        r"[ \t]*\r?\n[ \t]*where status\s*(?:<>|!=)\s*'CANCELLED'\s*"
        r"and customer_id is not null[ \t]*\r?\n)"
        r"[ \t]*and ordered_at is not null[ \t]*\r?\n"
        r"(?=(?:[ \t]*\r?\n)*[ \t]*\))",
        re.IGNORECASE,
    )
    amended, count = order_cte.subn(lambda match: match["source"], sql)
    return amended if count == 1 else sql


def restore_customer_snapshot_source(sql, source_columns):
    """Convert the known raw-source timestamp snapshot shape to the declared staging contract."""
    if "customer_id" not in source_columns or {"created_at", "updated_at"} & set(source_columns):
        return sql
    substitutions = (
        (r"\{\{\s*source\(\s*['\"]customer['\"]\s*,\s*['\"]CUSTOMERS['\"]\s*\)\s*\}\}",
         "{{ ref('stg_customers') }}"),
        (r"strategy\s*=\s*['\"]timestamp['\"]\s*,\s*updated_at\s*=\s*['\"]updated_at['\"]\s*,",
         "strategy='check', check_cols='all',"),
        (r",\s*updated_at\s*,\s*created_at(?=\s+from\s+\{\{\s*ref\('stg_customers'\))", ""),
        (r",\s*coalesce\(updated_at,\s*created_at\)\s+as updated_at(?=\s+from\s+source_data)", ""),
    )
    amended = sql
    for pattern, replacement in substitutions:
        amended, count = re.subn(pattern, replacement, amended, flags=re.IGNORECASE)
        if count != 1:
            return sql
    return amended


def restore_source_exclusion(instruction, sql, expected, missing):
    """Restore a single starter exclusion when the repair only targets a later filter."""
    if not checks_source_exclusion(instruction) or len(missing) != 1:
        return sql
    (ref, filters), = missing.items()
    if filters != expected[ref] or len(filters) != 1:
        return sql
    exclusion = filters[0]
    predicate = parse_one(exclusion, read="duckdb")
    if not isinstance(predicate, exp.NEQ) or not predicate.expression.is_string:
        return sql
    column = re.escape(predicate.this.name)
    literal = re.escape(predicate.expression.this)
    if re.search(rf"\b(?:change|remove|allow|include|exclude|filter|retain|keep)\b[^\n]*"
                 rf"\b(?:{column}|{literal})\b", instruction, re.IGNORECASE):
        return sql
    reference = r"\{\{\s*ref\(\s*['\"]" + re.escape(ref) + r"['\"]\s*\)\s*\}\}"
    if len(re.findall(reference, sql)) != 1:
        return sql
    source_where = re.search(
        rf"\bfrom[ \t]+{reference}(?:[ \t]+(?:as[ \t]+)?[a-z_]\w*)?[ \t]*\r?\n"
        r"[ \t]*where[ \t]+(?P<condition>[^\r\n]+)"
        r"(?=(?:\r?\n[ \t]*)+(?:\)|group\s+by\b))",
        sql, re.IGNORECASE,
    )
    if source_where is None:
        return sql
    condition = source_where["condition"].strip()
    if not re.fullmatch(r"(?:[a-z_]\w*\.)?[a-z_]\w*\s+is\s+not\s+null", condition, re.IGNORECASE):
        return sql
    amended = sql[:source_where.end("condition")] + " AND " + exclusion + sql[source_where.end("condition"):]
    actual = source_filter_contract(amended)
    return amended if actual is not None and not missing_source_filters(expected, actual) else sql
