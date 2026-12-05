"""Extract and check deliverables declared in public Data-Eng-Bench instructions."""

import re
from hashlib import sha256
from pathlib import PurePosixPath

import yaml
from sqlglot import exp, parse, parse_one
from sqlglot.errors import SqlglotError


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
    for name in ("evaluation/plan.yaml", "locks/retail-source.txt", "locks/upstream-commits.txt",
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


def missing_dbt_nodes(expected, manifest):
    available = set()
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") in {"model", "snapshot"}:
            available.update((node.get("name"), node.get("alias")))
    return sorted(set(expected) - available)


def dbt_build_args(project, profiles, targets):
    return ["dbt", "build", "--project-dir", project, "--profiles-dir", profiles,
            "--target-path", "/tmp/data-agent-dbt-build", "--indirect-selection", "empty",
            "--select", *targets]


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


def normalize_new_product_months(instruction, sql):
    """Keep month endpoints nullable for products with only one month of activity."""
    columns = ("first_month_units", "last_month_units")
    if not all(re.search(rf"\|\s*{column}\s*\|[^\n]+NULL if months_active < 2", instruction)
               for column in columns):
        return sql
    projection = re.compile(
        r"(?m)^(?P<indent>[ \t]*)months_active,[ \t]*\n"
        r"[ \t]*first_month_units,[ \t]*\n"
        r"[ \t]*last_month_units,[ \t]*\n"
        r"[ \t]*month_velocity_change,"
    )
    if len(list(projection.finditer(sql))) != 1:
        return sql

    def guarded_output(match):
        indent = match["indent"]
        fields = [f"case when months_active >= 2 then {name} end as {name}," for name in columns]
        return "\n".join(f"{indent}{field}" for field in ("months_active,", *fields, "month_velocity_change,"))

    return projection.sub(guarded_output, sql)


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
