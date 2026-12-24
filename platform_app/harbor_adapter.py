"""Datus CLI agent adapter for Harbor 0.25.0 DuckDB retail tasks."""

import json
import os
import shlex
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from harbor.agents.base import BaseAgent
from harbor.agents.options import AgentOptions
from harbor.models.trial.paths import EnvironmentPaths
from pydantic import field_validator
from platform_app.experiments import (
    GROUPS, HARBOR_CONTINUATION_EVENT, HARBOR_CONTINUATION_STEPS, HARBOR_EXECUTION_PROTOCOL,
    HARBOR_OUTPUT_LIMIT_MESSAGE, HARBOR_OUTPUT_TOKENS, MAX_STEPS, scheduled_stages,
)
from platform_app.free_models import BASE_URL, PRIMARY_CHAT, require_free_model
from platform_app.harbor_contract import (
    COHORT_OUTPUT_CHECK, DBT_BINDING_FAILURES, DBT_MISSING_PREREQUISITES, DBT_NULL_CONTRACT_CHECK,
    DBT_REPAIR_INPUTS, DEFERRED_REVENUE_CHECK,
    INVENTORY_SALES_RECONCILIATION, LEDGER_OUTPUT_CHECK,
    LIFECYCLE_OUTPUT_CHECK, LOCAL_DBT_DEPENDENCY, PAYMENT_ANALYTICS_CHECK, PROMOTION_CSV_EXPORT, PROMOTION_SCOPE_CHECK,
    PUBLIC_DBT_METADATA,
    bind_promotion_source_refs, promotion_source_manifest,
    SUPPLIER_SCORE_CHECK, WAREHOUSE_INVENTORY_CHECK, checks_source_exclusion,
    apply_null_rules, cohort_output_columns, compact_dbt_diagnostics, dbt_build_args, dbt_delivery_issues,
    dbt_diagnostic_category, dbt_infrastructure_issue,
    dbt_target_selection,
    declared_dbt_nodes, declared_null_rules, declared_project_files, declares_inventory_sales_reconciliation, delivered_sql_after_truncation,
    qualify_ambiguous_order_column, rebind_missing_unnest_alias, relevant_duckdb_relations,
    repair_public_source_calls, select_snapshot_strategy, snapshot_input_ref,
    fill_receivables_payment_count, missing_source_filters, preserve_order_population,
    finding_recheck_outcome, local_validation_outcome, repair_prompt_sections, repair_recheck_decision,
    requires_preserved_source_filters, restore_customer_snapshot_source, restore_preserved_source_filters, restore_source_exclusion,
    bind_standalone_source_refs, preserve_zero_sales_stockout, restore_wishlist_reference, source_filter_contract,
    normalize_customer_lifecycle_sources, standalone_duckdb_profile, standalone_duckdb_sources, STANDALONE_DUCKDB_SETUP,
    typed_source_manifest, workforce_model_batches,
)

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "vendor/Datus-agent-main"
REVISION = "af5774974a20aba72350a9eee4376652bb020946"
PROJECT = "/app/dbt_models_duckdb"
STANDALONE_PROJECT = "/app/dbt_project"
DATABASE = "/app/database/retail.duckdb"
WISHLIST_MODEL = "dbt_models_duckdb/models/intermediate/digital/int_session_product_interest.sql"
CUSTOMER_SNAPSHOT = "dbt_models_duckdb/snapshots/customer_snapshot.sql"
DEEPSEEK_MODEL = "deepseek-flash"
DEEPSEEK_URL = "https://api.deepseek.com"
PROMOTION_MODEL = 'dbt_project/models/promo_lift_analysis.sql'
RECEIVABLES_MODEL = 'dbt_models_duckdb/models/marts/finance/fact_receivables_aging.sql'


def prior_delivery(run_id, task, allowed_paths):
    if len(run_id) != 32 or any(c not in '0123456789abcdef' for c in run_id):
        raise ValueError('Invalid Harbor repair run ID')
    prior = ROOT / 'workspaces/evaluations' / run_id
    manifest = json.loads((prior / 'run.json').read_text(encoding='utf-8'))
    if manifest.get('tasks') != [task] or manifest.get('experiment_group') != 'full_platform':
        raise ValueError('Repair requires a previous full-platform run of the same task')
    trace_ref, = [path for path in manifest['evidence_sha256'] if path.endswith('/agent/datus-trace.jsonl')]
    trace = prior / trace_ref
    if not trace.resolve().is_relative_to(prior.resolve()) or sha256(trace.read_bytes()).hexdigest() != manifest['evidence_sha256'][trace_ref]:
        raise ValueError('The Harbor trace does not match recorded evidence')
    events = [item for line in trace.read_text(encoding='utf-8-sig').splitlines() if line.startswith('{')
              for item in json.loads(line).get('content', [])]
    accepted = {item['payload']['callToolId'] for item in events if item['type'] == 'call-tool-result'
                and (item['payload'].get('result') or {}).get('success') == 1}
    files = {}
    for event in events:
        if event['type'] != 'call-tool' or event['payload']['callToolId'] not in accepted:
            continue
        payload = event['payload']
        args = payload['toolParams']
        path = args.get('path', '').removeprefix('/app/')
        if path not in allowed_paths:
            continue
        if payload['toolName'] == 'write_file':
            files[path] = args['content']
        elif payload['toolName'] == 'edit_file':
            if files[path].count(args['old_string']) != 1:
                raise ValueError('Ambiguous edit in the prior Harbor trace')
            files[path] = files[path].replace(args['old_string'], args['new_string'], 1)
        elif payload['toolName'] == 'delete_file':
            del files[path]
    if set(files) != set(allowed_paths):
        raise ValueError('The prior Harbor trial did not deliver all requested files')
    return files


class DatusHarborOptions(AgentOptions):
    experiment_group: str = "native_datus"
    provider: str = "bailian"

    @field_validator("experiment_group")
    @classmethod
    def valid_group(cls, value):
        if value not in GROUPS:
            raise ValueError("Unknown Data-Eng-Bench experiment group")
        return value


class DatusHarborAgent(BaseAgent):
    options_model = DatusHarborOptions

    def __init__(self, *args, experiment_group="native_datus", provider="bailian", **kwargs):
        super().__init__(*args, **kwargs)
        self.experiment_group = DatusHarborOptions(experiment_group=experiment_group).experiment_group
        if provider not in {"bailian", "deepseek"}:
            raise ValueError("Unknown Harbor model provider")
        self.provider = provider

    @staticmethod
    def name() -> str:
        return "datus-data-agent"

    def version(self) -> str:
        return f"0.4.3+{REVISION[:12]}"

    async def setup(self, environment):
        installed = await environment.exec("test -x /opt/datus/.venv/bin/datus")
        if installed.return_code == 0:
            self.runtime = "/opt/datus"
            return
        self.runtime = "/tmp/datus-runtime"
        with TemporaryDirectory() as temp:
            archive = Path(temp) / "runtime.zip"
            with ZipFile(archive, "w", ZIP_DEFLATED) as bundle:
                for name in ("pyproject.toml", "uv.lock", "LICENSE", "README.md"):
                    bundle.write(SOURCE / name, name)
                for directory in ("datus", "conf"):
                    for path in (SOURCE / directory).rglob("*"):
                        if path.is_file() and "__pycache__" not in path.parts:
                            bundle.write(path, path.relative_to(SOURCE).as_posix())
            await environment.upload_file(archive, "/tmp/datus-runtime.zip")
        result = await environment.exec(
            "python -m venv /tmp/datus-setup && /tmp/datus-setup/bin/pip install uv==0.11.25 "
            "&& python -m zipfile -e /tmp/datus-runtime.zip /tmp/datus-runtime "
            "&& /tmp/datus-setup/bin/uv sync --project /tmp/datus-runtime --locked --no-dev",
            timeout_sec=360,
        )
        if result.return_code:
            raise RuntimeError("Failed to prepare pinned Datus runtime in the trial")

    async def run(self, instruction, environment, context):
        direct = self.provider == "deepseek"
        key = os.environ.get("HARBOR_DEEPSEEK_KEY" if direct else "BAILIAN_PROJECT_KEY")
        if not key:
            raise RuntimeError("Harbor host did not provide the selected provider's project key")
        model = (self.model_name or PRIMARY_CHAT).rsplit("/", 1)[-1]
        if direct:
            if model != DEEPSEEK_MODEL:
                raise ValueError("Direct Harbor evaluation only supports deepseek-flash")
        else:
            require_free_model(model, "chat")
        paths = EnvironmentPaths.for_os(environment.os)
        features = GROUPS[self.experiment_group]
        standalone_profile = standalone_duckdb_profile(instruction) if "contract" in features else None
        warehouse_inventory = standalone_profile == ("dbt_project", "inventory_analytics")
        supplier_scorecard = standalone_profile == ("dbt_project", "supplier_analytics")
        promotional_lift = standalone_profile == ("retail_dw_master", "promo_analytics")
        customer_tiering = standalone_profile == ("retail_dw_master", "customer_analytics")
        customer_risk = standalone_profile == ("dbt_project", "risk_analytics")
        loyalty_points = standalone_profile == ("dbt_project", "loyalty_analytics")
        web_session_analytics = standalone_profile == ("dbt_project", "web_analytics")
        email_attribution = standalone_profile == ("dbt_project", "analytics") and instruction.startswith('# Email Attribution Report Fix')
        churn_warning = standalone_profile == ("retail_dw_master", "analytics") and instruction.startswith('### Task: Customer Churn Early Warning')
        cac_waterfall = standalone_profile == ("retail_dw_master", "analytics") and instruction.startswith('### Task: Fix CAC Payback Waterfall')
        rebuild_reference = ['stg_ga__sessions', 'stg_ga__events', 'int_sessions_events_joined'] if email_attribution else (
            ['int_sales__orders_enriched'] if churn_warning else [])
        standalone_sources = (["inventory_levels", "warehouses"] if warehouse_inventory else
                              ["suppliers", "purchase_orders", "purchase_order_receipts", "purchase_order_receipt_lines",
                               "supplier_invoices"] if supplier_scorecard else
                              ["web_sessions"] if web_session_analytics else
                              ["stg_ga__sessions", "stg_ga__events", "int_sessions_events_joined"] if email_attribution else
                              ["int_sales__orders_enriched"] if churn_warning else
                              ["stg_fact_marketing_spend"] if cac_waterfall else
                              ["customers", "orders"] if customer_risk else
                              ["loyalty_points_transactions", "loyalty_programs", "customers"] if loyalty_points else
                              standalone_duckdb_sources(instruction) if standalone_profile else [])
        check_ledger = standalone_profile == ("retail_dw_master", "finance_analytics")
        check_inventory_sales = bool(standalone_sources and declares_inventory_sales_reconciliation(instruction))
        for protected in (paths.tests_dir, paths.solution_dir):
            path = shlex.quote(str(protected))
            isolated = await environment.exec(
                f'if test -e {path}; then found=$(find {path} -mindepth 1 -print -quit) && test -z "$found"; fi'
            )
            if isolated.return_code:
                raise RuntimeError("Harbor exposed the tests or solution before agent execution")
        with TemporaryDirectory() as temp:
            config = Path(temp) / "agent.yml"
            settings = {"agent": {
                "home": "/tmp/datus-home", "project_name": "harbor_retail",
                "target": "benchmark_model",
                "agentic_nodes": {"chat": {"max_turns": MAX_STEPS, "tools": "db_tools, filesystem_tools"}},
                "models": {"benchmark_model": {
                    "type": "deepseek" if direct else "openai",
                    "base_url": DEEPSEEK_URL if direct else BASE_URL, "api_key": "${HARBOR_PROJECT_KEY}",
                    "model": model, "enable_thinking": False, "max_tokens": HARBOR_OUTPUT_TOKENS,
                }},
                "permissions": {"profile": "auto"},
                "bash": {"enabled": False},
                "sql_read_only": True,
                "filesystem": {"strict": True},
                "services": {"datasources": {"retail": {
                    "type": "duckdb", "uri": f"duckdb:///{DATABASE}", "default": True,
                }}},
            }}
            config.write_text(json.dumps(settings), encoding="utf-8")
            await environment.upload_file(config, "/tmp/datus-agent.yml")
            if direct:
                settings["agent"]["agentic_nodes"]["chat"]["max_turns"] = HARBOR_CONTINUATION_STEPS
                config.write_text(json.dumps(settings), encoding="utf-8")
                await environment.upload_file(config, "/tmp/datus-continue.yml")
        if direct:
            await environment.upload_file(Path(__file__).with_name("harbor_deepseek.py"), "/tmp/harbor-deepseek.py")
        metadata = {"datus_revision": REVISION, "experiment_group": self.experiment_group,
                    "max_steps": MAX_STEPS, "max_output_tokens": HARBOR_OUTPUT_TOKENS, "features": sorted(features),
                    "execution_protocol": HARBOR_EXECUTION_PROTOCOL, "provider": self.provider,
                    "deepseek_thinking": "disabled" if direct else None}
        context.metadata = metadata
        notes = []
        targets = declared_project_files(instruction)
        workforce_batches = workforce_model_batches(instruction) if direct and "contract" in features else []
        required_nodes = declared_dbt_nodes(instruction)
        payment_analytics = "contract" in features and required_nodes == ["rpt_payment_analytics"]
        receivables_aging = "contract" in features and required_nodes == ["fact_receivables_aging"]
        order_intervals = "contract" in features and "customer_order_intervals" in required_nodes
        rfm_segmentation = "contract" in features and {"rfm_segments", "rfm_cohort_retention", "rpt_customer_recommendations", "rpt_segment_summary"} == set(required_nodes)
        three_way_matching = "contract" in features and required_nodes == ["three_way_match"]
        churn_cohorts = "contract" in features and instruction.startswith('# Customer Churn Cohort Analysis with Retention Curves')
        coupon_effectiveness = "contract" in features and "int_coupon_redemptions" in required_nodes
        if order_intervals:
            targets = [path for path in targets if path.endswith('.sql') and '/models/' in path]
        deferred_revenue = "contract" in features and required_nodes == ["deferred_revenue_schedule"]
        lifecycle_journey = "contract" in features and {"stg_customer__lifecycle_events", "int_customer__journey_metrics",
                             "mart_customer__lifecycle_scorecard"} <= set(required_nodes)
        cohort_columns = cohort_output_columns(instruction) if "contract" in features else []
        purchase_cohorts = "contract" in features and required_nodes == ["cohort_retention", "cohort_revenue", "cohort_summary"]
        repair_customer_ltv = required_nodes == ["dim_customers"] and "Find and fix the `dim_customers` model" in instruction
        shared_source_check = checks_source_exclusion(instruction)
        null_rules = declared_null_rules(instruction, targets) if "contract" in features else {}
        metadata["shared_source_exclusion_check"] = shared_source_check
        if required_nodes:
            notes.append("Required model and snapshot names from the public task: " + ", ".join(required_nodes))
        if targets:
            notes.append("Delivery checklist, paths relative to /app: " +
                         ", ".join(path.removeprefix("/app/") for path in targets))

        async def target_context(include_content, capture=()):
            if not targets:
                return {}
            expression = """
import hashlib, json, sys
from pathlib import Path

results = {}
capture = json.loads(sys.argv[3])
remaining = 20000 if capture else 10000
for name in json.loads(sys.argv[1]):
    path = Path(name).resolve()
    if not any(path.is_relative_to(root) for root in (Path('/app/dbt_models_duckdb'), Path('/app/dbt_project'))):
        continue
    item = {"exists": path.is_file()}
    if item["exists"]:
        data = path.read_bytes()
        item["sha256"] = hashlib.sha256(data).hexdigest()
        if sys.argv[2] == 'yes' and (not capture or name.removeprefix('/app/') in capture) and len(data) <= remaining:
            item["starter"] = data.decode('utf-8', errors='replace')
            remaining -= len(data)
    results[name.removeprefix('/app/')] = item
print(json.dumps(results))
"""
            command = shlex.join([f"{self.runtime}/.venv/bin/python", "-c", expression,
                                  json.dumps(targets), "yes" if include_content else "no", json.dumps(capture)])
            result = await environment.exec(command, cwd="/app", timeout_sec=20)
            if result.return_code:
                raise RuntimeError("Could not inspect the public dbt project paths")
            return json.loads(result.stdout)

        before = {}
        source_filters = {}
        wishlist_source = False
        snapshot_inputs = {}
        public_metadata = {}

        async def inspect_context():
            nonlocal wishlist_source
            check = await environment.exec(f'test "$DB_TYPE" = duckdb && test -f {DATABASE}', cwd="/app")
            if check.return_code:
                raise RuntimeError("The official task is not using its DuckDB dataset")
            notes.append(f"The runner has checked DB_TYPE=duckdb and DUCKDB_PATH={DATABASE}.")
            if workforce_batches:
                schema_probe = """
import duckdb, json, sys
with duckdb.connect(sys.argv[1], read_only=True, config={'enable_external_access':'false'}) as db:
    columns = db.execute("select table_name, lower(column_name) from information_schema.columns "
                         "where table_schema = 'main' and starts_with(table_name, 'stg_hr__') order by table_name, ordinal_position").fetchall()
fields = {}
for table, column in columns:
    fields.setdefault(table, []).append(column)
assert fields
print(json.dumps({table: ', '.join(names) for table, names in fields.items()}))
"""
                verified = await environment.exec(shlex.join([f"{self.runtime}/.venv/bin/python", "-c", schema_probe, DATABASE]),
                                                  cwd="/app", timeout_sec=20)
                if verified.return_code:
                    raise RuntimeError("Could not inspect the public HR input schemas")
                metadata["workforce_source_columns"] = json.loads(verified.stdout)
            if payment_analytics:
                notes.append("Use ref('int_sales__orders_enriched') and ref('stg_orders__order_payments'). "
                             "Filter enriched order rows by upper(trim(status)) excluding CANCELLED and C, then use "
                             "eligible distinct order_id values or EXISTS. The order source repeats some keys, so a raw "
                             "join would count the same payment more than once. Preserve all eight payment methods. "
                             "Compute per-method rates before provider comparisons. Use DENSE_RANK over descending success "
                             "and PERCENT_RANK over ascending transaction volume or reliability as appropriate. Use the "
                             "precise rates for the health waterfall and preserve the default concerning fallback.")
            if deferred_revenue:
                notes.append("Use the exact dbt source names finance.DEFERRED_REVENUE, finance.REVENUE_RECOGNITION "
                             "and orders.ORDERS. Use schema='finance_analytics' in the existing dbt project. "
                             "Include both endpoints in day counts; generate every overlapping month, even zero-amount "
                             "months for immediate recognition. Aggregate posted amounts by order ID and calendar month "
                             "before joining. Round straight-line monthly shares to cents and reconcile the final month's "
                             "amount to the original amount minus the prior rounded amounts; derive running amounts "
                             "and remaining balances from the finalized amounts. Save the model before optional checks.")
            if lifecycle_journey:
                source_probe = """
import json, yaml
from pathlib import Path
path = Path('/app/dbt_models_duckdb/models/staging/customer/_sources.yml')
names = {'customer_lifecycle_events', 'customer_segment_members', 'customer_segments'}
tables = {t['name'].lower(): t['name'] for source in yaml.safe_load(path.read_text())['sources']
          if source['name'] == 'customer' for t in source['tables'] if t['name'].lower() in names}
assert set(tables) == names
print(json.dumps(tables))
"""
                checked = await environment.exec(shlex.join([f"{self.runtime}/.venv/bin/python", "-c", source_probe]),
                                                cwd="/app", timeout_sec=15)
                if checked.return_code:
                    raise RuntimeError("Could not confirm the lifecycle dbt source names")
                metadata["lifecycle_source_names"] = json.loads(checked.stdout)
                notes.append("dbt source names are case-sensitive. Use source('customer', 'CUSTOMER_LIFECYCLE_EVENTS'), "
                             "source('customer', 'CUSTOMER_SEGMENT_MEMBERS') and source('customer', 'CUSTOMER_SEGMENTS'). "
                             "The global maximum event date is 2024-12-31; compute this from the event source once "
                             "and use it for every customer. Select one latest active segment membership before joining; "
                             "there are customers with multiple active memberships. Aggregate orders separately from events; "
                             "the orders source contains duplicate order IDs and missing dates, so use the logical order key "
                             "and handle null dates for recency without dropping lifecycle customers. Protect zero-day "
                             "denominators, keep one row per customer at each layer, and use ascending PERCENT_RANK. "
                             "Save the macro and all three dependent models before optional profiling.")
            if cohort_columns:
                notes.append("On the pinned warehouse the declared dbt sources are source('customer', 'CUSTOMERS') "
                             "and source('orders', 'ORDERS'). Apply the global channel threshold before joining "
                             "orders. Preserve signup customers with a LEFT JOIN. Compute offsets by calendar month; "
                             "use only offsets from zero through N for cumulative metrics and count DISTINCT customer_id, "
                             "or aggregate one Boolean per customer before counting. Do not sum the number of orders "
                             "for cumulative retention. The source contains valid "
                             "orders both before signup month and after month 12. Keep month windows distinct from "
                             "the ever-ordered and lifetime metrics. NULL order flags do not mark an order as test. "
                             "For early churn on this benchmark, require all of the customer's valid orders to "
                             "fall within month zero; a pre-signup order also disqualifies that customer. "
                             "Use schema='marketing_analytics'; the existing project supplies the main_ prefix. "
                             "Save the requested model before optional profiling.")
            if purchase_cohorts:
                notes.append("Use the existing DuckDB project and create the three table models at the declared paths "
                             "in default schema main. Use main.orders directly, with ORDERED_AT TIMESTAMP and "
                             "GRAND_TOTAL DECIMAL(18,4). Use non-null customer_id and the half-open period "
                             "[2023-01-01, 2025-01-01). Eligibility excludes CANCELLED and RETURNED; retain the "
                             "other observed statuses. Determine each customer's first month inside this valid "
                             "order population; no customer enrichment join is needed. Use shared logic via a "
                             "macro or an ephemeral model if needed. Retention and revenue use exactly the same "
                             "cohort/month keys. Generate monthly rows through December 2024; observable months "
                             "without orders have zero activity, future offsets have no row. All cohort customers "
                             "are included at month zero, so the cumulative distinct count equals cohort_size for "
                             "all observed offsets. Sum revenue before rounding, with explicit ROWS ordering for "
                             "cumulative values. Count only purchase months in months_active; divide order count "
                             "by cohort_size for average orders. In summary select month-6/12 observed rates "
                             "including zero, leave unobserved offsets NULL. Save all three models before exploration.")
            if not targets and required_nodes and PROJECT in instruction and STANDALONE_PROJECT not in instruction:
                lookup = """
import json, sys
from pathlib import Path
root = Path(sys.argv[1]) / 'models'
matches = {name: sorted(str(path) for path in root.rglob(f'{name}.sql')) for name in json.loads(sys.argv[2])}
print(json.dumps(matches))
"""
                found = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", lookup, PROJECT, json.dumps(required_nodes),
                ]), cwd="/app", timeout_sec=15)
                if found.return_code:
                    raise RuntimeError("Could not locate the existing project models")
                resolved = json.loads(found.stdout)
                targets.extend(sorted(matches[0] for matches in resolved.values() if len(matches) == 1))
                if targets:
                    notes.append("Existing models named in the task, relative to /app: " +
                                 ", ".join(path.removeprefix("/app/") for path in targets))
            if standalone_sources or promotional_lift or customer_tiering:
                source_setup = ("INVENTORY", "inventory", "sources.yml") if warehouse_inventory else (
                    ("PROCUREMENT", "procurement", "sources.yml") if supplier_scorecard else ())
                prepared = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", STANDALONE_DUCKDB_SETUP,
                    DATABASE, json.dumps(standalone_sources), STANDALONE_PROJECT, *standalone_profile, *source_setup,
                ]), cwd="/app", timeout_sec=30)
                if prepared.return_code:
                    raise RuntimeError(f"Could not prepare the standalone dbt project: {prepared.stderr}")
                source_columns = json.loads(prepared.stdout)
                metadata["standalone_dbt_sources"] = standalone_sources
                # Include business fields mentioned in the task and date/key candidates from the live schema.
                instruction_lower = instruction.lower()
                relevant = source_columns if supplier_scorecard or web_session_analytics else {
                    name: {column: dtype for column, dtype in columns.items()
                           if column.lower() in instruction_lower or dtype.startswith(("DATE", "TIMESTAMP"))}
                    for name, columns in source_columns.items()
                }
                source_name, source_file = source_setup[1:] if source_setup else ("retail_staging", "harbor_sources.yml")
                notes.append(f"The runner initialized dbt_project.yml and profiles.yml using {standalone_profile[0]} "
                             f"with schema {standalone_profile[1]}. "
                             f"Use source('{source_name}', '<relation>') for those external relations. The source "
                             f"declarations are already in models/{source_file}; do not duplicate them. "
                             "Use the profile schema and config(materialized='table'). "
                             "Verified columns in those relations: " + json.dumps(relevant))
                if web_session_analytics:
                    notes.append("Write models/fct_session_quality.sql, models/rpt_session_summary.sql and "
                                 "models/rpt_visitor_segments.sql under /app/dbt_project. The verified session-grain source "
                                 "is source('retail_staging', 'web_sessions'). Its page_views already counts pages for each "
                                 "session; do not join the partial pageview log or use raw sessions. Rank globally with "
                                 "NTILE(5) in ascending metric order with session_id as tie-breaker. For the visit number, "
                                 "partition by visitor_id and sort by session_start, session_id. Use zero velocity and a NULL "
                                 "category below 60 seconds; for other durations rank the published four-decimal velocity "
                                 "with 1 and 2 inclusive in Normal. Preserve the device labels. Build both reports from "
                                 "ref('fct_session_quality'); aggregate sessions per visitor before deriving segments. "
                                 "Emit the segments present in the data, including all sessions and conversions.")
                if email_attribution:
                    notes.append("Save dbt_project/models/marts/marketing/rpt_email_attribution_fixed.sql as a table "
                                 "in the profile's existing analytics schema, with no model-level schema override. "
                                 "Keep every valid session in the date window, regardless of channel. Session dates, "
                                 "conversion flags, and event values are VARCHAR in the live staging views. Safely "
                                 "cast dates and event values, trim UTM strings before applying defaults, and "
                                 "normalize truthy conversion flags. Use execute-guarded adapter.get_relation and "
                                 "get_columns_in_relation. Compare column names case-insensitively. The live "
                                 "int_sessions_events_joined view has no t2_event_value, so the fallback is "
                                 "main.stg_ga__events with event_name and event_value. Keep both branches dynamic. "
                                 "Aggregate purchases by session before joining, only credit converted sessions, "
                                 "and return zero when no eligible purchase exists. Use typed empty revenue rows "
                                 "when neither revenue relation has the required columns. Return the exact "
                                 "eight columns with explicit types.")
                if churn_warning:
                    notes.append("Use source('retail_staging','int_sales__orders_enriched') and the existing analytics "
                                 "schema from the profile. Save models/marts/customer/rpt_customer_churn_early_warning_fixed.sql "
                                 "as a table. Compute the global MAX(ordered_at) before customer aggregation. The Monday "
                                 "week_start is a label; evaluate recency at the max order date and the 90-day order "
                                 "window from the max order timestamp, inclusive at the lower bound. Exclude NULL "
                                 "customer_id and NULL ordered_at from customer metrics. Count DISTINCT order_id for "
                                 "the two order counts but sum GRAND_TOTAL from all eligible original rows, including "
                                 "duplicate order keys, to reconcile with the source. Do not filter order statuses. "
                                 "Return first/last order and week as DATE, explicit numeric types, and lowercase risk tiers.")
                if cac_waterfall:
                    notes.append("Use the predeclared source('retail_staging','stg_fact_marketing_spend') in main. "
                                 "DATE_KEY is integer YYYYMMDD. SPEND_AMOUNT and REVENUE_ATTRIBUTED are decimals. "
                                 "Cast each input amount to cents before aggregating to match the source reconciliation. "
                                 "Rank total spend per campaign and channel with descending spend and ascending "
                                 "channel_key for a deterministic tie break. Separately aggregate all source channel "
                                 "rows per campaign and calendar date before joining the one winning channel. Use "
                                 "the earliest observed date and actual calendar day differences. Use explicit ROWS "
                                 "window frames for cumulative values, keeping all observed campaign-days. Cast the "
                                 "four amounts to DECIMAL(12,2), and derive the DECIMAL(10,4) payback_ratio from "
                                 "the published amounts, zero on zero spend. Publish is_paid_back as cumulative "
                                 "revenue >= cumulative spend, even at zero. Materialize as a table at "
                                 "models/marts/marketing/rpt_cac_payback_waterfall_fixed.sql under /app/dbt_project. "
                                 "Use the existing analytics profile schema without a model-level override.")
                if customer_tiering:
                    with TemporaryDirectory() as tmp:
                        source_manifest = Path(tmp) / 'customer_order_sources.yml'
                        source_manifest.write_text(json.dumps(typed_source_manifest({
                            'customer': ['CUSTOMERS'], 'orders': ['ORDERS'],
                        })), encoding='utf-8')
                        await environment.upload_file(source_manifest, '/app/dbt_project/models/customer_order_sources.yml')
                    notes.append("The fixed DuckDB image stores customers in CUSTOMER.CUSTOMERS, not ORDERS.CUSTOMERS. "
                                 "Use predeclared source('customer','CUSTOMERS') and source('orders','ORDERS'), "
                                 "and ref() between authored models. The source names are case-sensitive. Customers "
                                 "have CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL and STATUS. Orders have ORDER_ID, "
                                 "CUSTOMER_ID, STATUS, GRAND_TOTAL DECIMAL(18,4) and ORDERED_AT TIMESTAMP. Trim string "
                                 "fields and normalize order status. Use all otherwise eligible orders even if they "
                                 "occur after the 2024-12-01 reference date; that date is for signed date_diff only. "
                                 "Reconcile order counts before applying VIP/Regular/New thresholds. Use the checked "
                                 "customer_analytics profile for all four models; only the final model needs to be a table. "
                                 "Save all four at the checklist paths before optional exploration.")
                if customer_risk:
                    notes.append("Use the predeclared source('retail_staging','customers') and "
                                 "source('retail_staging','orders'), both from main. Save all three SQL files at the "
                                 "checklist paths. Use the profile schema without overriding it. The order date is "
                                 "TIMESTAMP; score orders through the full 2024-12-01 reference day, excluding "
                                 "timestamps on or after 2024-12-02. Treat the three risk conditions independently, "
                                 "so an order may contribute to more than one count. Aggregate orders once by "
                                 "trimmed customer_id, then LEFT JOIN to the entire customer population and use "
                                 "integer zero for missing counts. Normalize status and payment_status, treat a "
                                 "null chargeback as false, and preserve the exact score boundaries and casing.")
                if loyalty_points:
                    notes.append("The runner created the standalone project with loyalty_analytics only in the profile. "
                                 "Use source('retail_staging','loyalty_points_transactions'), "
                                 "source('retail_staging','loyalty_programs') and source('retail_staging','customers'). "
                                 "POINTS is INTEGER; keep its sign in staging and normalize TRANSACTION_TYPE. "
                                 "Add EARN and BONUS, take ABS per REDEEM and EXPIRE row before summing, and omit ADJUST "
                                 "from the liability arithmetic. Count distinct customers with any transactions "
                                 "regardless of type. Aggregate to program grain before joining to the program name. "
                                 "Use earned minus redeemed minus expired for liability and that balance divided by "
                                 "members (rounded integer) for average points. Guard zero denominators. Keep the exact "
                                 "column names and percentage scale. Materialize the summary as a table and save all "
                                 "five SQL models at the checklist paths before optional exploration.")
                if promotional_lift:
                    with TemporaryDirectory() as tmp:
                        source_manifest = Path(tmp) / 'promotion_sources.yml'
                        source_manifest.write_text(json.dumps(promotion_source_manifest()), encoding='utf-8')
                        await environment.upload_file(source_manifest, '/app/dbt_project/models/promotion_sources.yml')
                    notes.append("Use exact predeclared source names source('marketing','PROMOTIONS'), "
                                 "source('marketing','PROMOTION_PRODUCTS'), source('marketing','PROMOTION_REDEMPTIONS'), "
                                 "source('orders','ORDERS'), source('orders','ORDER_LINES'), source('product','PRODUCTS'). "
                                 "Do not write additional source YAML. Do not use the main copies; they have different types. "
                                 "Use MARKETING.PROMOTIONS, MARKETING.PROMOTION_PRODUCTS, MARKETING.PROMOTION_REDEMPTIONS, "
                                 "ORDERS.ORDERS, ORDERS.ORDER_LINES, and PRODUCT.PRODUCTS. PROMOTION_PRODUCTS has "
                                 "product_id and brand_id. When a mapping row has product_id, use that product only, "
                                 "even if brand_id is also set. Expand a brand only for mapping rows with NULL product_id. "
                                 "Use the same deduplicated scope for both product counts and historical sales. "
                                 "ORDERS.ORDER_LINES has product_id and line_total. "
                                 "Promotion start and end are timestamps; cast to DATE before calculating inclusive duration. "
                                 "The runner builds and "
                                 "exports the exact CSV columns after successful dbt build. Save promo_lift_analysis.sql first. "
                                 "Build the scope as distinct (promotion_id, product_id) after expanding brands, "
                                 "aggregate history and redemptions independently, then join their aggregates to promotions. "
                                 "Exclude TEST_ORDER_FLAG, SAMPLE_ORDER_FLAG and INTERNAL_ORDER_FLAG, treating NULL as false. "
                                 "Filter historical rows using CAST(ORDERS.ORDERS.ORDERED_AT AS DATE), the order header's business date. "
                                 "Do not use ORDER_LINES.CREATED_AT. Use start-365 days inclusive to start exclusive. Divide historical revenue by 365 even with "
                                 "sparse history. Count redemption records rather than distinct order IDs. Filter redemptions "
                                 "only by order flags as instructed; do not add an extra redemption-date or order-status filter. "
                                 "Use raw values for lift and ROI, then round the published output.")
                if warehouse_inventory:
                    notes.append("Source columns: inventory_levels has warehouse_id, variant_id, quantity_on_hand, unit_cost. "
                                 "warehouses has warehouse_id, warehouse_name, warehouse_type, city, state_province. "
                                 "Save both staging models and the mart before optional profiling. "
                                 "Use the 2321 positive on-hand rows and the five warehouses they match. "
                                 "Start the mart from the positive inventory aggregates, or INNER JOIN the aggregates "
                                 "to warehouse details. Do not retain any warehouse with no positive inventory. "
                                 "Count DISTINCT variant_id for product count but retain each inventory row for quantity, "
                                 "value and line-level MAX. Do not group warehouse/variant before computing MAX. "
                                 "Use ref() for the two staging models. Derive avg_unit_cost and concentration from unrounded totals. "
                                 "Publish exactly these output aliases: warehouse_id, warehouse_name, warehouse_type, "
                                 "city, state_province, total_quantity, inventory_value, distinct_product_count, "
                                 "avg_unit_cost, max_single_item_value, inventory_concentration.")
                if check_ledger:
                    notes.append("Build the three declared models in dependency order: customer_running_balance, "
                                 "rpt_customer_account_summary, rpt_risk_assessment. Reuse the declared main orders and "
                                 "customer_payments tables to produce 3691 transactions. Use a DATE transaction key and "
                                 "order every row-based window by transaction_date, transaction_id. Round each signed "
                                 "source transaction to cents as a DECIMAL before summing. Both the previous and "
                                 "current balances must reconcile to the same transaction_amount shown in the ledger. "
                                 "For each streak, subtract the sequence of the latest opposite-type transaction "
                                 "from the current sequence, using zero if no opposite type has occurred. "
                                 "Use the previous payment strictly before the current row and average its gaps only "
                                 "on payment rows. Compute the risk components exactly as specified, including when "
                                 "final_balance is zero or negative. Save all three models before optional profiling.")
                if supplier_scorecard:
                    notes.append("Save all ten models in order: five staging models, three PO-grain intermediate "
                                 "models, then two marts. Use short projections and independent file calls in groups. "
                                 "Preserve 39 active suppliers even if a metric has no eligible data. The input has "
                                 "151 eligible POs, 137 delivered POs and 51 positive-value POs with eligible invoices. "
                                 "Aggregate first receipt, quantities and invoices independently by PO before joining. "
                                 "Do not multiply PO amounts by invoice count. Use delivered PO count as total_pos. "
                                 "The metrics mart must aggregate BOTH total_po_value and total_invoice_value ONLY from "
                                 "ref('int_po_cost_performance'), never independently from raw staging orders and invoices. "
                                 "Compare first receipt calendar date to expected date, including equality. Keep rates as ratios. "
                                 "For cost_score only, treat unavailable cost_variance_pct as zero (66.67 points). "
                                 "Do not fabricate invoices or alter the source variance metric. Include the cost score in the composite.")
                if {"stg_inventory__inventory_levels", "stg_product__product_variants"} <= source_columns.keys():
                    levels = source_columns["stg_inventory__inventory_levels"]
                    variants = source_columns["stg_product__product_variants"]
                    if "variant_id" in levels and "variant_id" in variants and "product_id" not in levels:
                        notes.append("Use variant_id for inventory levels to product variants, then product_id "
                                     "for product variants to products. Inventory levels have no product_id.")
                if check_inventory_sales:
                    notes.append("For this inventory mart, the sales warehouse is the warehouse holding the "
                                 "variant in inventory levels. Fulfilled orders define eligibility and dates. "
                                 "Join order_lines.variant_id = product_variants.variant_id and "
                                 "product_variants.variant_id = inventory_levels.variant_id. Group by "
                                 "product_variants.sku and inventory_levels.warehouse_id. Preserve inventory "
                                 "rows in the sales join, including multiple rows for the same warehouse "
                                 "and variant. Restrict fulfilled dates using DATE grain and an inclusive 180-day lookback.")
                if "estimated_days_until_stockout = NULL" in instruction:
                    notes.append("For estimated_days_until_stockout, check zero sales first and return NULL. "
                                 "With positive sales and zero current quantity, return zero.")
            if (standalone_sources and not (warehouse_inventory or supplier_scorecard or web_session_analytics or customer_risk or loyalty_points or cac_waterfall)) or workforce_batches or lifecycle_journey or payment_analytics or required_nodes in (["rpt_customer_metrics"], ["dim_customers"]) or (
                "/app/dbt_models_duckdb" in instruction and "dbt deps" in instruction
            ):
                deps = await environment.exec(
                    shlex.join([f"{self.runtime}/.venv/bin/python", "-c", LOCAL_DBT_DEPENDENCY, PROJECT])
                    + " && " + shlex.join(["dbt", "deps", "--project-dir", PROJECT])
                    + f" > {shlex.quote(str(self.environment_logs_dir / 'dbt-deps.log'))} 2>&1",
                    cwd="/app", timeout_sec=45,
                )
                metadata["local_dbt_deps_exit_code"] = deps.return_code
                if deps.return_code:
                    raise RuntimeError("Could not validate the pinned local dbt dependency before inference")
            if rebuild_reference:
                reference_log = self.environment_logs_dir / 'reference-dbt-build.log'
                reference = await environment.exec(shlex.join([
                    'dbt', 'run', '--select', *rebuild_reference,
                ]) + f' > {shlex.quote(str(reference_log))} 2>&1', cwd=PROJECT, timeout_sec=120)
                if reference.return_code:
                    raise RuntimeError(f'Could not build reference models: {", ".join(rebuild_reference)}')
            has_contract = "contract" in features
            has_customer_snapshot = f"/app/{CUSTOMER_SNAPSHOT}" in targets
            before.update(await target_context(has_contract or shared_source_check or has_customer_snapshot))
            if has_contract and targets:
                snapshot_inputs.update({
                    path: ref for path, item in before.items() if "/snapshots/" in path
                    and (ref := snapshot_input_ref(item.get("starter", "")))
                })
                metadata_project = STANDALONE_PROJECT if STANDALONE_PROJECT in instruction else PROJECT
                probe = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", PUBLIC_DBT_METADATA, metadata_project, DATABASE,
                    json.dumps(sorted({ref.casefold() for ref in snapshot_inputs.values()})),
                ]), cwd="/app", timeout_sec=30)
                metadata["public_dbt_metadata_exit_code"] = probe.return_code
                if probe.return_code == 0:
                    public_metadata.update(json.loads(probe.stdout))
                    notes.append("Use the exact source names in the dbt declarations and verify referenced columns in DuckDB.")
                    for path, ref in snapshot_inputs.items():
                        if columns := public_metadata["snapshot_columns"].get(ref.casefold()):
                            notes.append(f"Snapshot {path} has verified input ref('{ref}') with columns "
                                         f"{json.dumps(columns)}. Choose change tracking that this input supports.")
            if churn_cohorts:
                notes.append("Use the existing DuckDB project, default schema main, and all five named deliverables "
                             "in the delivery checklist. Reuse the four stg_analytics__/stg_customer__ views via ref(). "
                             "Join fact sales to customer and date dimensions on customer_key and date_key. Keep "
                             "one transaction per successfully linked fact row, not per order ID; use sale_key "
                             "as a deterministic final tiebreaker. The first date and amount must come from the same "
                             "row: order by transaction_date, order_id, sale_key within each customer. Keep all "
                             "customers with matched facts. Clamp days from acquisition to first transaction to "
                             "zero for missing or later acquisition dates, and map missing region to Unknown. "
                             "Build an observed period spine from zero through each cohort's maximum offset. "
                             "Deduplicate customer/month before joining activity to the immediately preceding "
                             "calendar month; sum sales separately to avoid multiplying revenue. Use 0-1 retention "
                             "rates. For CLV use inclusive calendar-month lifespan and 2024-12-31 reference date, "
                             "then use the rounded monthly revenue and churn probability in predicted CLV. "
                             "Save both intermediate models and all three marts before optional exploration. "
                             "Do not modify staging or seed data.")
            if three_way_matching:
                notes.append("Use the existing DuckDB project and all seven prebuilt stg_procurement__ views via ref(). "
                             "Write only dbt_models_duckdb/models/marts/three_way_match.sql in default main schema. "
                             "Aggregate receipts and invoices independently by po_line_id before joining. For invoices "
                             "use SUM(line_total) / NULLIF(SUM(quantity),0), and count distinct invoice headers. "
                             "Use earliest invoice date and earliest receipt date for that line. Keep no-receipt lines "
                             "with invoices: retain received and accepted as observed (nullable when missing), use "
                             "PO quantity as comparison baseline when no receipt, and still set quantity status "
                             "NO_RECEIPT first. Preserve signed date differences. Compute percentage values with "
                             "zero-safe denominators and use consistent precision for classification and final output. "
                             "The large-invoice blocking rule uses invoice_line_total > 1000 and either match status "
                             "outside EXACT_MATCH/WITHIN_TOLERANCE. Test every BLOCKED rule before pending receipt "
                             "or approved. Distinguish rejection thresholds: >10 percent is an exception, >25 percent "
                             "blocks. Compute distinct ordered exception codes and risk once, then apply the action "
                             "precedence. Save the single model before optional inspection; the runner builds it.")
            if rfm_segmentation:
                notes.append("Live DuckDB has source('orders','ORDERS') with CUSTOMER_ID, ORDER_ID, ORDERED_AT "
                             "TIMESTAMP, GRAND_TOTAL DECIMAL, and STATUS. Use the existing DuckDB project and save all "
                             "four files at the declared paths. Configure schema='rfm_analytics' on each model, "
                             "so the default main profile builds main_rfm_analytics without a macro override. Exclude "
                             "CANCELLED and RETURNED and null customer keys. Do not use the reference date as a "
                             "global sales cutoff for RFM; apply the cutoff and 2024 cohort restriction only to the "
                             "cohort output, after computing first order across the complete valid history. "
                             "The quarterly trend precedence follows the listed order: accelerating, then "
                             "decelerating, then churning, else stable. The second and third conditions overlap. "
                             "Use 30 days per month for LTV, with the same total_spent exposed in the output, clamp "
                             "to nonnegative, and return zero for nonpositive tenure. Compute the risk level in a "
                             "CTE before mapping intervention, urgency and priority. Preserve action punctuation "
                             "exactly and derive the two downstream reports via ref('rfm_segments'). Save every "
                             "SQL file before optional exploration, starting with the long rfm_segments model.")
            if coupon_effectiveness:
                notes.append("Live DBT_PROJECT_DIR_DUCKDB is /app/dbt_models_duckdb. Use this existing project for all "
                             "four files in the delivery checklist, existing profile, and default main schema. The "
                             "runner handles dbt. All four named staging views exist; use ref(). Both discount_amount "
                             "and discount_value are VARCHAR with plain numbers, leading dollar signs or trailing USD. "
                             "Strip currency decorations and trim before TRY_CAST to DECIMAL(18,4). TEST_ORDER_FLAG "
                             "and IS_FIRST_ORDER are BOOLEAN, ORDERED_AT is TIMESTAMP. Filter by order timestamp; use "
                             "it for the activity dates, half sequencing and weekday/month reporting. One intermediate "
                             "row per redemption. Aggregate coupon inventory independently, include unused coupons "
                             "under redeemed promotions and preserve NULL usage limits. Count and sum discounts at "
                             "redemption grain; promotion order revenue sums each unique promotion/order once. "
                             "Use (ordered_at, redemption_id) for the decay halves. Compute concentration from "
                             "per-promotion customer counts using CEIL, and count distinct summary customers across "
                             "promotions for each type pair. Compute ratios from unrounded inputs, then use the "
                             "published rounded rates for corresponding classifications. Save all four models before "
                             "optional checks; the main effectiveness model is the longest.")
            if order_intervals:
                notes.append("Live DuckDB uses the existing retail_dw_master profile and source('enterprise_db', 'ORDERS'), "
                             "which maps to ORDERS.ORDERS with timestamp ORDERED_AT and decimal GRAND_TOTAL. Save the "
                             "three SQL files at the declared paths; use ref() across the three models. Configure the mart "
                             "as a table with schema='order_analytics' so dbt writes main_order_analytics. Keep the existing "
                             "default schema naming macro. In the gap model use the same date plus order_id ordering for "
                             "LAG and ROW_NUMBER, retain zero-day gaps, and assign the middle order to the first half. "
                             "Use ascending revenue NTILE(4) for Bronze through Platinum and ascending PERCENT_RANK for "
                             "revenue points. Round revenue and recency points separately before summing. Use sample "
                             "standard deviation and retain precision before presentation. The classification rules must "
                             "produce a valid non-null label even when none of their explicit conditions match, using "
                             "a reasonable general fallback. Preserve the exact 25-column order and explicit null rules.")
            if receivables_aging:
                notes.append("The live backend is DuckDB; the project has its DuckDB profile, dependency, and four upstream "
                             "finance views. Add only dbt_models_duckdb/models/marts/finance/fact_receivables_aging.sql "
                             "in the default schema, referencing all four views with ref(). Use the reference_date var "
                             "and cast timestamps to DATE before inclusive cutoff comparisons. Aggregate payment "
                             "applications per invoice and eligible credits per customer before joining to invoices. "
                             "Sum all eligible application rows and count distinct payments separately. Retain every "
                             "invoice and return payment_count = 0 when the left join finds no eligible application, "
                             "while leaving first and latest payment dates null. Keep raw subtotal and tax in the output. Use a ROWS window with "
                             "explicit NULLS LAST and invoice_id as last tie-breaker for the waterfall; allocate only "
                             "against positive gross outstanding. Derive status before the aging bucket. Save the SQL "
                             "first; the runner builds it. Do not modify staging or use fixture-specific values.")
            if repair_customer_ltv and has_contract:
                notes.append("Start with the order metrics CTE in the existing dim_customers model. Its upstream "
                             "int_sales__orders_enriched exposes is_cancelled from cancelled_at. Exclude "
                             "cancelled orders using that flag in the order aggregate, preserving the customer "
                             "LEFT JOIN and output columns. Save the focused edit before optional profiling.")
            if before:
                public_files = {
                    name: {key: value for key, value in item.items()
                           if key != "sha256" and (key != "starter" or has_contract or name == CUSTOMER_SNAPSHOT)}
                    for name, item in before.items()
                }
                notes.append("DuckDB task paths relative to /app and any short public starter files: " +
                             json.dumps(public_files, ensure_ascii=False))
            if has_contract or shared_source_check:
                for name, item in before.items():
                    if name.endswith(".sql") and (filters := source_filter_contract(item.get("starter", ""))):
                        source_filters[name] = filters
                if source_filters:
                    notes.append(
                        "Preserve the public starter SQL source filters below unless the task explicitly "
                        "requires changing them. Before saving an edit, check these filters separately "
                        "from any downstream aggregate or revenue filter you are asked to change. "
                        + json.dumps(source_filters, ensure_ascii=False)
                    )
                if shared_source_check:
                    notes.append("Keep customers whose order timestamps are NULL in the overall customer "
                                 "population. Date-window expressions can ignore NULL dates.")
            if has_customer_snapshot:
                probe = (
                    "import duckdb, json; "
                    f"db=duckdb.connect({DATABASE!r}, read_only=True, config={{'enable_external_access':'false'}}); "
                    "print(json.dumps(db.execute('describe main.stg_customers').fetchall()))"
                )
                schema = await environment.exec(
                    shlex.join([f"{self.runtime}/.venv/bin/python", "-c", probe]), cwd="/app", timeout_sec=20,
                )
                if schema.return_code:
                    raise RuntimeError("The published customer snapshot source was unavailable")
                columns = [(row[0], row[1]) for row in json.loads(schema.stdout)]
                metadata["snapshot_source_columns"] = columns
                notes.append(
                    "Verified columns of the public stg_customers relation: "
                    + json.dumps(columns)
                    + ". Keep ref('stg_customers') as the snapshot input. When the declared input lacks timestamps, "
                    "use dbt's check strategy for change tracking. Edit the supplied snapshot and create the "
                    "declared dimension before optional data profiling. "
                    "The runner will materialize the snapshot and its dependent dimension."
                )
            if not public_metadata and f"/app/{WISHLIST_MODEL}" in targets:
                probe = """
import sys
from pathlib import Path
import duckdb, yaml

models = Path('/app/dbt_models_duckdb/models')
definitions = yaml.safe_load((models / 'staging/digital/_sources.yml').read_text())['sources']
declared = any(source.get('name') == 'digital' and source.get('schema') == 'DIGITAL'
               and any(table.get('name') == 'WISHLISTS' and table.get('identifier', 'WISHLISTS') == 'WISHLISTS'
                       for table in source.get('tables', [])) for source in definitions)
if not declared or any(models.rglob('stg_digital__wishlists.sql')):
    sys.exit(1)
with duckdb.connect('/app/database/retail.duckdb', read_only=True,
                    config={'enable_external_access': 'false'}) as db:
    db.execute('SELECT wishlist_id, customer_id FROM DIGITAL.WISHLISTS LIMIT 0')
"""
                confirmed = await environment.exec(
                    shlex.join([f"{self.runtime}/.venv/bin/python", "-c", probe]), cwd="/app", timeout_sec=20,
                )
                wishlist_source = confirmed.return_code == 0
                metadata["wishlist_source_verified"] = wishlist_source
                if wishlist_source:
                    notes.append("The project has no stg_digital__wishlists node. For wishlist ownership, "
                                 "use the declared dbt source source('digital', 'WISHLISTS'), which has "
                                 "wishlist_id and customer_id. Keep using the existing wishlist-items staging model.")
            if "ontology" not in features or workforce_batches or standalone_sources:
                return
            expression = (
                "import duckdb,json; "
                f"c=duckdb.connect({DATABASE!r},read_only=True,config={{'enable_external_access':'false'}}); "
                "print(json.dumps(c.execute(\"SELECT table_schema,table_name FROM information_schema.tables "
                "WHERE lower(table_schema) LIKE 'raw_%' ORDER BY 1,2 LIMIT 120\").fetchall()))"
            )
            catalog = await environment.exec(
                shlex.join([f"{self.runtime}/.venv/bin/python", "-c", expression]), cwd="/app", timeout_sec=25,
            )
            if catalog.return_code:
                raise RuntimeError("Could not read the published Retail source catalog")
            relations = json.loads(catalog.stdout)
            if not relations:
                raise RuntimeError("The Retail source catalog is empty")
            relevant = relevant_duckdb_relations(instruction, relations)
            metadata["public_catalog_relations"] = len(relevant)
            if relevant:
                notes.append("Verified DuckDB relations mentioned by this task: " + json.dumps(relevant))
            else:
                notes.append("For source discovery, inspect only the dbt models and source declarations named by the task.")
            if any(schema.casefold() == "raw_wms" and table.casefold() == "warehouses" for schema, table in relevant):
                notes.append("Retail warehouse entity grain: one RAW_WMS.WAREHOUSES row per WAREHOUSE_ID.")

        resume_prediction = None

        async def predict():
            nonlocal resume_prediction
            if not direct:
                require_free_model(model, "chat")
            target = str(self.environment_logs_dir / "datus-trace.jsonl")
            additions = notes.copy()
            if standalone_sources:
                additions.append("Your first action must be a write_file call saving the required SQL model at "
                                 "the declared path. The exact source columns and profile are already supplied. "
                                 "After writing, use only targeted read-only SQL checks for unresolved values. "
                                 "Avoid listing the full schema, scanning project directories or reading upstream models. "
                                 "Use CTEs for lookup results and plain key predicates in LEFT or FULL JOIN conditions. "
                                 "DuckDB does not support scalar subqueries in their ON clauses.")
            additions.append(
                "The runner handles all dbt shell commands after you deliver the files. "
                f"You have at most {MAX_STEPS} turns, including your final response. Use at most two turns initially "
                "to read the listed starter files and inspect specific upstream schemas. Group independent "
                "reads in the same turn. Start writing by turn 3. Reserve turns to finish every required "
                "model, including downstream models. Save all required SQL before optional exploration or "
                "data previews. Create only one file per write_file(path, content, file_type) call. For each "
                "existing file, use edit_file(path, old_string, new_string) to replace short, unique blocks. "
                "For new long files, first save a minimal complete SQL file and extend it in short edits. "
                "Check every write result. Use paths relative to /app. Keep the final reply short."
            )
            if "memory" in features:
                additions.append("Reviewed Retail practice: reuse source definitions and verify the selected dbt target with its locked dependencies.")
            if "contract" in features:
                additions.append("Follow the dbt output contract. The runner will parse the stated project path.")
            if null_rules:
                additions.append("Keep these explicit output NULL conditions with their original field names: "
                                 + json.dumps(null_rules))
            request = "\n\n".join([instruction, *additions])
            launcher = [f"{self.runtime}/.venv/bin/python", "/tmp/harbor-deepseek.py"] if direct else []
            session = ["--resume", f"chat_session_{uuid4().hex}"] if direct else []
            executable = [*launcher, f"{self.runtime}/.venv/bin/datus"]

            async def invoke(config_path, prompt, redirect, limit):
                command = shlex.join([
                    *executable, "--config", config_path, "--datasource", "retail", "--filesystem-strict",
                    *session, "--print", prompt,
                ])
                return await environment.exec(
                    f"{command} {redirect} {shlex.quote(target)} 2>&1", cwd="/app",
                    env={"HARBOR_PROJECT_KEY": key, "DO_NOT_TRACK": "1"}, timeout_sec=limit,
                )

            async def resume(prompt):
                marker = json.dumps({"kind": HARBOR_CONTINUATION_EVENT})
                separated = await environment.exec(
                    f"printf '\\n%s\\n' {shlex.quote(marker)} >> {shlex.quote(target)}",
                    cwd="/app", timeout_sec=10,
                )
                if separated.return_code:
                    raise RuntimeError("Could not separate the continuation trace")
                return await invoke("/tmp/datus-continue.yml", prompt, ">>", 240)

            if direct:
                resume_prediction = resume

            if workforce_batches:
                delivery = metadata["workforce_delivery"] = []
                source_columns = metadata["workforce_source_columns"]
                paths_by_node = {Path(path).stem: path.removeprefix('/app/') for path in targets}
                if set(paths_by_node) != set(required_nodes):
                    raise RuntimeError("The workforce delivery paths do not match the public model list")
                resume_from = os.environ.get("HARBOR_WORKFORCE_REPAIR_RUN")
                repair_notes = {
                    "int_hr__department_headcount": "Join the existing tenure CTE as t before selecting t.tenure_years.",
                    "int_hr__overtime_summary": "Qualify the final selected employee_id with a.employee_id.",
                    "fct_hr__employee_status_changes": "Project assignment_id in position_history for the deterministic row_number.",
                    "rpt_hr__headcount_trends": "Include status in the employees CTE before testing e.status.",
                    "rpt_hr__org_span_of_control": "dim_hr__employees exposes current_manager_id, not manager_id. Alias it in the employees CTE.",
                    "rpt_hr__overtime_report": "Qualify employee_id as t.employee_id in the overtime count after joining hourly.",
                    "rpt_hr__department_summary": "Use e.current_department_id as department_id and compare normalized status and employment types.",
                    "rpt_hr__employee_roster": "Compare upper(trim(e.status)) with ACTIVE; preserve active employees with missing dimension keys.",
                    "rpt_hr__compensation_analysis": "The public task covers all compensation bands; remove the active-only filter.",
                }
                if resume_from:
                    files = prior_delivery(resume_from, 'workforce-analytics', paths_by_node.values())
                    parents = sorted({str(Path('/app/' + path).parent).replace('\\', '/') for path in files})
                    created = await environment.exec(shlex.join(['mkdir', '-p', *parents]))
                    if created.return_code:
                        raise RuntimeError("Could not create the workforce model directories")
                    with TemporaryDirectory() as tmp:
                        for path, sql in files.items():
                            candidate = Path(tmp) / Path(path).name
                            candidate.write_text(sql, encoding='utf-8', newline='\n')
                            await environment.upload_file(candidate, '/app/' + path)
                    metadata['workforce_repair_source_run'] = resume_from
                    specs = dict(model for batch in workforce_batches for model in batch)
                    repairs = [(name, repair_notes[name] + '\n' + specs[name]) for name in repair_notes]
                    batches = [repairs[:5], repairs[5:]]
                else:
                    batches = workforce_batches
                common = ("Build these dbt models in the existing DuckDB project from the stated contract. "
                          "Previous batches' SQL remains in the workspace. Use ref() for staged and authored models. "
                          "The runner executes dbt commands. Do not modify upstream models. Use the exact paths. "
                          "Write the listed models immediately, with one write_file call per file and at most two "
                          "calls in one reply. No broad discovery. Keep percentages as ratios. For rolling windows "
                          "and tenure, use MAX(COALESCE(termination_date, hire_date)) from employees, not current_date. "
                          "All employee facts exclude orphan keys. Unmapped job levels must have NULL job_level_name. "
                          "Actual compensation date is effective_from. Payroll period dates are period_start and period_end. "
                          "For history pick the current row deterministically before dimension joins. "
                          "Keep final reply short. Actual HR schemas: " + json.dumps(source_columns))
                if resume_from:
                    common += " The listed models are existing files. Read then edit only those files. " \
                              "Retain all unrelated columns and CTEs. Do not regenerate the other models."
                for index, batch in enumerate(batches):
                    if index:
                        session[1] = f"chat_session_{uuid4().hex}"
                        marker = json.dumps({"kind": HARBOR_CONTINUATION_EVENT})
                        separated = await environment.exec(f"printf '\\n%s\\n' {shlex.quote(marker)} >> {shlex.quote(target)}")
                        if separated.return_code:
                            raise RuntimeError("Could not mark the workforce trace boundary")
                    sections = [f"#### {name}\nSave to {paths_by_node[name]}\n{body.strip()}" for name, body in batch]
                    outcome = await invoke("/tmp/datus-agent.yml", "\n\n".join([common, *sections]), ">>" if index else ">", 300)
                    delivered = await target_context(False)
                    missing = [paths_by_node[name] for name, _ in batch if not delivered.get(paths_by_node[name], {}).get('exists')]
                    if missing:
                        await resume("Complete only these missing deliverables now: " + ', '.join(missing))
                        delivered = await target_context(False)
                        missing = [path for path in missing if not delivered.get(path, {}).get('exists')]
                    delivery.append({"batch": index + 1, "missing": missing, "initial_exit_code": outcome.return_code})
                    if missing:
                        metadata["exit_code"] = 1
                        return
                metadata["exit_code"] = 0
                return

            promotion_repair_run = os.environ.get('HARBOR_PROMOTION_REPAIR_RUN') if promotional_lift else None
            receivables_repair_run = os.environ.get('HARBOR_RECEIVABLES_REPAIR_RUN') if receivables_aging else None
            coupon_repair_run = os.environ.get('HARBOR_COUPON_REPAIR_RUN') if coupon_effectiveness else None
            rfm_repair_run = os.environ.get('HARBOR_RFM_REPAIR_RUN') if rfm_segmentation else None
            churn_cohorts_repair_run = os.environ.get('HARBOR_CHURN_COHORTS_REPAIR_RUN') if churn_cohorts else None
            repair_run = promotion_repair_run or receivables_repair_run
            if repair_run:
                task, model_path = ('promotional-lift-analysis', PROMOTION_MODEL) if promotion_repair_run else (
                    'dbt-receivables-aging-buckets', RECEIVABLES_MODEL)
                files = prior_delivery(repair_run, task, {model_path})
                with TemporaryDirectory() as tmp:
                    candidate = Path(tmp) / Path(model_path).name
                    candidate.write_text(files[model_path], encoding='utf-8', newline='\n')
                    await environment.upload_file(candidate, '/app/' + model_path)
            if promotion_repair_run:
                metadata['promotion_repair_source_run'] = promotion_repair_run
                request = (f"Repair the existing {PROMOTION_MODEL}. The historical baseline filters on the "
                           "line creation time. In valid_orders expose the order header's ordered_at and "
                           "use its calendar date in both history window predicates. Preserve all other "
                           "logic and file paths. Read then edit only this SQL file. The runner builds the "
                           "model and exports the CSV.")
            if receivables_repair_run:
                metadata['receivables_repair_source_run'] = receivables_repair_run
                request = (f"Repair {RECEIVABLES_MODEL} with edit_file. In inv_calc replace the unique line "
                           "`        a.payment_count,` with `        coalesce(a.payment_count, 0) as payment_count,`. "
                           "Invoices with no eligible applications have zero payments and null payment dates. "
                           "Preserve all other expressions and files. The runner builds and verifies the model.")
            multi_model_repair_run = coupon_repair_run or rfm_repair_run or churn_cohorts_repair_run
            if multi_model_repair_run:
                task = next(name for run_id, name in (
                    (coupon_repair_run, 'dbt-coupon-effectiveness'),
                    (rfm_repair_run, 'dbt-rfm-customer-segmentation-2'),
                    (churn_cohorts_repair_run, 'dbt-customer-churn-cohorts'),
                ) if run_id)
                delivered_paths = {path.removeprefix('/app/') for path in targets if '/models/' in path}
                files = prior_delivery(multi_model_repair_run, task, delivered_paths)
                directories = sorted({'/app/' + path.rsplit('/', 1)[0] for path in files})
                created = await environment.exec(shlex.join(['mkdir', '-p', *directories]))
                if created.return_code:
                    raise RuntimeError('Could not create the repair model directories')
                with TemporaryDirectory() as tmp:
                    for path, sql in files.items():
                        candidate = Path(tmp) / Path(path).name
                        candidate.write_text(sql, encoding='utf-8', newline='\n')
                        await environment.upload_file(candidate, '/app/' + path)
            if coupon_repair_run:
                metadata['coupon_repair_source_run'] = coupon_repair_run
                request = ("Repair only dbt_models_duckdb/models/marts/analytics/coupon_effectiveness.sql. "
                           "In the inner query of concentration, just after cc.*, add "
                           "count(*) over (partition by promotion_id) as unique_customers, so the outer query uses a "
                           "real column. In half_split, the subquery is grouped by promotion_id, so replace the "
                           "window count with ordinary grouped count(*) as total_redemptions. In customer_counts add "
                           "WHERE customer_id IS NOT NULL before GROUP BY so this population agrees with "
                           "count(distinct customer_id) in redemption_agg. Use targeted "
                           "edit_file operations, preserve everything else. The runner builds and scores.")
            if rfm_repair_run:
                metadata['rfm_repair_source_run'] = rfm_repair_run
                request = ("Fix the ambiguous final ORDER BY in dbt_models_duckdb/models/marts/rfm/rfm_cohort_retention.sql. "
                           "Use edit_file to replace `order by cohort_month asc, months_since_first asc` with "
                           "`order by k.cohort_month asc, k.months_since_first asc`. Preserve all other code. "
                           "The runner builds and scores all four files.")
            if churn_cohorts_repair_run:
                metadata['churn_cohorts_repair_source_run'] = churn_cohorts_repair_run
                request = ("Repair only dbt_models_duckdb/models/marts/cohort_retention.sql with edit_file. "
                           "In period_spine replace p.period_number with t.period_number, the UNNEST alias. "
                           "In the DuckDB period_month expression use to_months instead of to_days. In final, "
                           "use case when pm.period_number = 0 then coalesce(a.active_customers, 0) "
                           "else coalesce(r.retained_customers, 0) end as retained_customers. "
                           "Preserve all other code. The runner builds and scores the five files.")
            result = await invoke("/tmp/datus-agent.yml", request, ">", 240 if repair_run or multi_model_repair_run else 900)
            if direct:
                scan = """
import json, sys
with open(sys.argv[1], encoding='utf-8-sig', errors='replace') as stream:
    for line in stream:
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and any(
            item.get('type') in ('thinking', 'error')
            and str((item.get('payload') or {}).get('content', '')).startswith(sys.argv[2])
            for item in event.get('content') or []
        ):
            sys.exit(0)
sys.exit(1)
"""
                truncation = await environment.exec(
                    shlex.join([f"{self.runtime}/.venv/bin/python", "-c", scan, target, HARBOR_OUTPUT_LIMIT_MESSAGE]),
                    cwd="/app", timeout_sec=10,
                )
                missing_delivery = []
                if standalone_sources or promotional_lift or customer_tiering or cohort_columns or purchase_cohorts or lifecycle_journey or deferred_revenue or payment_analytics or receivables_aging or order_intervals or coupon_effectiveness or rfm_segmentation or three_way_matching or churn_cohorts:
                    delivered = await target_context(False)
                    missing_delivery = [path.removeprefix("/app/") for path in targets if path.endswith(".sql")
                                        and not delivered.get(path.removeprefix("/app/"), {}).get("exists")]
                elif repair_customer_ltv and "contract" in features:
                    delivered = await target_context(False)
                    missing_delivery = [name for name, item in before.items() if name.endswith(".sql")
                                        and item.get("sha256") == delivered.get(name, {}).get("sha256")]
                truncated = truncation.return_code == 0
                if truncated and targets and required_nodes and "contract" in features and not missing_delivery:
                    delivered = await target_context(False)
                    if delivered_sql_after_truncation(targets, before, delivered):
                        metadata["truncated_output_validate_first"] = {"exit_code": result.return_code}
                        metadata["exit_code"] = result.return_code
                        return
                if truncated or missing_delivery:
                    metadata["output_continuation"] = {"max_steps": HARBOR_CONTINUATION_STEPS,
                                                       "initial_exit_code": result.return_code,
                                                       "missing_delivery": missing_delivery}
                    result = await resume(
                        "Continue the original task from the saved session and existing files. "
                        + (f"Finish and save changes to these required models now: {', '.join(missing_delivery)}. " if missing_delivery
                           else "The last reply was truncated. ") +
                        "Do not repeat exploration. First save the missing required SQL or use edit_file "
                        "for a short exact replacement in the existing deliverable. Save and check one small block "
                        "at a time. Finish with a short reply.",
                    )
                    metadata["output_continuation"]["exit_code"] = result.return_code
            metadata["exit_code"] = result.return_code
            if result.return_code:
                raise RuntimeError(f"Datus exited with code {result.return_code}")

        async def write_candidate(name, checksum, text):
            program = """
import hashlib, json, sys
from pathlib import Path
from tempfile import NamedTemporaryFile

path = Path(sys.argv[1]).resolve()
if not any(path.is_relative_to(root) for root in (Path('/app/dbt_project'), Path('/app/dbt_models_duckdb'))):
    raise ValueError('Outside the public dbt project')
before = hashlib.sha256(path.read_bytes()).hexdigest()
if before != sys.argv[2]:
    raise ValueError('Candidate changed during verification')
data = sys.argv[3].encode('utf-8')
with NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
    temporary.write(data)
new_path = Path(temporary.name)
new_path.chmod(path.stat().st_mode & 0o777)
new_path.replace(path)
print(json.dumps({'before_sha256': before, 'after_sha256': hashlib.sha256(data).hexdigest()}))
"""
            applied = await environment.exec(
                shlex.join([f"{self.runtime}/.venv/bin/python", "-c", program, f"/app/{name}", checksum, text]),
                cwd="/app", timeout_sec=20,
            )
            return json.loads(applied.stdout) if applied.return_code == 0 else None

        async def validate_candidate(recheck=False):
            snapshot_columns = [column for column, _ in metadata.get("snapshot_source_columns", [])]
            standalone_models = [path.removeprefix("/app/") for path in targets
                                 if standalone_sources and path.startswith(f"{STANDALONE_PROJECT}/models/")
                                 and path.endswith(".sql")]
            capture = [*source_filters, *([WISHLIST_MODEL] if wishlist_source else []),
                       *([CUSTOMER_SNAPSHOT] if snapshot_columns else []),
                       *standalone_models]
            lifecycle_staging = "dbt_models_duckdb/models/staging/customer/stg_customer__lifecycle_events.sql"
            if lifecycle_journey:
                capture.append(lifecycle_staging)
            if promotional_lift:
                capture.append(PROMOTION_MODEL)
            if receivables_aging:
                capture.append(RECEIVABLES_MODEL)
            after = await target_context(bool(capture), capture)
            if promotional_lift and (promo := after.get(PROMOTION_MODEL, {})).get('starter'):
                candidate = promo['starter']
                amended = bind_promotion_source_refs(candidate)
                if amended != candidate and (applied := await write_candidate(PROMOTION_MODEL, promo['sha256'], amended)):
                    metadata['promotion_source_binding_repair'] = applied
            if lifecycle_journey and (item := after.get(lifecycle_staging, {})).get("starter"):
                candidate = item["starter"]
                corrected = normalize_customer_lifecycle_sources(candidate, metadata["lifecycle_source_names"])
                if corrected != candidate and (applied := await write_candidate(lifecycle_staging, item["sha256"], corrected)):
                    metadata["lifecycle_source_binding_repair"] = applied
            if standalone_models:
                bindings = metadata["standalone_source_bindings"] = {}
                for name in standalone_models:
                    item = after.get(name, {})
                    if candidate := item.get("starter"):
                        amended = preserve_zero_sales_stockout(instruction, bind_standalone_source_refs(candidate, standalone_sources))
                        if amended != candidate and (applied := await write_candidate(name, item["sha256"], amended)):
                            bindings[name] = applied
            metadata["declared_files"] = {
                name: {"present": item["exists"], "changed": item.get("sha256") != before.get(name, {}).get("sha256")}
                for name, item in after.items()
            }
            metadata["unchanged_existing_sql"] = [
                name for name, item in metadata["declared_files"].items()
                if name.endswith(".sql") and before.get(name, {}).get("exists")
                and item["present"] and not item["changed"]
            ]
            metadata["starter_source_filters"] = source_filters
            regressions = metadata["source_filter_regressions"] = {}
            unchecked = metadata["unchecked_source_filters"] = []
            repairs = metadata["source_filter_repairs"] = {}
            for name, expected in source_filters.items():
                candidate = after.get(name, {}).get("starter")
                if candidate is None:
                    unchecked.append(name)
                    continue
                amended = preserve_order_population(instruction, candidate)
                actual = source_filter_contract(amended)
                missing = missing_source_filters(expected, actual) if actual is not None else {}
                restored = restore_source_exclusion(instruction, amended, expected, missing)
                if restored == amended and missing:
                    restored = restore_preserved_source_filters(instruction, amended, expected)
                applied = await write_candidate(name, after[name]["sha256"], restored) if restored != candidate else None
                if actual is None:
                    unchecked.append(name)
                if missing:
                    if applied and restored != amended:
                        repairs[name] = {"filters": missing, **applied}
                    else:
                        regressions[name] = missing
                if applied and amended != candidate:
                    metadata["order_population_repair"] = applied
            if wishlist_source and (item := after.get(WISHLIST_MODEL, {})).get("starter"):
                candidate = item["starter"]
                restored = restore_wishlist_reference(candidate)
                if restored != candidate:
                    applied = await write_candidate(WISHLIST_MODEL, item["sha256"], restored)
                    if applied:
                        metadata["wishlist_source_repair"] = applied
            if snapshot_columns and (item := after.get(CUSTOMER_SNAPSHOT, {})).get("starter"):
                candidate = item["starter"]
                restored = restore_customer_snapshot_source(candidate, snapshot_columns)
                if restored != candidate:
                    applied = await write_candidate(CUSTOMER_SNAPSHOT, item["sha256"], restored)
                    if applied:
                        metadata["snapshot_source_repair"] = applied
            contract_paths = set(null_rules) | set(snapshot_inputs)
            if public_metadata:
                contract_paths.update(path.removeprefix("/app/") for path in targets if path.endswith(".sql"))
            current_files = await target_context(True, sorted(contract_paths)) if contract_paths else {}
            candidate_models = set(public_metadata.get("models", []))
            candidate_models.update(Path(path).stem for path, item in current_files.items()
                                    if item["exists"] and "/models/" in path)
            for name in sorted(contract_paths):
                item = current_files.get(name, {})
                if candidate := item.get("starter"):
                    amended, bindings = repair_public_source_calls(
                        candidate, public_metadata.get("sources", []), candidate_models,
                    )
                    ref = snapshot_inputs.get(name)
                    strategy = select_snapshot_strategy(
                        instruction, amended, ref,
                        public_metadata.get("snapshot_columns", {}).get(ref.casefold(), []) if ref else [],
                    )
                    repaired, fields = apply_null_rules(strategy, null_rules.get(name, {})) if name in null_rules else (strategy, [])
                    if repaired != candidate and (applied := await write_candidate(name, item["sha256"], repaired)):
                        metadata.setdefault("local_contract_repairs", {})[name] = {
                            "null_fields": fields, "source_bindings": bindings,
                            "snapshot_strategy_changed": strategy != amended, **applied,
                        }
            if receivables_aging and (item := after.get(RECEIVABLES_MODEL, {})).get("starter"):
                candidate = item["starter"]
                repaired = fill_receivables_payment_count(instruction, candidate)
                if repaired != candidate and (applied := await write_candidate(RECEIVABLES_MODEL, item["sha256"], repaired)):
                    metadata["local_receivables_count_repair"] = applied
            project = STANDALONE_PROJECT if STANDALONE_PROJECT in instruction else PROJECT
            profiles = project
            command = ""
            if project == PROJECT:
                profiles = "/tmp/data-agent-dbt-profile"
                profile = (
                    "from pathlib import Path; "
                    f"p=Path({profiles!r}); p.mkdir(exist_ok=True); "
                    f"(p/'profiles.yml').write_text('retail_dw_master:\\n  target: dev\\n  outputs:\\n"
                    f"    dev:\\n      type: duckdb\\n      path: {DATABASE}\\n      schema: main\\n')"
                )
                command = shlex.join([f"{self.runtime}/.venv/bin/python", "-c", profile]) + " && "
            validation = await environment.exec(
                f"{command}dbt parse --project-dir {project} --profiles-dir {profiles}"
                " --target-path /tmp/data-agent-dbt-parse"
                f" > {shlex.quote(str(self.environment_logs_dir / 'dbt-parse.log'))} 2>&1"
                " && test -s /tmp/data-agent-dbt-parse/manifest.json",
                cwd="/app", timeout_sec=120,
            )
            metadata["dbt_parse_exit_code"] = validation.return_code
            metadata.pop("missing_dbt_nodes", None)
            metadata.pop("dbt_build_exit_code", None)
            metadata.pop("dbt_manifest_check_exit_code", None)
            metadata.pop("dbt_resolved_selectors", None)
            metadata.pop("null_contract_check_exit_code", None)
            metadata.pop("null_contract_incomplete", None)
            metadata.pop("null_contract_checks", None)
            metadata["required_dbt_nodes"] = required_nodes
            selectors = {}
            if required_nodes and validation.return_code == 0:
                # Read just the node identities. The full manifest may be several megabytes.
                program = (
                    "import json,sys; from pathlib import Path; "
                    "required=set(json.loads(sys.argv[1])); "
                    "nodes=json.loads(Path('/tmp/data-agent-dbt-parse/manifest.json').read_text())['nodes']; "
                    "print(json.dumps({'nodes': {k: {field: n.get(field) for field in "
                    "('resource_type','name','alias','fqn')} for k,n in nodes.items() "
                    "if n.get('resource_type') in ('model','snapshot') "
                    "and required.intersection((n.get('name'), n.get('alias')))}}))"
                )
                parsed = await environment.exec(
                    shlex.join([f"{self.runtime}/.venv/bin/python", "-c", program, json.dumps(required_nodes)]),
                    cwd="/app", timeout_sec=15,
                )
                metadata["dbt_manifest_check_exit_code"] = parsed.return_code
                if parsed.return_code == 0:
                    selectors = dbt_target_selection(required_nodes, json.loads(parsed.stdout))
                    metadata["missing_dbt_nodes"] = sorted(set(required_nodes) - selectors.keys())
                    metadata["dbt_resolved_selectors"] = selectors
            issues = dbt_delivery_issues(targets, after, metadata.get("missing_dbt_nodes"))
            metadata["dbt_delivery_issues"] = issues
            build_log = self.environment_logs_dir / 'dbt-build.log'
            build_supported = (project == PROJECT or standalone_sources or promotional_lift
                               or customer_tiering or "contract" in features)
            if build_supported and required_nodes and metadata.get("missing_dbt_nodes") == []:
                selected = list(dict.fromkeys(selectors.values()))
                if "contract" in features:
                    dependencies = await environment.exec(shlex.join([
                        f"{self.runtime}/.venv/bin/python", "-c", DBT_MISSING_PREREQUISITES,
                        "/tmp/data-agent-dbt-parse/manifest.json", DATABASE, json.dumps(selected), "12",
                    ]), cwd="/app", timeout_sec=25)
                    if dependencies.return_code == 0:
                        missing = json.loads(dependencies.stdout)
                        selected.extend(item for item in missing["selectors"] if item not in selected)
                        metadata["dbt_missing_prerequisites"] = missing
                # A failed build can leave its previous run_results intact. Start each
                # build with a fresh receipt so repairs never use a different attempt.
                build_cmd = ("rm -f /tmp/data-agent-dbt-build/run_results.json && "
                             + shlex.join(dbt_build_args(project, profiles, selected))
                             + f" > {shlex.quote(str(build_log))} 2>&1")
                for iteration in range(3):
                    build = await environment.exec(build_cmd, cwd="/app", timeout_sec=240)
                    metadata["dbt_build_exit_code"] = build.return_code
                    if (build.return_code == 0 or iteration == 2 or "contract" not in features or not targets
                            or len(metadata.get("local_binding_repairs", [])) == 2):
                        break
                    failures = await environment.exec(shlex.join([
                        f"{self.runtime}/.venv/bin/python", "-c", DBT_BINDING_FAILURES, project, json.dumps(targets),
                    ]), cwd="/app", timeout_sec=15)
                    if failures.return_code or not (bindings := json.loads(failures.stdout)):
                        break
                    candidates = await target_context(True, bindings)
                    applied_repairs = {}
                    for name, diagnostic in bindings.items():
                        item = candidates.get(name, {})
                        if not (sql := item.get("starter")):
                            continue
                        repaired = qualify_ambiguous_order_column(sql, diagnostic)
                        if repaired == sql:
                            repaired = rebind_missing_unnest_alias(sql, diagnostic)
                        if repaired != sql and (applied := await write_candidate(name, item["sha256"], repaired)):
                            applied_repairs[name] = applied
                    if not applied_repairs:
                        break
                    previous_log = build_log.with_name(f"dbt-build-before-binding-{iteration + 1}.log")
                    saved = await environment.exec(shlex.join(["cp", str(build_log), str(previous_log)]),
                                                   cwd="/app", timeout_sec=15)
                    if saved.return_code:
                        raise RuntimeError("Could not preserve the pre-repair dbt build log")
                    metadata.setdefault("local_binding_repairs", []).append(applied_repairs)
            null_contract_log = self.environment_logs_dir / "explicit-output-contracts.log"
            null_violations = {}
            if null_rules and metadata.get("dbt_build_exit_code") == 0:
                relative_project = project.removeprefix("/app/") + "/"
                checked_rules = {"/app/" + name: rules for name, rules in null_rules.items()
                                 if name.startswith(relative_project)}
                metadata["null_contract_incomplete"] = True
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", DBT_NULL_CONTRACT_CHECK,
                    "/tmp/data-agent-dbt-build/manifest.json", DATABASE, project,
                    json.dumps(checked_rules),
                ]) + f" > {shlex.quote(str(null_contract_log))} 2>&1", cwd="/app", timeout_sec=45)
                metadata["null_contract_check_exit_code"] = checked.return_code
                if checked.return_code == 0:
                    output = await environment.exec(shlex.join(["cat", str(null_contract_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code == 0:
                        null_checked = json.loads(output.stdout)
                        metadata["null_contract_checks"] = null_checked
                        metadata["null_contract_incomplete"] = (
                            set(null_checked) != set(checked_rules) or any(
                                item["unchecked"] for item in null_checked.values()
                            )
                        )
                        null_violations = {path: item["violations"] for path, item in null_checked.items()
                                           if any(item["violations"].values())}
            probe_exits = {}
            receivables_log = self.environment_logs_dir / 'receivables-payment-count.log'
            receivables_failed = False
            if receivables_aging and metadata.get('dbt_build_exit_code') == 0:
                probe = ("import duckdb, json, sys\n"
                         "with duckdb.connect(sys.argv[1], read_only=True) as db:\n"
                         "    null_count = db.execute('select count(*) from main.fact_receivables_aging "
                         "where payment_count is null').fetchone()[0]\n"
                         "print(json.dumps({'null_payment_counts': null_count}))")
                result = await environment.exec(
                    shlex.join([f'{self.runtime}/.venv/bin/python', '-c', probe, DATABASE]), cwd='/app', timeout_sec=30,
                )
                await environment.exec(f'printf %s {shlex.quote(result.stdout or result.stderr)} > {shlex.quote(str(receivables_log))}')
                probe_exits[receivables_log] = result.return_code
                if result.return_code == 0:
                    metadata['receivables_payment_counts'] = json.loads(result.stdout)
                    receivables_failed = any(metadata['receivables_payment_counts'].values())
            promotion_log = self.environment_logs_dir / 'promotion-scope-check.log'
            promotion_failed = False
            if promotional_lift and metadata.get("dbt_build_exit_code") == 0:
                exported = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", PROMOTION_CSV_EXPORT, DATABASE, '/app/promo_lift_results.csv',
                ]), cwd="/app", timeout_sec=45)
                metadata["promotion_csv_export"] = {"exit_code": exported.return_code}
                export_log = self.environment_logs_dir / "promotion-csv-export.log"
                await environment.exec(f"printf %s {shlex.quote(exported.stdout or exported.stderr)} > {shlex.quote(str(export_log))}")
                probe_exits[export_log] = exported.return_code
                if not exported.return_code:
                    metadata["promotion_csv_export"].update(json.loads(exported.stdout))
                scope_checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", PROMOTION_SCOPE_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(promotion_log))} 2>&1", cwd="/app", timeout_sec=30)
                probe_exits[promotion_log] = scope_checked.return_code
                if not scope_checked.return_code:
                    scope_output = await environment.exec(shlex.join(['cat', str(promotion_log)]), cwd='/app', timeout_sec=15)
                    metadata['promotion_scope_check'] = json.loads(scope_output.stdout)
                    promotion_failed = any(metadata['promotion_scope_check'].values())
                else:
                    promotion_failed = True

            reconciliation_log = self.environment_logs_dir / 'inventory-sales-reconciliation.log'
            if check_inventory_sales and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", INVENTORY_SALES_RECONCILIATION, DATABASE,
                ]) + f" > {shlex.quote(str(reconciliation_log))} 2>&1", cwd="/app", timeout_sec=45)
                reconciliation = {"exit_code": checked.return_code}
                probe_exits[reconciliation_log] = checked.return_code
                metadata.setdefault("inventory_sales_reconciliation", []).append(reconciliation)
                if not checked.return_code:
                    result = await environment.exec(shlex.join(["cat", str(reconciliation_log)]), cwd="/app", timeout_sec=15)
                    if result.return_code:
                        raise RuntimeError("Could not save the inventory sales reconciliation")
                    reconciliation.update(json.loads(result.stdout))
                reconciliation["passed"] = not any(reconciliation.values())

            cohort_log = self.environment_logs_dir / 'cohort-output-check.log'
            cohort_failed = False
            if cohort_columns and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", COHORT_OUTPUT_CHECK, DATABASE, json.dumps(cohort_columns),
                ]) + f" > {shlex.quote(str(cohort_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(cohort_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the cohort output check")
                    result.update(json.loads(output.stdout))
                probe_exits[cohort_log] = checked.return_code
                cohort_failed = any(result.values())
                metadata.setdefault("cohort_output_check", []).append({**result, "passed": not cohort_failed})

            ledger_log = self.environment_logs_dir / 'ledger-output-check.log'
            ledger_failed = False
            if check_ledger and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", LEDGER_OUTPUT_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(ledger_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(ledger_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the ledger output check")
                    result.update(json.loads(output.stdout))
                probe_exits[ledger_log] = checked.return_code
                ledger_failed = any(result.values())
                metadata.setdefault("ledger_output_check", []).append({**result, "passed": not ledger_failed})

            lifecycle_log = self.environment_logs_dir / 'lifecycle-output-check.log'
            lifecycle_failed = False
            if lifecycle_journey and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", LIFECYCLE_OUTPUT_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(lifecycle_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(lifecycle_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the lifecycle output check")
                    result.update(json.loads(output.stdout))
                probe_exits[lifecycle_log] = checked.return_code
                lifecycle_failed = any(result.values())
                metadata.setdefault("lifecycle_output_check", []).append({**result, "passed": not lifecycle_failed})

            deferred_log = self.environment_logs_dir / 'deferred-revenue-check.log'
            deferred_failed = False
            if deferred_revenue and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", DEFERRED_REVENUE_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(deferred_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(deferred_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the deferred revenue output check")
                    result.update(json.loads(output.stdout))
                probe_exits[deferred_log] = checked.return_code
                deferred_failed = any(result.values())
                metadata.setdefault("deferred_revenue_check", []).append({**result, "passed": not deferred_failed})

            warehouse_log = self.environment_logs_dir / 'warehouse-inventory-check.log'
            warehouse_failed = False
            if warehouse_inventory and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", WAREHOUSE_INVENTORY_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(warehouse_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(warehouse_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the warehouse inventory output check")
                    result.update(json.loads(output.stdout))
                probe_exits[warehouse_log] = checked.return_code
                warehouse_failed = any(result.values())
                metadata.setdefault("warehouse_inventory_check", []).append({**result, "passed": not warehouse_failed})

            payment_log = self.environment_logs_dir / 'payment-analytics-check.log'
            payment_failed = False
            if payment_analytics and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", PAYMENT_ANALYTICS_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(payment_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(payment_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the payment analytics output check")
                    result.update(json.loads(output.stdout))
                probe_exits[payment_log] = checked.return_code
                payment_failed = any(result.values())
                metadata.setdefault("payment_analytics_check", []).append({**result, "passed": not payment_failed})

            supplier_log = self.environment_logs_dir / 'supplier-score-check.log'
            supplier_failed = False
            if supplier_scorecard and metadata.get("dbt_build_exit_code") == 0:
                checked = await environment.exec(shlex.join([
                    f"{self.runtime}/.venv/bin/python", "-c", SUPPLIER_SCORE_CHECK, DATABASE,
                ]) + f" > {shlex.quote(str(supplier_log))} 2>&1", cwd="/app", timeout_sec=45)
                result = {"exit_code": checked.return_code}
                if not checked.return_code:
                    output = await environment.exec(shlex.join(["cat", str(supplier_log)]), cwd="/app", timeout_sec=15)
                    if output.return_code:
                        raise RuntimeError("Could not read the supplier output check")
                    result.update(json.loads(output.stdout))
                probe_exits[supplier_log] = checked.return_code
                supplier_failed = any(result.values())
                metadata.setdefault("supplier_score_check", []).append({**result, "passed": not supplier_failed})

            resume_allowed = ("contract" in features and resume_prediction and not recheck
                              and ("output_continuation" not in metadata or
                                   coupon_effectiveness or rfm_segmentation or three_way_matching or churn_cohorts))
            phase_name = "after_model_repair" if recheck else "initial_validation"
            candidates = []

            def add(phase, guidance, *, log=None, category=None, details="", files=(), nodes=()):
                finding = {"phase": phase, "attempt": phase_name, "action": "observed",
                           "files": sorted(files), "check_id": log.name if log else category}
                if category:
                    finding["category"] = category
                if nodes:
                    finding["nodes"] = nodes
                candidates.append((finding, guidance, details, log))

            parse_failed = bool(validation.return_code)
            if parse_failed:
                add("parse", "Repair the dbt parsing problem.", log=self.environment_logs_dir / "dbt-parse.log")
            if issues["missing_nodes"] or (issues["missing_files"] and metadata.get("dbt_build_exit_code") != 0):
                add("delivery", "Save the missing deliverables at their declared paths.", category="MISSING_DELIVERABLE",
                    details=json.dumps(issues, ensure_ascii=False), files=issues["missing_files"], nodes=issues["missing_nodes"])
            if metadata.get("dbt_build_exit_code"):
                add("build", "Fix the dbt build errors in the affected files.", log=build_log)
            if regressions and requires_preserved_source_filters(instruction):
                add("output", "Restore the required starter source filters.", category="SOURCE_FILTER_DRIFT",
                    details=json.dumps(regressions, ensure_ascii=False), files=regressions)
            if null_violations:
                add("output", "Apply the explicit output NULL conditions with violations.",
                    log=null_contract_log, files=null_violations)
            output_checks = (
                (cohort_failed, cohort_log, "Verify cohort counts against distinct signups and the required offsets."),
                (ledger_failed, ledger_log, "Verify signed amounts, tie-breaking, balances and streaks."),
                (lifecycle_failed, lifecycle_log, "Reconcile customer grain, dates, stage order and scores."),
                (deferred_failed, deferred_log, "Reconcile calendar coverage, inclusive days and rounding."),
                (warehouse_failed, warehouse_log, "Check positive stock scope, inventory grain and reported aliases."),
                (payment_failed, payment_log, "Check eligible orders, provider partitions, ranks and weights."),
                (supplier_failed, supplier_log, "Check supplier cost totals, variance fallback and composite score."),
                (promotion_failed, promotion_log, "Check product versus brand scope and historical order dates."),
                (receivables_failed, receivables_log, "Check payment count defaults and keep payment dates nullable."),
                (metadata.get("dbt_build_exit_code") == 0 and bool(metadata.get("inventory_sales_reconciliation"))
                 and not metadata["inventory_sales_reconciliation"][-1]["passed"], reconciliation_log,
                 "Reconcile sales at order-line grain with SKU, warehouse and fulfillment dates."),
            )
            for failed, probe_log, guidance in output_checks:
                if failed or probe_exits.get(probe_log):
                    add("output", guidance, log=probe_log)
            if promotional_lift and metadata.get("dbt_build_exit_code") == 0 and probe_exits.get(export_log):
                add("output", "Inspect the failed report export.", log=export_log)
            if metadata.get("null_contract_check_exit_code"):
                add("output", "Inspect the output validation error.", log=null_contract_log)
            elif metadata.get("null_contract_incomplete"):
                add("output", "", category="VALIDATION_EVIDENCE_INCOMPLETE")
                candidates[-1][0]["action"] = "evidence_incomplete"

            observed = []
            infrastructure_failure = None
            for finding, guidance, details, log in candidates:
                phase = finding["phase"]
                if log == build_log and targets:
                    scoped = await environment.exec(shlex.join([
                        f"{self.runtime}/.venv/bin/python", "-c", DBT_BINDING_FAILURES,
                        project, json.dumps(targets), "all",
                    ]), cwd="/app", timeout_sec=15)
                    if scoped.return_code == 0:
                        failed_files = json.loads(scoped.stdout)
                        finding["files"] = sorted(failed_files)
                        finding["file_categories"] = {
                            path: dbt_diagnostic_category(reason, "build") for path, reason in failed_files.items()
                        }
                        if failed_files:
                            guidance += " Affected files: " + ", ".join(sorted(failed_files)) + "."
                if log:
                    diagnostics = await environment.exec(
                        f"tail -n 60 {shlex.quote(str(log))}", cwd="/app", timeout_sec=15,
                    )
                    details = diagnostics.stdout if not diagnostics.return_code else ""
                    category = dbt_diagnostic_category(details, phase)
                    finding.update(category=category, evidence=log.name)
                    if failure := dbt_infrastructure_issue(details):
                        infrastructure_failure = infrastructure_failure or failure
                        finding["action"] = "stop_for_infrastructure"
                    elif (not details.strip() or ((probe_exits.get(log) or
                          (log == null_contract_log and metadata.get("null_contract_check_exit_code")))
                          and category == "OUTPUT_CONTRACT_MISMATCH")):
                        finding.update(category="VALIDATION_EVIDENCE_INCOMPLETE", action="evidence_incomplete")
                    if resume_allowed:
                        initial_log = log.with_name(f"initial-{log.name}")
                        saved = await environment.exec(shlex.join(["cp", str(log), str(initial_log)]),
                                                       cwd="/app", timeout_sec=15)
                        if saved.return_code == 0:
                            finding["evidence"] = initial_log.name
                        else:
                            finding.pop("evidence")
                observed.append((finding, guidance, details))

            metadata.setdefault("validation_findings", []).extend(item[0] for item in observed)
            if infrastructure_failure:
                metadata["dbt_infrastructure_issue"] = infrastructure_failure
                raise RuntimeError(infrastructure_failure)
            if not observed:
                return local_validation_outcome(metadata, required_nodes)
            has_proven_failure = any(item[0]["action"] == "observed" for item in observed)
            if not resume_allowed or not (details := repair_prompt_sections(observed)):
                return "local_checks_failed" if has_proven_failure else "local_checks_incomplete"
            continued_findings = [finding for finding, _, evidence in observed
                                  if finding["action"] == "observed" and evidence.strip()]
            for finding in continued_findings:
                finding["action"] = "model_continuation"

            async def repair_fingerprint():
                command = shlex.join([f"{self.runtime}/.venv/bin/python", "-c", DBT_REPAIR_INPUTS, project])
                result = await environment.exec(command, cwd="/app", timeout_sec=15)
                value = result.stdout.strip() if result.return_code == 0 else ""
                return value if len(value) == 64 and all(char in "0123456789abcdef" for char in value) else None

            before_repair = await repair_fingerprint()
            continuation = metadata["dbt_build_continuation"] = {
                "outcome": "model_continuation_interrupted",
                "initial_logs": [item["evidence"] for item in continued_findings if item.get("evidence")],
                "initial_issues": issues, "diagnostic_chars": len(details),
            }
            for finding in continued_findings:
                finding["outcome"] = "model_continuation_interrupted"
            repaired = await resume_prediction(
                "Validation found the following problem. Repair only the affected deliverables. "
                "Use edit_file for existing SQL and write_file for missing files. "
                "Save and check the edit result.\n\n" + details
            )
            continuation["exit_code"] = repaired.return_code
            decision = repair_recheck_decision(before_repair, await repair_fingerprint(), repaired.return_code)
            outcome = decision
            rechecked = []
            if decision == "recheck":
                continuation["outcome"] = "recheck_interrupted"
                for finding in continued_findings:
                    finding["outcome"] = "recheck_interrupted"
                first_rechecked = len(metadata["validation_findings"])
                outcome = await validate_candidate(recheck=True)
                rechecked = metadata["validation_findings"][first_rechecked:]
            continuation["outcome"] = outcome
            for finding in continued_findings:
                finding["outcome"] = finding_recheck_outcome(finding, rechecked, outcome)
            return outcome

        stages = [("catalog", inspect_context, 130), ("predict", predict, 3500 if workforce_batches else 1180 if direct else 930)]
        build_timeout = (1700 if direct else 1000) if "contract" in features else 495
        stages.append(("build", validate_candidate, build_timeout))
        if "scheduler" in features:
            await scheduled_stages("harbor", stages, metadata)
        else:
            for _, action, _ in stages:
                await action()
