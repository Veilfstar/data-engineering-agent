"""Cross-domain development run against the official retail dbt workspace."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from hashlib import sha256 as bytes_sha256
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp

import duckdb
import yaml
from sqlglot import exp, parse_one

from platform_app.asset_profile import inspect_relation
from platform_app.lever import ROOT, catalog, sha256
from platform_app.model_projection import validate_projection
from platform_app.retail_corrections import apply_source_corrections

RETAIL = ROOT / "vendor/data-eng-bench/base-image"
RETAIL_SOURCE_SHA = "bd2bb1b3a7cf62aa94c191527aa30db5bf415aea97db718a1e0c11c59fc2ec2d"
UPSTREAM_REPAIR_SHA = "043c2dc2eacfaaf6886494669082fab32f3d75e1ec9355af4e13a1e49b178cd1"
DEVELOPMENT_MODEL = "stg_wms__warehouses"
PROJECTION_MODEL = "platform_warehouse_projection"
PROJECTION_CHECK = "platform_warehouse_projection_matches_upstream"
WAREHOUSE_SOURCE = "RAW_WMS.WAREHOUSES"
WAREHOUSE_MODEL_COLUMNS = {
    "warehouse_id": ("warehouse_id", False),
    "warehouse_type": ("warehouse_type", True),
    "country_code": ("country_code", True),
}
TRANSACTION_SOURCES = {
    "stg_pos__transactions": ("pos", "TRANSACTIONS"),
    "stg_sap__vbak": ("sap", "VBAK"),
    "stg_ga__ecom_trans": ("ga", "ECOM_TRANS"),
}
TRANSACTION_MODELS = tuple(TRANSACTION_SOURCES)
TRANSACTION_TIME_TESTS = {"cancelled_at": ("cancelled",), "delivered_at": ("completed", "delivered")}
TRANSACTION_TIME_COLUMNS = ("cancelled_at", "delivered_at", "shipped_at")
CONDITIONAL_EVENT_MODELS = (
    ("sap", "stg_sap__pa0001", "termination_date", "status", "employee_termination", "not_applicable_statuses"),
    ("sap", "stg_sap__pa0002", "termination_date", "status", "employee_termination", "not_applicable_statuses"),
    ("sap", "stg_sap__kna1_addr", "verified_at", "is_verified", "verification_time", "not_applicable_flags"),
    ("sfdc", "stg_sfdc__addresses", "verified_at", "is_verified", "verification_time", "not_applicable_flags"),
    ("sfdc", "stg_sfdc__contacts", "verified_at", "is_verified", "verification_time", "not_applicable_flags"),
    ("ga", "stg_ga__reviews", "moderated_at", "status", "review_moderation", "not_applicable_statuses"),
    ("sfdc", "stg_sfdc__feedback", "moderated_at", "status", "review_moderation", "not_applicable_statuses"),
)
MSRP_CHECK = "not_null_dim_products_unit_price"
TIME_RULE_PROFILE = "platform_transaction_time_candidate_v1"
REPLAY_MODELS = ROOT / "projects/retail/duplicate-key-models.yaml"
INGEST_COLUMNS = {"_loaded_at", "_source_system", "_batch_id", "_row_number", "_row_hash", "_source_table"}
LEGACY_STATUS_MODEL = "stg_legacy__stscod"
SCOPED_STATUS_MODEL = "platform_legacy_status_by_entity"
SCOPED_STATUS_TEST = "platform_legacy_status_entity_key"
PROJECT_RELEASE_CONTRACT = ROOT / "projects/retail/release-contract.yaml"
PREVIOUS_REFERENCE_REPAIRS = (
    PROJECT_RELEASE_CONTRACT.parent / "reference-repairs-v10",
    PROJECT_RELEASE_CONTRACT.parent / "reference-repairs-v9",
    PROJECT_RELEASE_CONTRACT.parent / "reference-repairs-v8",
    PROJECT_RELEASE_CONTRACT.parent / "reference-repairs-v7",
    PROJECT_RELEASE_CONTRACT.parent / "reference-repairs",
)
REFERENCE_REPAIRS = PROJECT_RELEASE_CONTRACT.parent / "reference-repairs-v11"


def run_dbt_command(command, *, cwd, output, timeout, env):
    if os.name != "nt":
        return subprocess.run(command, cwd=cwd, stdout=output, stderr=subprocess.STDOUT,
                              timeout=timeout, env=env, check=False).returncode
    with subprocess.Popen(command, cwd=cwd, stdout=output, stderr=subprocess.STDOUT, env=env) as process:
        try:
            return process.wait(timeout)
        except subprocess.TimeoutExpired:
            # Windows dbt.exe is a launcher. Stopping it alone can leave Python holding the build files.
            if process.poll() is None:
                taskkill = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32/taskkill.exe"
                try:
                    subprocess.run([str(taskkill), "/PID", str(process.pid), "/T", "/F"],
                                   stdout=output, stderr=subprocess.STDOUT, timeout=12, check=False)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            if process.poll() is None:
                process.kill()
            process.wait(timeout=15)
            raise


def validate_warehouse_projection(sql):
    return validate_projection(sql, WAREHOUSE_SOURCE, WAREHOUSE_MODEL_COLUMNS)


def replay_warehouse_projection(output, timeout, projection, *, workspace_root=ROOT / "workspaces",
                                packages_from=None):
    if not isinstance(projection, dict) or projection.get("snapshot_sha256") != RETAIL_SOURCE_SHA:
        raise ValueError("Invalid Retail development projection scope")
    sql = projection.get("sql")
    validate_warehouse_projection(sql)
    if bytes_sha256(sql.encode("utf-8")).hexdigest() != projection.get("source_sql_sha256"):
        raise ValueError("Retail projection input hash mismatch")
    model_text = warehouse_projection_text(sql)
    expected = projection.get("dbt_sql_sha256")
    newline = next((separator for separator in ("\n", "\r\n")
                    if bytes_sha256(model_text.replace("\n", separator).encode("utf-8")).hexdigest() == expected), None)
    if newline is None:
        raise ValueError("Retail projection cannot reproduce the verified dbt artifact")
    result = run_dbt(output, timeout, workspace_root=workspace_root, packages_from=packages_from,
                     model_sql=sql, model_newline=newline)
    if result is None:
        raise RuntimeError(f"Retail dbt candidate failed. See {output / 'dbt.log'}")
    if result["candidate_projection"]["sql_sha256"] != projection.get("dbt_sql_sha256"):
        raise ValueError("Retail projection dbt artifact hash mismatch")
    result["scheduled_projection_artifact"] = projection["artifact_id"]
    return result


def run_dbt(output, timeout, *, full=False, workspace_root=ROOT / "workspaces", packages_from=None,
            transaction_time_candidate=False, model_sql=None, duplicate_key_candidate=False,
            normalize_order_status=False, status_key_candidate=False, integrated_candidate=False,
            project_gate=False, source_corrections=None, model_newline=None, prepare_warehouse=False):
    if source_corrections is not None and not project_gate:
        raise ValueError("Retail source corrections require the project release validation")
    if project_gate:
        integrated_candidate = True
    transaction_time_candidate = transaction_time_candidate or normalize_order_status
    if sum((full or duplicate_key_candidate, transaction_time_candidate, model_sql is not None,
            status_key_candidate, integrated_candidate, prepare_warehouse)) > 1:
        raise ValueError("Choose one Retail build profile")
    with TemporaryDirectory(prefix="retail-", dir=workspace_root) as directory:
        return _build(output, Path(directory), timeout, full or integrated_candidate or prepare_warehouse, packages_from,
                      transaction_time_candidate, model_sql, duplicate_key_candidate or integrated_candidate,
                      normalize_order_status, status_key_candidate, integrated_candidate, project_gate, source_corrections,
                      model_newline, prepare_warehouse)


def qualify_replays(model, key, business, ingestion):
    def quote(name):
        return exp.to_identifier(name, quoted=True).sql(dialect="duckdb")

    partition = ", ".join(map(quote, business))
    order = ", ".join(f"{quote(column)} {'DESC' if column.casefold() == '_loaded_at' else 'ASC'} NULLS LAST"
                      for column in ingestion)
    if not order:
        order = quote(key)
    return (
        "WITH platform_replay_input AS (\n" + model.rstrip().removesuffix(";") + "\n)\n"
        "SELECT * FROM platform_replay_input\n"
        f"QUALIFY {quote(key)} IS NULL OR row_number() OVER (PARTITION BY {partition} ORDER BY {order}) = 1\n"
    )


def adapt_duplicate_models(project, source, *, only=None, keep_raw_order_status=False):
    contracts = yaml.safe_load(REPLAY_MODELS.read_text(encoding="utf-8"))
    if only is not None:
        contracts = {name: contracts[name] for name in only}
    with duckdb.connect(str(source), read_only=True, config={"enable_external_access": "false"}) as db:
        for name, spec in contracts.items():
            model = (project / spec["path"]).resolve()
            if not model.is_relative_to((project / "models/staging").resolve()) or model.name != f"{name}.sql":
                raise ValueError("Invalid staging path in Retail replay contracts")
            columns = [row[0] for row in db.execute("""
                SELECT column_name FROM information_schema.columns
                WHERE table_schema='main' AND table_name=? ORDER BY ordinal_position
            """, (name,)).fetchall()]
            business = [column for column in columns if column.casefold() not in INGEST_COLUMNS]
            ingestion = [column for column in columns if column.casefold() in INGEST_COLUMNS]
            if keep_raw_order_status and name in TRANSACTION_SOURCES:
                business.append("source_status")
            if spec["column"].casefold() not in {column.casefold() for column in business}:
                raise ValueError(f"Missing business key in fixed Retail staging contract: {name}")
            sql = qualify_replays(model.read_text(encoding="utf-8"), spec["column"], business, ingestion)
            model.write_text(sql, encoding="utf-8")
    return contracts


def add_status_key_candidate(project, source, *, replay_applied=False):
    if not replay_applied:
        adapt_duplicate_models(project, source, only=[LEGACY_STATUS_MODEL])
    staging = project / "models/staging/legacy"
    existing = (staging / f"{LEGACY_STATUS_MODEL}.sql").read_text(encoding="utf-8").rstrip().removesuffix(";")
    model = staging / f"{SCOPED_STATUS_MODEL}.sql"
    with model.open("x", encoding="utf-8") as stream:
        stream.write(
            f"WITH platform_entity_status AS (\n{existing}\n)\n"
            "SELECT *, lower(trim(entity_type)) AS entity_scope FROM platform_entity_status\n"
        )
    checks = project / "tests"
    checks.mkdir(exist_ok=True)
    with (checks / f"{SCOPED_STATUS_TEST}.sql").open("x", encoding="utf-8") as stream:
        stream.write(
            f"SELECT entity_scope, status_code_id FROM {{{{ ref('{SCOPED_STATUS_MODEL}') }}}}\n"
            "GROUP BY entity_scope, status_code_id\n"
            "HAVING entity_scope IS NULL OR entity_scope = '' OR status_code_id IS NULL OR count(*) <> 1\n"
        )


def transaction_time_release_filter(column):
    other_event = {"cancelled_at": "delivered_at", "delivered_at": "cancelled_at"}[column]
    statuses = ", ".join(f"'{value}'" for value in TRANSACTION_TIME_TESTS[other_event])
    return f"coalesce(lower(trim(status)), '') NOT IN ({statuses})"


CONFIRMED_ORDER_STATUSES = ("cancelled", "completed", "confirmed", "delivered", "pending", "processing", "shipped")
ORDER_STATUS_CHECK_PREFIX = "platform_release_order_status_"


def order_status_scope():
    values = ", ".join(f"'{status}'" for status in CONFIRMED_ORDER_STATUSES)
    return f"coalesce(lower(trim(cast(status as varchar))), '') IN ({values})"


def release_event_filters(contract):
    def applicable(field, exemptions):
        if (not isinstance(exemptions, list) or not exemptions
                or any(not isinstance(value, str) or not value.replace("_", "").isascii()
                       or not value.replace("_", "").isalnum() for value in exemptions)):
            raise ValueError("Invalid Retail event exemption values")
        statuses = ", ".join(f"'{value}'" for value in exemptions)
        return f"coalesce(lower(trim(cast({field} as varchar))), '') NOT IN ({statuses})"

    checks = {
        (system, model, column): applicable("status", contract["transaction_times"][column]["not_applicable_statuses"])
        for model, (system, _) in TRANSACTION_SOURCES.items() for column in TRANSACTION_TIME_COLUMNS
    }
    if contract.get("order_statuses"):
        checks = {key: f"({order_status_scope()}) AND ({where})" for key, where in checks.items()}
    for system, model, column, field, group, key in CONDITIONAL_EVENT_MODELS:
        checks[system, model, column] = applicable(field, contract[group][key])
    if contract.get("assignment_end_date") == {"open_assignment_source": "HR.EMPLOYEE_POSITIONS"}:
        # An open HR assignment must match all three identifiers, with one authoritative row.
        checks["sap", "stg_sap__hrp1000", "end_date"] = (
            'NOT EXISTS (SELECT 1 FROM (SELECT trim(assignment_id) AS master_assignment, '
            'trim(employee_id) AS master_employee, trim(position_id) AS master_position '
            'FROM "HR"."EMPLOYEE_POSITIONS" GROUP BY 1, 2, 3 HAVING count(*) = 1 AND count(end_date) = 0) AS master '
            'WHERE master_assignment = trim(assignment_id) AND master_employee = trim(employee_id) '
            'AND master_position = trim(position_id))'
        )
    return checks


def update_release_not_null(path, model_name, column_name, config):
    schema = yaml.safe_load(path.read_text(encoding="utf-8"))
    model = next(item for item in schema["models"] if item["name"] == model_name)
    column = next(item for item in model["columns"] if item["name"] == column_name)
    if column["tests"].count("not_null") != 1:
        raise ValueError(f"The upstream non-null assertion changed: {model_name}.{column_name}")
    index = column["tests"].index("not_null")
    column["tests"][index] = {"not_null": {"config": config}}
    path.write_text(yaml.safe_dump(schema, sort_keys=False, allow_unicode=True), encoding="utf-8")


def apply_project_release_contract(project):
    contract = yaml.safe_load(PROJECT_RELEASE_CONTRACT.read_text(encoding="utf-8"))
    status_contract = {
        "model": LEGACY_STATUS_MODEL, "source_key": "status_code_id", "entity_column": "entity_type",
        "candidate_model": SCOPED_STATUS_MODEL, "key": ["entity_scope", "status_code_id"],
        "check": SCOPED_STATUS_TEST, "replacement": "entity_scoped_key",
    }
    reference_repairs = {"corrections_sha256": sha256(REFERENCE_REPAIRS / "corrections.json")}
    if (contract["version"] != 12 or contract["status_dictionary"] != status_contract
            or contract.get("upstream_source_repair_sha256") != UPSTREAM_REPAIR_SHA
            or contract.get("order_statuses") != list(CONFIRMED_ORDER_STATUSES)
            or contract["product_msrp"] != {"missing_value_severity": "warn"}
            or contract.get("assignment_end_date") != {"open_assignment_source": "HR.EMPLOYEE_POSITIONS"}
            or contract["reference_repairs"] != reference_repairs):
        raise ValueError("Invalid Retail release contract")
    path = project / "models/staging/legacy/schema.yml"
    schema = yaml.safe_load(path.read_text(encoding="utf-8"))
    model = next(item for item in schema["models"] if item["name"] == LEGACY_STATUS_MODEL)
    key = next(item for item in model["columns"] if item["name"] == "status_code_id")
    if key["tests"].count("unique") != 1 or "not_null" not in key["tests"]:
        raise ValueError("The upstream status dictionary assertion changed")
    key["tests"].remove("unique")
    path.write_text(yaml.safe_dump(schema, sort_keys=False, allow_unicode=True), encoding="utf-8")

    event_checks = {}
    for (system, model_name, column_name), where in release_event_filters(contract).items():
        path = project / "models/staging" / system / "schema.yml"
        update_release_not_null(path, model_name, column_name, {"where": where})
        event_checks[f"not_null_{model_name}_{column_name}"] = {
            "model": model_name, "column": column_name, "where": where,
        }
    status_checks = []
    directory = project / "tests"
    directory.mkdir(exist_ok=True)
    for model_name in TRANSACTION_MODELS:
        name = ORDER_STATUS_CHECK_PREFIX + model_name
        sql = ("{{ config(meta={'platform_rule': 'order_status_unresolved', 'platform_column': 'status'}) }}\n"
               f"SELECT order_id, order_number, source_status, status FROM {{{{ ref('{model_name}') }}}}\n"
               f"WHERE NOT ({order_status_scope()})\n")
        with (directory / f"{name}.sql").open("x", encoding="utf-8") as stream:
            stream.write(sql)
        status_checks.append(name)
    update_release_not_null(project / "models/marts/schema.yml", "dim_products", "unit_price", {"severity": "warn"})
    return {"version": contract["version"], "sha256": sha256(PROJECT_RELEASE_CONTRACT),
            "replacement_check": SCOPED_STATUS_TEST, "event_checks": event_checks, "msrp_check": MSRP_CHECK,
            "order_status_checks": status_checks,
            "reference_repairs": reference_repairs}


def warehouse_projection_text(sql):
    normalized = validate_warehouse_projection(sql)
    query = parse_one(normalized, read="duckdb")
    table = query.args["from_"].this
    marker = "platform_wms_source_placeholder"
    source = exp.Table(this=exp.to_identifier(marker), alias=table.args.get("alias") or
                       exp.TableAlias(this=table.this.copy()))
    query.set("from_", exp.From(this=source))
    compiled = query.sql(dialect="duckdb").replace(f"FROM {marker} ", "FROM {{ source('wms', 'WAREHOUSES') }} ", 1)
    return compiled + "\n"


def add_warehouse_projection(project, sql, newline=None):
    model = project / "models/staging/wms" / f"{PROJECTION_MODEL}.sql"
    with model.open("x", encoding="utf-8", newline=newline) as target:
        target.write(warehouse_projection_text(sql))
    check = project / "tests" / f"{PROJECTION_CHECK}.sql"
    check.parent.mkdir(exist_ok=True)
    columns = ", ".join(WAREHOUSE_MODEL_COLUMNS)
    with check.open("x", encoding="utf-8") as target:
        target.write(
            f"WITH candidate AS (SELECT {columns} FROM {{{{ ref('{PROJECTION_MODEL}') }}}}),\n"
            f"upstream AS (SELECT {columns} FROM {{{{ ref('{DEVELOPMENT_MODEL}') }}}})\n"
            "(SELECT * FROM candidate EXCEPT ALL SELECT * FROM upstream)\n"
            "UNION ALL\n"
            "(SELECT * FROM upstream EXCEPT ALL SELECT * FROM candidate)\n"
        )


def pinned_source():
    source = RETAIL / "database/retail.duckdb"
    if not source.is_file() or sha256(source) != RETAIL_SOURCE_SHA:
        raise ValueError("Pinned Data-Eng-Bench retail snapshot is missing")
    return source


def prepare_upstream_source(database, output):
    script = RETAIL / "fix_data.py"
    if sha256(script) != UPSTREAM_REPAIR_SHA:
        raise ValueError("Retail image preparation script differs from the pinned upstream")
    with (output / "upstream_source_repair.log").open("wb") as log:
        subprocess.run([sys.executable, str(script)], cwd=database.parent,
                       env={**os.environ, "DUCKDB_PATH": str(database.resolve())},
                       stdout=log, stderr=subprocess.STDOUT, timeout=90, check=True)
    with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as db:
        corrected = db.execute("SELECT count(product_id) FROM RAW_SAP.VBAP").fetchone()[0]
    report = {"script_sha256": UPSTREAM_REPAIR_SHA, "non_null_sap_order_line_product_ids": corrected}
    (output / "upstream_source_repair.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def source_catalog():
    with duckdb.connect(str(pinned_source()), read_only=True, config={"enable_external_access": "false"}) as connection:
        return {"snapshot_sha256": RETAIL_SOURCE_SHA, "assets": catalog(connection)}


def configure_seed_schema(project):
    # Keep the upstream source compatibility view in main and let dbt own the seed.
    config_path = project / "dbt_project.yml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    seed = config.setdefault("seeds", {}).setdefault(config["name"], {}).setdefault("product_categories", {})
    seed["+schema"] = "platform_seed"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False, allow_unicode=True), encoding="utf-8")


def add_transaction_time_tests(project):
    directory = project / "tests" / TIME_RULE_PROFILE
    directory.mkdir(parents=True)
    names = set()
    for model in TRANSACTION_MODELS:
        for column, statuses in TRANSACTION_TIME_TESTS.items():
            name = f"{TIME_RULE_PROFILE}_{model}_{column}"
            allowed = ", ".join(f"'{value}'" for value in statuses)
            sql = (
                "{{ config(tags=['" + TIME_RULE_PROFILE + "']) }}\n"
                "SELECT *\n"
                "FROM {{ ref('" + model + "') }}\n"
                f"WHERE lower(trim(status)) IN ({allowed}) AND {column} IS NULL\n"
            )
            (directory / f"{name}.sql").write_text(sql, encoding="utf-8")
            names.add(name)
    return names


def normalize_transaction_status(project, *, add_checks=True):
    names = set()
    for model, (system, source) in TRANSACTION_SOURCES.items():
        path = project / "models/staging" / system / f"{model}.sql"
        original = path.read_text(encoding="utf-8").rstrip().removesuffix(";")
        expression = "trim(status) as status,"
        if original.count(expression) != 1:
            raise ValueError(f"Retail status projection changed upstream: {model}")
        original = original.replace(expression, expression + "\n        status as source_status,", 1)
        normalized = "CASE WHEN lower(trim(status)) = 'c' THEN 'unknown' ELSE status END"
        path.write_text(
            "WITH platform_status_input AS (\n" + original + "\n)\n"
            f"SELECT * REPLACE ({normalized} AS status)\n"
            "FROM platform_status_input\n", encoding="utf-8",
        )
        if not add_checks:
            continue
        name = f"{TIME_RULE_PROFILE}_{model}_status_reconciled"
        names.add(name)
        test = project / "tests" / TIME_RULE_PROFILE / f"{name}.sql"
        with test.open("x", encoding="utf-8") as stream:
            stream.write(
                f"{{{{ config(tags=['{TIME_RULE_PROFILE}']) }}}}\n"
                f"WITH raw_status AS (SELECT order_id, trim(order_number) AS order_number, "
                f"status AS source_status, trim(status) AS status "
                f"FROM {{{{ source('{system}', '{source}') }}}}),\n"
                f"expected AS (SELECT order_id, order_number, source_status, {normalized} AS status FROM raw_status),\n"
                f"observed AS (SELECT order_id, order_number, source_status, status FROM {{{{ ref('{model}') }}}})\n"
                "(SELECT * FROM expected EXCEPT ALL SELECT * FROM observed)\n"
                "UNION ALL\n"
                "(SELECT * FROM observed EXCEPT ALL SELECT * FROM expected)\n"
            )
    return names


def transaction_time_report(connection, manifest, outcomes, test_names, *, normalized=False):
    nodes = manifest["nodes"]
    observed = {
        nodes[result["unique_id"]]["name"]: result for result in outcomes["results"]
        if nodes[result["unique_id"]].get("resource_type") == "test"
    }
    if observed.keys() != test_names or any(item["status"] != "pass" for item in observed.values()):
        raise ValueError("Native dbt did not pass the selected transaction candidate rules")
    models = {
        node["name"]: node for node in nodes.values()
        if node.get("resource_type") == "model" and node["name"] in TRANSACTION_MODELS
    }
    unresolved = {}
    for name in TRANSACTION_MODELS:
        node = models[name]
        relation = ".".join(exp.to_identifier(node[key], quoted=True).sql(dialect="duckdb") for key in ("schema", "alias"))
        status_column = "source_status" if normalized else "status"
        unresolved[name] = connection.execute(
            f"SELECT count(*) FROM {relation} WHERE lower(trim({status_column})) = 'c'"
        ).fetchone()[0]
    return {
        "snapshot_sha256": RETAIL_SOURCE_SHA, "rule_profile": TIME_RULE_PROFILE, "release_eligible": False,
        "tested_statuses": TRANSACTION_TIME_TESTS, "unresolved_status": {"code": "c", "rows_by_model": unresolved},
        "normalized_status": "unknown" if normalized else None,
        "results": outcomes["results"],
    }


def save_model_assets(output, connection, assets, models, *, full, passed):
    records = {}
    for node in models:
        name = f"{node['schema']}.{node['alias']}"
        if name not in assets:
            continue
        columns = assets[name]
        records[name] = {"node": node["unique_id"], "columns": columns}
        if passed and not full:
            records[name]["profile"] = inspect_relation(connection, "retail", name, columns, limit=20)
    (output / "dbt_assets.json").write_text(json.dumps({
        "snapshot_sha256": RETAIL_SOURCE_SHA,
        "version": sha256(output / "manifest.json"),
        "passed": passed,
        "assets": records,
    }, indent=2), encoding="utf-8")


def _build(output, workspace, timeout, full, packages_from, transaction_time_candidate, model_sql,
           duplicate_key_candidate, normalize_order_status, status_key_candidate, integrated_candidate, project_gate,
           source_corrections, model_newline, prepare_warehouse):
    source = pinned_source()
    project = workspace / "dbt_project"
    shutil.copytree(RETAIL / "dbt_models_duckdb", project)
    if full and not prepare_warehouse:
        configure_seed_schema(project)
    test_names = add_transaction_time_tests(project) if transaction_time_candidate else None
    if normalize_order_status:
        test_names.update(normalize_transaction_status(project))
    if integrated_candidate:
        normalize_transaction_status(project, add_checks=False)
    if model_sql is not None:
        add_warehouse_projection(project, model_sql, newline=model_newline)
    replay_tests = (adapt_duplicate_models(project, source, keep_raw_order_status=integrated_candidate)
                    if duplicate_key_candidate else None)
    if status_key_candidate:
        add_status_key_candidate(project, source)
    if integrated_candidate:
        add_status_key_candidate(project, source, replay_applied=True)
    gate_contract = apply_project_release_contract(project) if project_gate else None
    commands = [["deps"]]
    if packages_from is not None:
        pinned = yaml.safe_load((project / "package-lock.yml").read_text(encoding="utf-8"))
        cached = yaml.safe_load((packages_from / "package-lock.yml").read_text(encoding="utf-8"))
        if pinned["packages"] != cached["packages"]:
            raise ValueError("Cached dbt package versions do not match the pinned lock")
        for package in pinned["packages"]:
            name = package["name"]
            source_package = packages_from / "dbt_packages" / name
            if not (source_package / "dbt_project.yml").is_file():
                raise ValueError(f"Cached dbt package is missing: {name}")
            shutil.copytree(source_package, project / "dbt_packages" / name)
        commands.clear()
    database = workspace / "retail.duckdb"
    shutil.copyfile(source, database)
    reference_report = None
    if project_gate:
        reference_report = apply_source_corrections(
            database, REFERENCE_REPAIRS / "corrections.json", REFERENCE_REPAIRS / "review.json", RETAIL_SOURCE_SHA,
        )
        (output / "reference_repair_report.json").write_text(json.dumps(reference_report, indent=2), encoding="utf-8")
    upstream_report = prepare_upstream_source(database, output) if project_gate or prepare_warehouse or not full else None
    correction_report = None
    if source_corrections is not None:
        correction_report = apply_source_corrections(database, *source_corrections, RETAIL_SOURCE_SHA)
        (output / "source_correction_report.json").write_text(json.dumps(correction_report, indent=2), encoding="utf-8")
    profiles = workspace / "profiles"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text(yaml.safe_dump({
        "retail_dw_master": {"target": "dev", "outputs": {"dev": {
            "type": "duckdb", "path": str(database), "threads": 2,
        }}},
    }), encoding="utf-8")
    target = workspace / "dbt_target"
    logs = workspace / "dbt_logs"
    default_executable = ROOT / (".venv-dbt/Scripts/dbt.exe" if os.name == "nt" else ".venv-dbt/bin/dbt")
    executable = os.environ.get("DBT_EXECUTABLE")
    if executable is None:
        from platform_app import store

        executable = store.setting("DBT_EXECUTABLE", str(default_executable))
    params = ["--project-dir", str(project), "--profiles-dir", str(profiles), "--log-path", str(logs)]
    env = os.environ.copy()
    env["DO_NOT_TRACK"] = "1"
    selection = [] if full else ["--select", DEVELOPMENT_MODEL]
    if transaction_time_candidate:
        selection = ["--indirect-selection", "empty", "--select", f"+tag:{TIME_RULE_PROFILE}"]
    if model_sql is not None:
        selection.extend([PROJECTION_MODEL, PROJECTION_CHECK])
    if replay_tests is not None and not full:
        selection = ["--indirect-selection", "empty", "--select", *replay_tests,
                     *(spec["test"] for spec in replay_tests.values())]
    if status_key_candidate:
        selection = ["--indirect-selection", "empty", "--select", LEGACY_STATUS_MODEL, SCOPED_STATUS_MODEL,
                     SCOPED_STATUS_TEST]
    commands.append(["run" if prepare_warehouse else "build", *selection, "--target-path", str(target)])
    with (output / "dbt.log").open("wb") as log:
        for args in commands:
            try:
                returncode = run_dbt_command([executable, *args, *params], cwd=project, output=log,
                                             timeout=timeout, env=env)
            except subprocess.TimeoutExpired:
                (output / "dbt_timeout.json").write_text(json.dumps({
                    "command": args[0], "timeout_seconds": timeout, "release_eligible": False,
                    "snapshot_sha256": RETAIL_SOURCE_SHA,
                }, indent=2), encoding="utf-8")
                copy_dbt_artifacts(target, output)
                raise
            if returncode:
                break
    saved = preserve_dbt_artifacts(target, output)
    if returncode and saved is None:
        return None
    if saved is None:
        raise ValueError("dbt completed without its manifest or results")
    manifest, outcomes = saved
    if status_key_candidate:
        results = {manifest["nodes"][row["unique_id"]]["name"]: row["status"] for row in outcomes["results"]}
        if returncode or results != {LEGACY_STATUS_MODEL: "success", SCOPED_STATUS_MODEL: "success",
                                        SCOPED_STATUS_TEST: "pass"}:
            return None
        return {"snapshot_sha256": RETAIL_SOURCE_SHA, "release_eligible": False,
                "candidate_key": ["entity_scope", "status_code_id"], "results": outcomes["results"]}
    if replay_tests is not None:
        observations = {manifest["nodes"][item["unique_id"]]["name"]: item for item in outcomes["results"]}
        tests = {name: observations.get(spec["test"], {"status": "missing"})
                 for name, spec in replay_tests.items() if not (project_gate and name == LEGACY_STATUS_MODEL)}
        report = {"snapshot_sha256": RETAIL_SOURCE_SHA, "release_eligible": False,
                  "profile": "integrated_source_repairs" if integrated_candidate else "exact_business_row_replays",
                  "tests": tests,
                  "full_project": full, "native_statuses": dict(Counter(item["status"] for item in outcomes["results"])),
                  "built_models": [name for name in replay_tests if observations.get(name, {}).get("status") == "success"],
                  "contracts_sha256": sha256(REPLAY_MODELS)}
        if integrated_candidate:
            report["additional_rule"] = observations.get(SCOPED_STATUS_TEST, {"status": "missing"})
            status_models = {}
            with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as db:
                for name in TRANSACTION_MODELS:
                    if observations.get(name, {}).get("status") != "success":
                        status_models[name] = {"status": "not_built"}
                        continue
                    record = next(node for node in manifest["nodes"].values()
                                  if node.get("resource_type") == "model" and node["name"] == name)
                    relation = ".".join(exp.to_identifier(record[key], quoted=True).sql(dialect="duckdb")
                                        for key in ("schema", "alias"))
                    orders, provenance, errors = db.execute(f"""
                        SELECT count(*), count(*) FILTER (WHERE lower(trim(source_status))='c'),
                               count(*) FILTER (WHERE status IS DISTINCT FROM CASE
                                   WHEN lower(trim(source_status))='c' THEN 'unknown' ELSE trim(source_status) END)
                        FROM {relation}
                    """).fetchone()
                    status_models[name] = {"rows": orders, "raw_c_rows": provenance, "normalization_errors": errors}
            report["normalized_models"] = status_models
            report["release_gate_error"] = dbt_gate_error(report["native_statuses"])
            if gate_contract is not None:
                report["project_contract"] = gate_contract
                report["reference_repairs"] = reference_report
                report["upstream_source_repair"] = upstream_report
                report["event_time_results"] = {
                    name: observations.get(name, {"status": "missing"})
                    for name in gate_contract["event_checks"]
                }
                report["order_status_results"] = {
                    name: observations.get(name, {"status": "missing"})
                    for name in gate_contract["order_status_checks"]
                }
                report["msrp_result"] = observations.get(MSRP_CHECK, {"status": "missing"})
                report["release_eligible"] = report["release_gate_error"] is None
                if correction_report is not None:
                    report["source_corrections"] = correction_report
            if not report["release_gate_error"] and (
                report["additional_rule"]["status"] != "pass"
                or any(item["status"] != "pass" for item in report.get("event_time_results", {}).values())
                or any(item["status"] != "pass" for item in report.get("order_status_results", {}).values())
                or (project_gate and report["msrp_result"]["status"] != "pass")
                or any(item.get("status") == "not_built" or item["normalization_errors"]
                       for item in status_models.values())
            ):
                report["release_gate_error"] = "DBT_DATA_QUALITY"
                report["release_eligible"] = False
            if project_gate:
                built = {item["unique_id"] for item in outcomes["results"] if item["status"] == "success"}
                models = [node for key, node in manifest["nodes"].items()
                          if key in built and node.get("resource_type") == "model"]
                with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as db:
                    save_model_assets(output, db, catalog(db), models, full=True, passed=report["release_eligible"])
        (output / "duplicate_key_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        return report
    succeeded = {result["unique_id"] for result in outcomes["results"] if result["status"] == "success"}
    models = [node for key, node in manifest["nodes"].items()
              if key in succeeded and node.get("resource_type") == "model"]
    passed = returncode == 0 and not (
        full and dbt_gate_error(Counter(result["status"] for result in outcomes["results"]))
    )
    if prepare_warehouse and passed:
        with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as connection:
            save_model_assets(output, connection, catalog(connection), models, full=True, passed=True)
        prepared = output / database.name
        shutil.move(database, prepared)
        return {
            "profile": "upstream_warehouse_preparation", "snapshot_sha256": RETAIL_SOURCE_SHA,
            "prepared_database": prepared.name, "prepared_database_sha256": sha256(prepared),
            "upstream_source_repair": upstream_report,
            "native_statuses": dict(Counter(result["status"] for result in outcomes["results"])),
            "models_materialized": len(models),
        }
    with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as connection:
        assets = catalog(connection)
        save_model_assets(output, connection, assets, models, full=full, passed=passed)
        if not passed:
            return None
        if transaction_time_candidate:
            return transaction_time_report(connection, manifest, outcomes, test_names, normalized=normalize_order_status)
        if full:
            records = {
                node["unique_id"]: {
                    "relation": node["relation_name"],
                    "columns": assets[f"{node['schema']}.{node['alias']}"],
                }
                for node in models if f"{node['schema']}.{node['alias']}" in assets
            }
            return {
                "snapshot_sha256": RETAIL_SOURCE_SHA, "results": outcomes["results"],
                "assets": records,
                "lineage": {node["unique_id"]: node["depends_on"]["nodes"] for node in models},
            }
        node = next(model for model in models if model["name"] == DEVELOPMENT_MODEL)
        identifier = ".".join('"' + item.replace('"', '""') + '"' for item in (node["schema"], node["alias"]))
        rows = connection.execute(f"SELECT count(*) FROM {identifier}").fetchone()[0]
    report = {
        "snapshot_sha256": RETAIL_SOURCE_SHA,
        "results": outcomes["results"],
        "lineage": {node["unique_id"]: node["depends_on"]["nodes"]},
        "asset": node["relation_name"],
        "columns": assets[f"{node['schema']}.{node['alias']}"],
        "rows": rows,
    }
    if model_sql is not None:
        projection = next((model for model in models if model["name"] == PROJECTION_MODEL), None)
        verified = next((row for row in outcomes["results"] if row["status"] == "pass" and
                         manifest["nodes"][row["unique_id"]]["name"] == PROJECTION_CHECK), None)
        if projection is None or verified is None:
            raise ValueError("Retail dbt did not execute and reconcile the checked Warehouse SQL")
        report["candidate_projection"] = {
            "relation": projection["relation_name"], "dbt_test": verified["unique_id"],
            "source_dependencies": projection["depends_on"]["nodes"],
            "sql_sha256": sha256(project / "models/staging/wms" / f"{PROJECTION_MODEL}.sql"),
            "source_sql_sha256": bytes_sha256(model_sql.encode("utf-8")).hexdigest(),
            "release_eligible": False,
        }
        shutil.copyfile(project / "models/staging/wms" / f"{PROJECTION_MODEL}.sql", output / f"{PROJECTION_MODEL}.sql")
    return report


def copy_dbt_artifacts(target, output):
    for name in ("manifest.json", "run_results.json"):
        artifact = target / name
        if artifact.is_file():
            shutil.copyfile(artifact, output / name)


def preserve_dbt_artifacts(target, output):
    copy_dbt_artifacts(target, output)
    manifest_path = output / "manifest.json"
    results_path = output / "run_results.json"
    if manifest_path.is_file() and results_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        outcomes = json.loads(results_path.read_text(encoding="utf-8"))
        evidence = quality_details(manifest, outcomes)
        temporary = output / "dbt_quality.json.tmp"
        temporary.write_text(
            json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8",
        )
        temporary.replace(output / "dbt_quality.json")
        return manifest, outcomes
    return None


def quality_details(manifest, outcomes):
    statuses = Counter(result["status"] for result in outcomes["results"])
    issues = []
    for result in outcomes["results"]:
        if result["status"] in {"success", "pass"}:
            continue
        node = manifest["nodes"].get(result["unique_id"], {})
        test = node.get("test_metadata") or {}
        config = node.get("config") or {}
        meta = config.get("meta") or {}
        dependencies = node.get("depends_on", {}).get("nodes", [])
        release_status = meta.get("platform_rule") == "order_status_unresolved"
        is_test = bool(test) or release_status
        issues.append({
            "unique_id": result["unique_id"],
            "status": result["status"],
            "model": node.get("attached_node") or (dependencies[0] if release_status and len(dependencies) == 1 else None),
            "column": node.get("column_name") or (meta.get("platform_column") if release_status else None),
            "rule": "order_status_unresolved" if release_status else test.get("name"),
            "severity": config.get("severity") if is_test else None,
            "thresholds": {key: config[key] for key in ("warn_if", "error_if") if is_test and key in config},
            "assertion_sql": node.get("compiled_code") if is_test else None,
            "observed_failures": result.get("failures"),
            "execution_time_seconds": result.get("execution_time"),
            "depends_on": dependencies,
            "source_file": node.get("original_file_path"),
            "message": result.get("message"),
        })
    gate_error = dbt_gate_error(statuses)
    return {"statuses": dict(statuses), "issues": issues, "release_gate_error": gate_error}


def dbt_gate_error(statuses):
    if statuses.get("error") or statuses.get("runtime error"):
        return "DBT_BUILD_FAILED"
    if statuses.get("fail"):
        return "DBT_DATA_QUALITY"
    if statuses.get("warn"):
        return "DBT_WARNING_REVIEW_REQUIRED"
    if not statuses or any(status not in {"success", "pass"} for status in statuses):
        return "DBT_INCOMPLETE"
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--full", action="store_true", help="Run the complete pinned dbt project")
    mode.add_argument("--prepare-warehouse", action="store_true", help="Materialize all models using the upstream dbt run")
    mode.add_argument("--transaction-time-candidate", action="store_true", help="Check the six reviewed transaction rules")
    mode.add_argument("--order-status-candidate", action="store_true", help="Exclude ambiguous c from normalized order status")
    mode.add_argument("--status-key-candidate", action="store_true", help="Validate entity-scoped legacy status IDs")
    mode.add_argument("--duplicate-key-candidate", action="store_true", help="Reconcile exact staging row replays")
    mode.add_argument("--full-replay-candidate", action="store_true", help="Run the full suite on the replay repair candidate")
    mode.add_argument("--integrated-candidate", action="store_true", help="Run full dbt with the three Retail repair candidates")
    mode.add_argument("--project-gate", action="store_true", help="Run the full Retail project release contract")
    parser.add_argument("--packages-from", type=Path, help="Previously installed dbt project with matching package lock")
    parser.add_argument("--timeout", type=int)
    parser.add_argument("--source-corrections", type=Path)
    parser.add_argument("--source-review", type=Path)
    args = parser.parse_args()
    if bool(args.source_corrections) != bool(args.source_review):
        parser.error("Supply both --source-corrections and --source-review")
    source_corrections = (args.source_corrections, args.source_review) if args.source_corrections else None
    root = ROOT / "workspaces" / "retail"
    root.mkdir(parents=True, exist_ok=True)
    prefix = ("project-gate-" if args.project_gate else "integrated-" if args.integrated_candidate else
              "prepared-" if args.prepare_warehouse else
              "replay-full-" if args.full_replay_candidate else "full-" if args.full else
              "order-status-" if args.order_status_candidate else
              "status-key-" if args.status_key_candidate else
              "transaction-time-" if args.transaction_time_candidate else
              "duplicate-keys-" if args.duplicate_key_candidate else "candidate-")
    output = Path(mkdtemp(prefix=prefix, dir=root))
    print(output, flush=True)
    timeout = args.timeout if args.timeout is not None else (
        1800 if args.full or args.full_replay_candidate or args.integrated_candidate or args.project_gate
        or args.prepare_warehouse else 900
    )
    result = run_dbt(output, timeout, full=args.full or args.full_replay_candidate, packages_from=args.packages_from,
                     transaction_time_candidate=args.transaction_time_candidate,
                     duplicate_key_candidate=args.duplicate_key_candidate or args.full_replay_candidate,
                     normalize_order_status=args.order_status_candidate, status_key_candidate=args.status_key_candidate,
                     integrated_candidate=args.integrated_candidate, project_gate=args.project_gate,
                     source_corrections=source_corrections, prepare_warehouse=args.prepare_warehouse)
    if result is None:
        raise SystemExit(1)
    (output / "dbt_report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.duplicate_key_candidate and any(row["status"] != "pass" for row in result["tests"].values()):
        raise SystemExit(1)
    if (args.full_replay_candidate or args.integrated_candidate or args.project_gate) and (
        result.get("release_gate_error") or dbt_gate_error(result["native_statuses"])
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
