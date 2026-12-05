"""Compile the official Lever staging contract into DuckDB transformations."""

import argparse
from pathlib import Path

import duckdb
import yaml
from sqlglot import exp, parse_one

from platform_app.lever import DATA, DATA_CONTRACT, ROOT, SOURCE, SQL, WORKSPACE, build_warehouse, catalog

BASE_STAGING = {"user", "requisition", "requisition_offer", "requisition_posting"}
ALIASES = {
    "interview": {"interview_id": "id", "creator_user_id": "creator_id", "interview_date": "date"},
    "posting": {"posting_id": "id", "posting_title": "text", "creator_user_id": "creator_id", "owner_user_id": "owner_id"},
    "opportunity_source": {"source_name": "source"},
    "stage": {"stage_id": "id", "stage_name": "text"},
    "opportunity": {
        "opportunity_id": "id", "contact_name": "name", "contact_headline": "headline", "owner_user_id": "owner_id",
        "contact_id": "contact", "contact_location": "location",
        "is_data_protection_contact_allowed": "data_protection_contact_allowed",
        "is_data_protection_store_allowed": "data_protection_store_allowed",
    },
    "application": {
        "application_id": "id", "posting_hiring_manager_user_id": "posting_hiring_manager_id",
        "posting_owner_user_id": "posting_owner_id", "referrer_user_id": "referrer_id",
        "requisition_id": "requisition_for_hire_id",
    },
    "offer": {"offer_id": "id", "creator_user_id": "creator_id"},
    "archive_reason": {"archive_reason_id": "id", "archive_reason_title": "text"},
    "contact_phone": {"phone_number": "value", "phone_type": "type"},
    "feedback_form": {"feedback_form_id": "id", "creator_user_id": "creator_id", "feedback_form_name": "text"},
    "feedback_form_field": {"field_text": "value_text", "field_type": "value_index"},
    "opportunity_stage_history": {"updater_user_id": "updater_id"},
    "resume": {"resume_id": "id"},
}


def identifier(name):
    return exp.to_identifier(name, quoted=True).sql(dialect="duckdb")


def predicate(rule):
    expression = parse_one(rule, read="spark")
    return expression.sql(dialect="duckdb")


def correction(rule, name, expression):
    parsed = parse_one(rule, read="spark")
    if not isinstance(parsed, exp.EQ) or not isinstance(parsed.this, exp.Column) or parsed.this.name != name:
        raise ValueError(f"Unsupported correction for {name}: {rule}")
    right = parsed.expression
    if {column.name for column in right.find_all(exp.Column)} != {name}:
        raise ValueError(f"Correction for {name} reads unexpected columns")
    return right.transform(lambda node: parse_one(expression, read="duckdb") if isinstance(node, exp.Column) else node).sql(
        dialect="duckdb"
    )


def staging_sql(model, columns):
    source = model["source_table"]
    schema_name, source_name = source.split(".")
    normalized = []
    projected = []
    filters = []
    for column in model["columns"]:
        name = column["name"]
        raw = ALIASES.get(source_name, {}).get(name, name)
        if raw not in columns:
            raise ValueError(f"Source mapping is missing for {source}.{raw} -> {name}")
        dtype = exp.DataType.build(column["data_type"], dialect="duckdb").sql(dialect="duckdb")
        value = identifier(raw)
        if dtype == "TIMESTAMP" and columns[raw] == "VARCHAR":
            expression = f"TRY_CAST(regexp_replace({value}, ' ([+-][0-9]{{4}})$', '\\1') AS TIMESTAMPTZ) AT TIME ZONE 'UTC'"
        else:
            expression = f"TRY_CAST({value} AS {dtype})"
        target = identifier(name)
        result = target
        for rule in column.get("validation_rules", []):
            rule_sql = rule["rule"]
            action = rule["on_failure"]
            if action == "correct":
                expression = correction(rule_sql, name, expression)
            elif action == "delete_row":
                filters.append(f"({predicate(rule_sql)}) IS TRUE")
            elif action == "nullify_field":
                result = f"CASE WHEN ({predicate(rule_sql)}) IS TRUE THEN {result} END"
            else:
                raise ValueError(f"Unsupported action {action}")
        normalized.append(f"{expression} AS {target}")
        projected.append(f"{result} AS {target}")
    where = f"\nWHERE {' AND '.join(filters)}" if filters else ""
    return (
        f"CREATE OR REPLACE TABLE staging.{identifier(model['name'])} AS\n"
        f"WITH normalized AS (SELECT {', '.join(normalized)}\n"
        f"FROM {identifier(schema_name)}.{identifier(source_name)})\n"
        f"SELECT {', '.join(projected)} FROM normalized{where};\n"
    )


def opportunity_grain_candidate(sql: str) -> str:
    original = """    SELECT opportunity_id, status
    FROM staging.stg_lever__offer
    QUALIFY row_number() OVER (PARTITION BY candidate_id ORDER BY created_at DESC NULLS LAST, offer_id) = 1
)"""
    candidate = """    SELECT opportunity_id, status
    FROM (
        SELECT opportunity_id, status, created_at, offer_id
        FROM staging.stg_lever__offer
        QUALIFY row_number() OVER (
            PARTITION BY candidate_id ORDER BY created_at DESC NULLS LAST, offer_id
        ) = 1
    ) AS candidate_offers
    QUALIFY row_number() OVER (
        PARTITION BY opportunity_id ORDER BY created_at DESC NULLS LAST, offer_id
    ) = 1
), primary_application AS (
    SELECT details.*
    FROM intermediate.int_lever__opportunity_contact_info AS details
    LEFT JOIN staging.stg_lever__application AS application USING (application_id)
    QUALIFY row_number() OVER (
        PARTITION BY details.opportunity_id
        ORDER BY application.created_at DESC NULLS LAST, details.application_id NULLS LAST
    ) = 1
)"""
    source = "FROM intermediate.int_lever__opportunity_contact_info AS opportunity"
    if sql.count(original) != 1 or sql.count(source) != 1:
        raise ValueError("The opportunity grain proposal no longer matches the baseline SQL")
    return sql.replace(original, candidate).replace(source, "FROM primary_application AS opportunity")


def compile_pipeline(destination: Path, *, review_opportunity_grain=False):
    contract = yaml.safe_load(DATA_CONTRACT.read_text(encoding="utf-8"))
    with duckdb.connect(str(SOURCE), read_only=True, config={"enable_external_access": "false"}) as source:
        sources = catalog(source)
    generated = [
        staging_sql(model, sources[model["source_table"]])
        for model in contract["staging_contract"]["tables"]
        if model["source_table"].split(".")[1] not in BASE_STAGING
    ]
    models = (ROOT / "projects/recruitment/jobs/expanded_models.sql").read_text(encoding="utf-8")
    if review_opportunity_grain:
        models = opportunity_grain_candidate(models)
    destination.write_text("\n".join([SQL.read_text(encoding="utf-8"), *generated, models]), encoding="utf-8")


def main():
    import json

    from platform_app.lever import CORRECTIONS

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--review-opportunity-grain", action="store_true", help="Build an isolated grain proposal")
    args = parser.parse_args()
    candidate = WORKSPACE / ("expanded-grain-review" if args.review_opportunity_grain else "expanded") / "candidate"
    candidate.mkdir(parents=True, exist_ok=True)
    pipeline = candidate / "pipeline.sql"
    compile_pipeline(pipeline, review_opportunity_grain=args.review_opportunity_grain)
    report_path = candidate / "requisition_report.json"
    report = build_warehouse(
        candidate / "lever_expanded.duckdb", report_path, proposal=CORRECTIONS, sql_path=pipeline, verify_expansion=True,
    )
    layers = yaml.safe_load((DATA / "config/layer_dependencies.yaml").read_text(encoding="utf-8"))["layers"]
    report["coverage"] = {
        layer: {
            "built": [name for name in spec["tables"] if f"{layer}.{name}" in report["assets"]],
            "remaining": [name for name in spec["tables"] if f"{layer}.{name}" not in report["assets"]],
        }
        for layer, spec in layers.items()
    }
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print({key: len(value["built"]) for key, value in report["coverage"].items()}, report["status"])
    raise SystemExit(report["status"] != "PASSED")


if __name__ == "__main__":
    main()
