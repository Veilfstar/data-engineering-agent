"""Trace the remaining Retail release failures without changing rows or rules."""

import argparse
import json
from collections import Counter
from pathlib import Path

import duckdb
import yaml
from sqlglot import exp

from platform_app.lever import sha256
from platform_app.retail import (
    MSRP_CHECK, PREVIOUS_REFERENCE_REPAIRS, PROJECT_RELEASE_CONTRACT, REFERENCE_REPAIRS, RETAIL_SOURCE_SHA, TRANSACTION_MODELS,
    TRANSACTION_TIME_TESTS, order_status_scope, pinned_source, release_event_filters, transaction_time_release_filter,
)

OFFICIAL_IMAGE_MANIFEST = "sha256:29bcb90579ecc8fc0dbb0d658b2a938374ac057ff816c78746520d48ed1edb09"
OFFICIAL_BUILD_LAYER = "sha256:a70e2dbfc17f445df8f94783d6fa01b55331db298539840e58ae8b282dab5280"
OFFICIAL_DATABASE_SHA = "cddd207c9bdf2c0e2a85440038a95c8262bb8327f8849bcfee29be4fb24da5ba"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def quoted_identifier(name):
    return exp.to_identifier(name, quoted=True).sql(dialect="duckdb")


def failures(directory):
    return {issue["unique_id"]: issue for issue in read_json(directory / "dbt_quality.json")["issues"]
            if issue["status"] == "fail" or (
                issue["status"] == "warn" and issue["unique_id"].split(".")[2] == MSRP_CHECK
            )}


def origin(manifest, model, column):
    nodes = manifest["nodes"]
    node = nodes.get(model)
    if node is None or not column:
        return None
    if node["name"] == "dim_products" and column == "unit_price":
        node = nodes["model.retail_dw_master.stg_product__products"]
        column = "msrp"
    parents = node["depends_on"]["nodes"]
    if len(parents) != 1 or parents[0] not in manifest["sources"]:
        return None
    source = manifest["sources"][parents[0]]
    return source["schema"], source["identifier"], column


def null_issue(db, observed, source, source_filter=None):
    if source is None:
        return {"cause": "lineage_review_required"}
    schema, table, column = source
    relation = f"{quoted_identifier(schema)}.{quoted_identifier(table)}"
    total, source_count = db.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE {source_filter or 'true'})
        FROM {relation} WHERE {quoted_identifier(column)} IS NULL
    """).fetchone()
    resolved = "source_null_reproduced" if total == observed else "source_count_differs"
    return {"cause": resolved, "source": f"{schema}.{table}", "source_column": column,
            "source_null_rows": source_count, "all_source_null_rows": total, "source_rule_where": source_filter}


def unique_issue(db, issue, source):
    if source is None or issue["model"] != "model.retail_dw_master.stg_legacy__stscod":
        return {"cause": "key_review_required"}
    schema, table, key = source
    relation = f"{quoted_identifier(schema)}.{quoted_identifier(table)}"
    identifier = quoted_identifier(key)
    conflicts = db.execute(f"""
        SELECT {identifier}, list(DISTINCT concat_ws(':', entity_type, status_code, status_name) ORDER BY
                               concat_ws(':', entity_type, status_code, status_name))
        FROM {relation}
        WHERE {identifier} IS NOT NULL
        GROUP BY 1
        HAVING count(DISTINCT row(entity_type, status_code, status_name)) > 1
        ORDER BY 1
    """).fetchall()
    return {"cause": "source_key_conflict", "source": f"{schema}.{table}", "source_column": key,
            "conflicts": [{"key": value, "source_values": values} for value, values in conflicts]}


def history_evidence(db, issues):
    catalog = {}
    for schema, table, column in db.execute("""
        SELECT table_schema, table_name, column_name FROM information_schema.columns
    """).fetchall():
        catalog.setdefault((schema.casefold(), table.casefold()), set()).add(column.casefold())
    comparisons = []
    identity_options = (("_row_hash", "_source_system"), ("_batch_id", "_row_number", "_source_system"))
    for item in issues:
        if item["cause"] != "source_null_reproduced":
            continue
        schema, table = item["source"].split(".")
        column = item["source_column"].casefold()
        source_columns = catalog[schema.casefold(), table.casefold()]
        source = f"{quoted_identifier(schema)}.{quoted_identifier(table)}"
        field = quoted_identifier(column)
        for suffix in ("_hist", "_stg"):
            companion = table + suffix
            other_columns = catalog.get((schema.casefold(), companion.casefold()), set())
            for identity in identity_options:
                if not {*identity, column}.issubset(source_columns & other_columns):
                    continue
                identifiers = ", ".join(map(quoted_identifier, identity))
                other = f"{quoted_identifier(schema)}.{quoted_identifier(companion)}"
                applies = item.get("source_rule_where") or "true"
                possible, controls, disagreements = db.execute(f"""
                    WITH values_by_identity AS (
                        SELECT {identifiers}, min({field}) AS evidence_value
                        FROM {other} WHERE {field} IS NOT NULL
                        GROUP BY ALL HAVING count(DISTINCT {field})=1
                    )
                    SELECT count(*) FILTER (
                               WHERE source.{field} IS NULL AND evidence_value IS NOT NULL AND ({applies})),
                           count(*) FILTER (WHERE source.{field} IS NOT NULL AND evidence_value IS NOT NULL),
                           count(*) FILTER (WHERE source.{field} IS NOT NULL AND evidence_value IS NOT NULL
                               AND cast(source.{field} AS VARCHAR) <> cast(evidence_value AS VARCHAR))
                    FROM {source} AS source LEFT JOIN values_by_identity USING ({identifiers})
                """).fetchone()
                comparisons.append({"test_id": item["test_id"], "companion": f"{schema}.{companion}",
                                    "identity": identity, "missing_rows_matched": possible,
                                    "present_controls": controls, "control_disagreements": disagreements})
    return {"comparisons": comparisons, "rules_with_comparisons": len({row["test_id"] for row in comparisons}),
            "rules_with_possible_values": len({row["test_id"] for row in comparisons if row["missing_rows_matched"]})}


def applied_reference_repairs(candidate):
    report_path = candidate / "reference_repair_report.json"
    if not report_path.is_file():
        return []
    report = read_json(report_path)
    for directory in (REFERENCE_REPAIRS, *PREVIOUS_REFERENCE_REPAIRS):
        corrections = directory / "corrections.json"
        if corrections.is_file() and report["corrections_sha256"] == sha256(corrections):
            return read_json(corrections)["corrections"]
    raise ValueError("Retail reference repair report differs from the checked-in corrections")


def correction_targets(db, issues, applied_repairs=()):
    corrections = []
    unresolved = {}
    repaired = {
        (edit["source"].casefold(), edit["column"].casefold(), tuple(sorted(edit["identity"].items())))
        for edit in applied_repairs
    }
    for item in issues:
        if item["cause"] != "source_null_reproduced":
            continue
        source = item["source"]
        column = item["source_column"]
        schema, table = source.split(".")
        locator = ("product_id",) if source.casefold() == "product.products" else (
            "_source_system", "_batch_id", "_row_number", "_row_hash",
        )
        columns = {row[0].casefold() for row in db.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE lower(table_schema)=lower(?) AND lower(table_name)=lower(?)
        """, [schema, table]).fetchall()}
        key = f"{source}.{column}"
        identifiers = ", ".join(map(quoted_identifier, locator))
        relation = f"{quoted_identifier(schema)}.{quoted_identifier(table)}"
        condition = " AND ".join(f"{quoted_identifier(value)} IS NOT NULL" for value in locator)
        applies = item.get("source_rule_where") or "true"
        field = quoted_identifier(column)
        rows = db.execute(f"""
            SELECT {identifiers} FROM {relation}
            WHERE {condition}
            GROUP BY {identifiers}
            HAVING count(*)=1 AND count({field})=0 AND count(*) FILTER (WHERE {applies})=1
            ORDER BY {identifiers}
        """).fetchall() if set(locator).issubset(columns) else []
        for row in rows:
            identity = dict(zip(locator, row, strict=True))
            if (source.casefold(), column.casefold(), tuple(sorted(identity.items()))) not in repaired:
                corrections.append({"source": source, "column": column, "identity": identity,
                                    "value": None, "evidence": ""})
        missing = item["source_null_rows"] - len(rows)
        if missing:
            alternative, located = alternate_correction_targets(
                db, source, column, relation, applies, columns, locator, set(rows), repaired,
            )
            corrections.extend(alternative)
            if missing > located:
                unresolved[key] = missing - located
    return {"corrections": corrections, "rows_without_unique_identity": unresolved}


def alternate_correction_targets(db, source, column, relation, applies, columns, locator, represented, repaired):
    # These are exact values from the pinned row. Never derive selectors from physical row offsets.
    stable_fields = {"sku", "_loaded_at", "_source_table", "created_at", "updated_at"}
    keys = sorted(name for name in columns if name != column.casefold() and (
        name in locator or name.endswith(("_id", "_code", "_number")) or name in stable_fields
    ))
    if not keys:
        return [], 0
    temporal = {"_loaded_at", "created_at", "updated_at"}
    projection = ", ".join(
        f"CAST({quoted_identifier(key)} AS VARCHAR) AS {quoted_identifier(key)}"
        if key in temporal else quoted_identifier(key) for key in keys
    )
    rows = db.execute(f"""
        SELECT {projection} FROM {relation}
        WHERE {quoted_identifier(column)} IS NULL AND ({applies})
        ORDER BY {', '.join(map(quoted_identifier, keys))}
    """).fetchall()
    targets = []
    located = 0
    for row in rows:
        fields = dict(zip(keys, row, strict=True))
        preferred = tuple(fields.get(key) for key in locator)
        if preferred in represented:
            continue
        if all(value is not None for value in preferred) and (
                source.casefold(), column.casefold(), tuple(sorted(zip(locator, preferred, strict=True)))
        ) in repaired:
            located += 1
            continue
        identity = {key: value for key, value in fields.items()
                    if isinstance(value, (str, int)) and (not isinstance(value, str) or value.strip())}
        if not identity:
            continue
        where = " AND ".join(f"{quoted_identifier(key)}=?" for key in identity)
        if db.execute(f"SELECT count(*) FROM {relation} WHERE {where}", list(identity.values())).fetchone() != (1,):
            continue
        targets.append({"source": source, "column": column, "identity": identity, "value": None, "evidence": ""})
        located += 1
    return targets, located


def review(db, baseline, candidate):
    originals = failures(baseline)
    remaining = failures(candidate)
    manifest = read_json(candidate / "manifest.json")
    restored = Counter((row["source"].casefold(), row["column"].casefold())
                       for row in applied_reference_repairs(candidate))
    contract = yaml.safe_load(PROJECT_RELEASE_CONTRACT.read_text(encoding="utf-8"))
    filters = {(model, column): where for (_, model, column), where in release_event_filters(contract).items()}
    earlier = {key: value for key, value in contract.items() if key != "order_statuses"}
    prior_filters = {(model, column): where for (_, model, column), where in release_event_filters(earlier).items()}
    output = []
    for test_id, issue in remaining.items():
        previous = originals.get(test_id, {}).get("observed_failures")
        source = origin(manifest, issue["model"], issue["column"])
        if issue["rule"] == "not_null":
            node = manifest["nodes"].get(test_id, {})
            source_filter = None
            if node.get("config", {}).get("where"):
                model = manifest["nodes"].get(issue["model"], {}).get("name")
                column = issue["column"]
                declared_where = node["config"]["where"]
                if declared_where in (filters.get((model, column)), prior_filters.get((model, column))):
                    source_filter = declared_where
                elif (model in TRANSACTION_MODELS and column in TRANSACTION_TIME_TESTS
                      and declared_where == transaction_time_release_filter(column)):
                    source_filter = declared_where
                evidence = (null_issue(db, previous, source, source_filter) if source_filter else
                            {"cause": "rule_filter_review_required"})
            else:
                evidence = null_issue(db, previous, source)
        elif issue["rule"] == "unique":
            evidence = unique_issue(db, issue, source)
        elif issue["rule"] == "order_status_unresolved" and source:
            schema, table, column = source
            relation = f"{quoted_identifier(schema)}.{quoted_identifier(table)}"
            codes = db.execute(f"""
                SELECT lower(trim(status)), count(*) FROM {relation}
                WHERE NOT ({order_status_scope()})
                GROUP BY 1 ORDER BY 1 NULLS LAST
            """).fetchall()
            orders = db.execute(f"""
                SELECT order_id, trim(order_number), status, _source_system, _batch_id, _row_number, _row_hash
                FROM {relation} WHERE NOT ({order_status_scope()})
                ORDER BY 4, 5, 6, 7, 1, 2, 3
            """).fetchall()
            evidence = {"cause": "source_status_requires_review", "source": f"{schema}.{table}",
                        "source_column": column, "raw_codes": [{"code": k, "rows": v} for k, v in codes],
                        "raw_orders": [{"order_id": order, "order_number": number, "source_status": status,
                                        "capture": dict(zip(("_source_system", "_batch_id", "_row_number", "_row_hash"),
                                                            capture, strict=True))}
                                       for order, number, status, *capture in orders]}
        else:
            evidence = {"cause": "rule_review_required"}
        if evidence.get("cause") == "source_null_reproduced":
            field = (evidence["source"].casefold(), evidence["source_column"].casefold())
            evidence["reference_restored_rows"] = restored[field]
        output.append({
            "test_id": test_id, "model": issue["model"], "column": issue["column"], "rule": issue["rule"],
            "candidate_status": issue["status"],
            "original_failures": previous, "candidate_failures": issue["observed_failures"], **evidence,
        })
    return {
        "snapshot_sha256": RETAIL_SOURCE_SHA,
        "original_report_sha256": sha256(baseline / "dbt_quality.json"),
        "candidate_report_sha256": sha256(candidate / "dbt_quality.json"),
        "causes": dict(Counter(item["cause"] for item in output)),
        "history_checks": history_evidence(db, output),
        "issues": output,
    }


def compare_official_prebuilt(local, official_path, issues):
    if sha256(official_path) != OFFICIAL_DATABASE_SHA:
        raise ValueError("Retail database differs from the pinned official prebuilt image")
    compared = []
    with duckdb.connect(str(official_path), read_only=True, config={"enable_external_access": "false"}) as official:
        for issue in issues:
            source, column = issue.get("source"), issue.get("source_column")
            if not source or not column or issue["rule"] not in {"not_null", "order_status_unresolved"}:
                raise ValueError(f"No upstream comparison for {issue['test_id']}")
            relation = ".".join(map(quoted_identifier, source.split(".")))
            condition = (f"NOT ({order_status_scope()})" if issue["rule"] == "order_status_unresolved"
                         else f"{quoted_identifier(column)} IS NULL")
            query = f"SELECT count(*), count(*) FILTER (WHERE {condition}) FROM {relation}"
            local_total, local_issues = local.execute(query).fetchone()
            official_total, official_issues = official.execute(query).fetchone()
            compared.append({"test_id": issue["test_id"], "source": source, "column": column,
                             "local_rows": local_total, "local_issues": local_issues,
                             "official_rows": official_total, "official_issues": official_issues})
        sap_count = "SELECT count(product_id) FROM RAW_SAP.VBAP"
        sap_local = local.execute(sap_count).fetchone()[0]
        sap_official = official.execute(sap_count).fetchone()[0]
    return {"local_sha256": RETAIL_SOURCE_SHA, "official_prebuilt_sha256": OFFICIAL_DATABASE_SHA,
            "official_image_manifest": OFFICIAL_IMAGE_MANIFEST, "official_build_layer": OFFICIAL_BUILD_LAYER,
            "candidate_rules_checked": len(compared), "checked_rules": compared,
            "all_counts_match": all(item["local_rows"] == item["official_rows"]
                                    and item["local_issues"] == item["official_issues"] for item in compared),
            "official_sap_product_id_correction": {"local": sap_local, "upstream": sap_official}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--repair-template", type=Path)
    parser.add_argument("--official-prebuilt", type=Path, help="DuckDB extracted from the pinned upstream image")
    parser.add_argument("--official-parity-output", type=Path)
    args = parser.parse_args()
    if bool(args.official_prebuilt) != bool(args.official_parity_output):
        parser.error("--official-prebuilt and --official-parity-output must be provided together")
    source = pinned_source()
    with duckdb.connect(str(source), read_only=True, config={"enable_external_access": "false"}) as db:
        result = review(db, args.baseline, args.candidate)
        targets = (correction_targets(db, result["issues"], applied_reference_repairs(args.candidate))
                   if args.repair_template else None)
        parity = (compare_official_prebuilt(db, args.official_prebuilt, result["issues"])
                  if args.official_prebuilt else None)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2, ensure_ascii=False)
    if parity is not None:
        args.official_parity_output.parent.mkdir(parents=True, exist_ok=True)
        with args.official_parity_output.open("x", encoding="utf-8") as stream:
            json.dump(parity, stream, indent=2, ensure_ascii=False)
    if targets is not None:
        args.repair_template.parent.mkdir(parents=True, exist_ok=True)
        with args.repair_template.open("x", encoding="utf-8") as stream:
            json.dump({
                "snapshot_sha256": RETAIL_SOURCE_SHA, "review_sha256": sha256(args.output), **targets,
            }, stream, indent=2, ensure_ascii=False)
    print(result["causes"])


if __name__ == "__main__":
    main()
