"""Compare the supported Lever source queries using Wren planning and Dosi results."""

import argparse
import base64
import json

import duckdb
import yaml
from sqlglot import exp, parse_one
from wren.engine import WrenEngine

from platform_app.lever import ROOT, SOURCE, SOURCE_HASH, WORKSPACE, sha256


def compare(*, candidate=False, case=None):
    project = ROOT / "projects/recruitment"
    path = project / "subject/semantic_models/lever/requisition.yaml"
    database = SOURCE
    result_path = WORKSPACE / "dosi_source_verification.json"
    dataset_name = "requisitions"
    expected_hash = SOURCE_HASH
    if candidate:
        path = project / "candidate_semantics/requisitions.yaml"
        database = WORKSPACE / "candidate/lever_workbench.duckdb"
        result_path = WORKSPACE / "candidate/dosi_verification.json"
        dataset_name = "requisition_summary"
        build = json.loads((database.parent / "requisition_report.json").read_text(encoding="utf-8-sig"))
        expected_hash = build["database_sha256"]
    if sha256(database) != expected_hash:
        raise RuntimeError("The verified Lever database has changed")
    model = yaml.safe_load(path.read_text(encoding="utf-8"))["semantic_model"][0]
    dataset = next(dataset for dataset in model["datasets"] if dataset["name"] == dataset_name)
    fields = {}
    for field in dataset["fields"]:
        expression = parse_one(field["expression"]["dialects"][0]["expression"], read="duckdb")
        if not isinstance(expression, exp.Column) or expression.table:
            raise ValueError("Wren cross-check only supports direct columns")
        fields[field["name"]] = expression.name
    source_schema, source_table = dataset["source"].split(".")
    manifest = {
        "catalog": "wren",
        "schema": "public",
        "models": [{
            "name": dataset["name"],
            "refSql": exp.select(*(exp.column(column).as_(name) for name, column in fields.items()))
            .from_(exp.Table(this=exp.to_identifier(source_table), db=exp.to_identifier(source_schema)))
            .sql(dialect="duckdb"),
            "columns": [
                {"name": name, "type": "bigint" if name in {"count_postings", "count_offers"} else "varchar"}
                for name in fields
            ],
            "primaryKey": dataset["primary_key"][0],
        }],
    }
    encoded = base64.b64encode(json.dumps(manifest).encode()).decode()
    wren = WrenEngine(manifest_str=encoded, data_source="duckdb", connection_info={}, fallback=False)
    dosi = json.loads(result_path.read_text(encoding="utf-8-sig"))
    cases = dosi["cases"]
    selected = cases if case is None else {case: cases[case]}
    report = {}
    with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as conn:
        for name, evidence in selected.items():
            query = parse_one(evidence["sql"], read="duckdb")
            table = query.find(exp.Table)
            if table is None or f"{table.db}.{table.name}" != dataset["source"]:
                raise ValueError("Wren cross-check only supports the Lever requisition dataset")
            table.set("db", None)
            table.set("this", exp.to_identifier(dataset["name"]))
            for column in query.find_all(exp.Column):
                if column.name in fields.values():
                    logical = next(key for key, value in fields.items() if value == column.name)
                    column.set("this", exp.to_identifier(logical))
            logical_sql = query.sql(dialect="duckdb")
            planned_sql = wren.dry_plan(logical_sql)
            actual = sorted(conn.execute(planned_sql).fetchall(), key=repr)
            expected = sorted(
                (tuple(row[column] for column in evidence["columns"]) for row in evidence["rows"]),
                key=repr,
            )
            report[name] = {"match": actual == expected, "planned_sql": planned_sql, "rows": actual,
                            "columns": evidence["columns"]}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", action="store_true")
    parser.add_argument("--case")
    args = parser.parse_args()
    report = compare(candidate=args.candidate, case=args.case)
    print(json.dumps(report, ensure_ascii=False))
    if not all(case["match"] for case in report.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
