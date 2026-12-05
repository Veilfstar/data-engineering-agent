"""Build the official Quickstart requisition chain on an isolated DuckDB copy."""

import argparse
import hashlib
import json
import os
import re
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import yaml
from sqlglot import exp, parse
from sqlglot.errors import SqlglotError
from sqlglot.lineage import lineage
from sqlglot.optimizer.scope import build_scope

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data/datus-de-lever-quickstart"
SOURCE = DATA / "lever_start.duckdb"
SOURCE_HASH = "093291d6fd53544b2f82ed2d4d2625a3442435df7e604579be365c22b495980c"
def project_directory(project, *, root=ROOT):
    """Resolve persisted workspace IDs to repository directories."""
    return root / "projects" / ("recruitment" if project == "lever" else project)


SQL = ROOT / "projects/recruitment/jobs/daily_lever_requisition_enhanced.sql"
WORKSPACE = ROOT / "workspaces/lever"
MART = "marts.lever__requisition_enhanced"
CORRECTIONS = ROOT / "projects/recruitment/corrections.proposed.json"
DATA_CONTRACT = DATA / "docs/data_contract.yaml"


def sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def catalog(connection):
    rows = connection.execute("""
        SELECT table_schema, table_name, column_name, data_type
        FROM information_schema.columns
        WHERE table_catalog = current_database()
        ORDER BY table_schema, table_name, ordinal_position
    """).fetchall()
    assets = {}
    for schema, table, column, data_type in rows:
        assets.setdefault(f"{schema}.{table}", {})[column] = data_type
    return assets


def rules(contract_path=DATA_CONTRACT, assets=None):
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    selected = {
        "stg_lever__user", "stg_lever__requisition",
        "stg_lever__requisition_offer", "stg_lever__requisition_posting",
    }
    for model in contract["staging_contract"]["tables"]:
        table = model["name"]
        if table not in selected and (assets is None or f"staging.{table}" not in assets):
            continue
        yield from model_constraints("staging", model, "constraints")
    yield "requisition_grain", f"SELECT count(*) - count(distinct requisition_id) FROM {MART}"
    yield "requisition_coverage", f"""
        SELECT count(*) FROM (
            SELECT requisition_id FROM staging.stg_lever__requisition
            EXCEPT SELECT requisition_id FROM {MART}
        )
    """
    yield "requisition_dimensions", f"""
        SELECT count(*) FROM {MART} WHERE requisition_id IS NULL OR status IS NULL
            OR team IS NULL OR location IS NULL
    """
    yield "requisition_timestamp_parse", """
        SELECT count(*) FROM staging.stg_lever__requisition AS s
        JOIN raw.requisition AS r ON s.requisition_id = trim(r.id)
        WHERE r.created_at IS NOT NULL AND s.created_at IS NULL
    """
    for association, count, exists in (
        ("posting", "count_postings", "has_posting"),
        ("offer", "count_offers", "has_offer"),
    ):
        yield f"{association}_reconciliation", f"""
            SELECT count(*) FROM {MART} AS m
            WHERE m.{count} IS DISTINCT FROM (
                SELECT count(*) FROM raw.requisition_{association} AS r
                WHERE trim(r.requisition_id) = m.requisition_id
                  AND nullif(trim(r.{association}_id), '') IS NOT NULL
            ) OR m.{exists} IS DISTINCT FROM (m.{count} > 0)
        """


def model_constraints(layer, model, rules_key):
    table = model["name"]
    for column in model["columns"]:
        name = column["name"]
        identifier = exp.to_identifier(name, quoted=True).sql(dialect="duckdb")
        for constraint in column.get(rules_key, []):
            if constraint == "unique":
                query = f"SELECT count(*) - count(distinct {identifier}) FROM {layer}.{table}"
            elif constraint == "not_null":
                query = f"SELECT count(*) FROM {layer}.{table} WHERE {identifier} IS NULL"
            else:
                raise ValueError(f"Unsupported contract constraint {constraint}")
            yield f"{table}.{name}.{constraint}", query


def expanded_rules(contract_path, assets, connection):
    document = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    types = {}

    def check_fields(asset, model):
        expected = {column["name"] for column in model["columns"]}
        if set(assets[asset]) != expected:
            raise ValueError(f"Field mismatch for {asset}: {expected ^ set(assets[asset])}")
        for column in model["columns"]:
            dtype = column["data_type"]
            if dtype not in types:
                definition = exp.DataType.build(dtype, dialect="duckdb").sql(dialect="duckdb")
                types[dtype] = connection.execute(f"SELECT typeof(CAST(NULL AS {definition}))").fetchone()[0]
            actual = assets[asset][column["name"]]
            if actual.replace(" ", "") != types[dtype].replace(" ", ""):
                raise ValueError(f"Type mismatch for {asset}.{column['name']}: {actual} vs {types[dtype]}")

    for model in document["staging_contract"]["tables"]:
        asset = f"staging.{model['name']}"
        if asset not in assets:
            yield f"{asset}.required_model", "SELECT 1"
        else:
            check_fields(asset, model)
    contract = document["modeling_spec"]
    for layer in ("intermediate", "marts"):
        for model in contract[f"{layer}_models"]:
            qualified = f"{layer}.{model['name']}"
            if qualified not in assets:
                yield f"{qualified}.required_model", "SELECT 1"
                continue
            check_fields(qualified, model)
            yield from model_constraints(layer, model, "tests")


def extract_lineage(statements, assets):
    schema = {}
    for asset, columns in assets.items():
        namespace, table = asset.split(".")
        schema.setdefault(namespace, {})[table] = columns
    result = {}
    for statement in statements:
        if not isinstance(statement, exp.Create) or statement.kind != "TABLE" or statement.expression is None:
            continue
        target = f"{statement.this.db}.{statement.this.name}"
        scope = build_scope(statement.expression)
        tables = sorted({
            f"{source.db}.{source.name}"
            for sub in scope.traverse()
            for _, source in sub.selected_sources.values()
            if isinstance(source, exp.Table) and source.db
        })
        fields = {}
        for column in assets[target]:
            try:
                node = lineage(column, statement.expression, schema=schema, dialect="duckdb")
                fields[column] = {
                    "transform": node.expression.sql(dialect="duckdb"),
                    "sources": sorted({
                        f"{part.expression.db}.{part.expression.name}.{part.name.rsplit('.', 1)[-1]}"
                        for part in node.walk() if isinstance(part.expression, exp.Table)
                    }),
                }
            except (ValueError, LookupError, SqlglotError) as exc:
                fields[column] = {"status": "UNKNOWN", "reason": str(exc)}
        result[target] = {"tables": tables, "columns": fields}
    return result


def field_impact(lineage, asset, column):
    dependents = {}
    unresolved = {}
    for target, edge in lineage.items():
        for name, field in edge["columns"].items():
            output = f"{target}.{name}"
            if field.get("status") == "UNKNOWN":
                for source in edge["tables"]:
                    unresolved.setdefault(source, set()).add(output)
            for source in field.get("sources", ()):
                dependents.setdefault(source, set()).add(output)

    initial = f"{asset}.{column}"
    seen, frontier = {initial}, [initial]
    candidates = set()
    while frontier:
        field = frontier.pop()
        candidates.update(unresolved.get(field.rsplit(".", 1)[0], ()))
        for downstream in dependents.get(field, ()):
            if downstream in seen:
                continue
            seen.add(downstream)
            frontier.append(downstream)
    return sorted(seen - {initial}), sorted(candidates - seen)


def build_warehouse(
    destination: Path, report_path: Path, *, proposal: Path | None = None, approval: Path | None = None,
    sql_path=SQL, contract_path=DATA_CONTRACT,
    verify_expansion=False,
):
    if SOURCE.resolve() in {destination.resolve(), report_path.resolve()}:
        raise ValueError("The pinned source path cannot be a build output")
    if sha256(SOURCE) != SOURCE_HASH:
        raise ValueError("Lever source database does not match the pinned SHA256")
    destination.parent.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    sql = sql_path.read_text(encoding="utf-8")
    statements = parse(sql, read="duckdb")
    approval_record = None
    if approval is not None:
        approval_record = json.loads(approval.read_text(encoding="utf-8"))
        if (
            proposal is None or approval_record.get("decision") != "APPROVED"
            or not approval_record.get("approver") or approval_record.get("proposal_sha256") != sha256(proposal)
        ):
            raise ValueError("Approval must explicitly authorize the exact proposed changes")
    if proposal is not None and approval_record is None and "candidate" not in destination.parts:
        raise ValueError("Proposed source corrections must use an isolated candidate directory")
    with TemporaryDirectory(dir=destination.parent) as temporary:
        db_path = Path(temporary) / "lever.duckdb"
        shutil.copyfile(SOURCE, db_path)
        with duckdb.connect(str(db_path), config={"enable_external_access": "false"}) as connection:
            connection.execute("BEGIN")
            changes = []
            if proposal is not None:
                proposed = json.loads(proposal.read_text(encoding="utf-8"))
                if proposed["source_sha256"] != SOURCE_HASH or proposed["status"] != "PROPOSED":
                    raise ValueError("Proposal does not match the pinned source")
                connection.execute("""
                    CREATE TEMP TABLE requisition_code_corrections (
                        requisition_id VARCHAR PRIMARY KEY, new_code VARCHAR NOT NULL UNIQUE
                    )
                """)
                for change in proposed["changes"]:
                    row = connection.execute(
                        "SELECT requisition_code FROM raw.requisition WHERE id = ?", [change["id"]]
                    ).fetchall()
                    if row != [(change["old_code"],)] or not re.fullmatch(r"REQ-[A-Z0-9-]{1,16}", change["new_code"]):
                        raise ValueError(f"Invalid proposal entry for {change['id']}")
                    if connection.execute("SELECT 1 FROM raw.requisition WHERE requisition_code = ?", [change["new_code"]]).fetchone():
                        raise ValueError(f"Proposed code already exists: {change['new_code']}")
                    connection.execute("INSERT INTO requisition_code_corrections VALUES (?, ?)", [change["id"], change["new_code"]])
                    changes.append(change)
            connection.execute(sql)
            assets = catalog(connection)
            checks = list(rules(contract_path, assets))
            if verify_expansion:
                checks.extend(expanded_rules(contract_path, assets, connection))
            quality = [
                {"id": key, "violations": connection.execute(query).fetchone()[0], "sql": query.strip()}
                for key, query in checks
            ]
            row_count = connection.execute(f"SELECT count(*) FROM {MART}").fetchone()[0]
            report = {
                "source_sha256": SOURCE_HASH,
                "release_eligible": proposal is None or approval_record is not None,
                "proposed_corrections": changes,
                "correction_approval": approval_record,
                "sql_sha256": sha256(sql_path),
                "contract_sha256": sha256(contract_path),
                "runner_sha256": sha256(Path(__file__)),
                "proposal_sha256": sha256(proposal) if proposal else None,
                "row_count": row_count,
                "quality": quality,
                "assets": assets,
                "lineage": extract_lineage(statements, assets),
                "duplicate_requisition_codes": [
                    {"code": code, "requisition_ids": ids}
                    for code, ids in connection.execute("""
                        SELECT requisition_code, list(requisition_id ORDER BY requisition_id)
                        FROM staging.stg_lever__requisition
                        GROUP BY requisition_code HAVING count(*) > 1
                        ORDER BY requisition_code
                    """).fetchall()
                ],
            }
            replay_tables = list(report["lineage"]) if verify_expansion else [MART]
            for index, table in enumerate(replay_tables):
                connection.execute(f"CREATE TEMP TABLE replay_{index} AS SELECT * FROM {table}")
            connection.execute(sql)
            replay_differences = {
                table: connection.execute(f"""
                    SELECT count(*) FROM (
                        (SELECT * FROM replay_{index} EXCEPT ALL SELECT * FROM {table})
                        UNION ALL
                        (SELECT * FROM {table} EXCEPT ALL SELECT * FROM replay_{index})
                    )
                """).fetchone()[0]
                for index, table in enumerate(replay_tables)
            }
            differences = sum(replay_differences.values())
            report["rerun_differences"] = differences
            if verify_expansion:
                report["rerun_by_model"] = replay_differences
            if differences or any(rule["violations"] for rule in quality):
                report["status"] = "FAILED"
                report["release_eligible"] = False
            else:
                report["status"] = "PASSED"
                connection.execute("COMMIT")
                connection.execute("CHECKPOINT")
        if sha256(SOURCE) != SOURCE_HASH:
            raise RuntimeError("Lever source SHA256 changed during the build")
        if report["status"] == "PASSED":
            report["database_sha256"] = sha256(db_path)
            os.replace(db_path, destination)
        temporary_report = Path(temporary) / "report.json"
        temporary_report.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary_report, report_path)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", action="store_true", help="Initialize the independent source copy used by Datus")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--candidate", action="store_true", help="Check the unapproved coding proposal on a separate copy")
    mode.add_argument("--approved", type=Path, help="Separate approval document for confirmed coding changes")
    args = parser.parse_args()
    if args.agent:
        destination = WORKSPACE / "agent/lever_agent.duckdb"
        if sha256(SOURCE) != SOURCE_HASH:
            raise ValueError("Lever source database does not match the pinned SHA256")
        if destination.is_file() and sha256(destination) == SOURCE_HASH:
            print("Datus source copy already initialized")
            return
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb") as output, SOURCE.open("rb") as source:
            shutil.copyfileobj(source, output)
        print("Datus source copy initialized")
        return
    destination = WORKSPACE / "lever_workbench.duckdb"
    report_path = WORKSPACE / "requisition_report.json"
    proposal = None
    if args.candidate:
        destination = WORKSPACE / "candidate/lever_workbench.duckdb"
        report_path = WORKSPACE / "candidate/requisition_report.json"
        proposal = CORRECTIONS
    if args.approved:
        proposal = CORRECTIONS
    report = build_warehouse(destination, report_path, proposal=proposal, approval=args.approved)
    print(f"{report['status']} | {report['row_count']} requisitions | {len(report['quality'])} checks")
    if report["status"] != "PASSED":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
