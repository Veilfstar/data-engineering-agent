"""Compare two populations by declared keys without mutating either input."""

import re
from contextlib import contextmanager
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Literal

import duckdb
from pydantic import Field, model_validator
from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

from platform_app import contract_runner as runner

SCOPE = "reconciliation"
PARSE = "RECONCILIATION_PARSE"
POPULATION = "RECONCILIATION_POPULATION"
SOURCE = "RECONCILIATION_SOURCE"
KEY = "RECONCILIATION_KEY"
COMPARISON = "RECONCILIATION_COMPARISON"
RESULT = "RECONCILIATION_RESULT"
STATUSES = ("MATCHED", "LEFT_ONLY", "RIGHT_ONLY", "MISMATCH", "INVALID_VALUE")
FLOAT_TYPES = {"FLOAT", "DOUBLE"}
DECIMAL_TYPE = re.compile(r"DECIMAL\(\d+,\s*(\d+)\)")
KEY_TYPES = runner.INSTANT_TYPES | {"VARCHAR", "UUID", "BOOLEAN"}
CHECKPOINT_VALIDATOR = (*runner.CHECKPOINT_VALIDATOR, runner.file_sha256(Path(__file__)))


class ReconciliationInput(runner.ContractModel):
    schema_name: str = Field(pattern=runner.NAME)
    table: str = Field(pattern=runner.NAME)
    filters: list[runner.SourceFilter] = Field(default_factory=list, max_length=20)
    min_rows: int = Field(default=1, ge=0)

    @model_validator(mode="after")
    def validate_filters(self):
        if any(rule.relation != "base" for rule in self.filters):
            raise ValueError("Side filters use the base alias within their own input")
        return self


class ComparisonField(runner.ContractModel):
    left: str = Field(pattern=runner.NAME)
    right: str = Field(pattern=runner.NAME)
    tolerance: Decimal | None = Field(default=None, ge=0, max_digits=30, decimal_places=12)
    require_values: bool = False


class GroupGate(runner.ContractModel):
    key_positions: list[int] = Field(min_length=1, max_length=8)
    max_left_only: int = Field(default=0, ge=0)
    max_right_only: int = Field(default=0, ge=0)
    max_mismatched: int = Field(default=0, ge=0)


class ReconciliationContract(runner.ContractModel):
    task: Literal["reconciliation"]
    left: ReconciliationInput
    right: ReconciliationInput
    keys: list[runner.JoinKey] = Field(min_length=1, max_length=8)
    comparisons: dict[str, ComparisonField] = Field(min_length=1, max_length=12)
    max_left_only: int = Field(default=0, ge=0)
    max_right_only: int = Field(default=0, ge=0)
    max_mismatched: int = Field(default=0, ge=0)
    group_gate: GroupGate | None = None
    reject_sample_snapshots: bool = False

    @model_validator(mode="after")
    def validate_names(self):
        if len({key.left.casefold() for key in self.keys}) != len(self.keys) or len(
            {key.right.casefold() for key in self.keys}
        ) != len(self.keys):
            raise ValueError("Key columns must be distinct on each side")
        if any(not re.fullmatch(r"[a-z_][a-z0-9_]{0,47}", name) for name in self.comparisons):
            raise ValueError("Comparison names must be simple lowercase identifiers of at most 48 characters")
        if self.group_gate:
            positions = self.group_gate.key_positions
            if len(set(positions)) != len(positions) or not set(positions) <= set(range(1, len(self.keys) + 1)):
                raise ValueError("Group gate positions must identify distinct declared keys, starting at 1")
        return self

    @property
    def repair_scope(self):
        return SCOPE


def task_scope(cross_file):
    return "cross_file_reconciliation" if cross_file else SCOPE


def approved_guidance(contract, path, *, cross_file=False):
    return runner.approved_scope_guidance(task_scope(cross_file), {PARSE, SOURCE, POPULATION, KEY, COMPARISON, RESULT}, path)


def decimal_scale(kind):
    if runner.INTEGER.fullmatch(kind):
        return 0
    decimal = DECIMAL_TYPE.fullmatch(kind)
    return int(decimal[1]) if decimal else None


def comparison_type(left, right, tolerance):
    if not left or not right:
        return None
    if tolerance is None:
        return "exact" if left == right else None
    if left in FLOAT_TYPES and right in FLOAT_TYPES:
        return "DOUBLE"
    left_scale, right_scale = decimal_scale(left), decimal_scale(right)
    if left_scale is None or right_scale is None:
        return None
    scale = max(left_scale, right_scale, -tolerance.as_tuple().exponent)
    integer_digits = max(0, tolerance.adjusted() + 1) if tolerance else 0
    return f"DECIMAL(37,{scale})" if scale + integer_digits <= 37 else None


def inspect_sources(db, contract, catalogs):
    left = runner.relation_columns(db, contract.left.schema_name, contract.left.table, catalogs["left"])
    right = runner.relation_columns(db, contract.right.schema_name, contract.right.table, catalogs["right"])
    invalid_keys = []
    for key in contract.keys:
        types = (left.get(key.left.lower()), right.get(key.right.lower()))
        kind = types[0]
        if kind != types[1] or not kind or (kind not in KEY_TYPES and decimal_scale(kind) is None):
            invalid_keys.append({"left": key.left, "right": key.right, "types": types})
    types, invalid_comparisons = {}, []
    for name, field in contract.comparisons.items():
        left_type, right_type = left.get(field.left.lower()), right.get(field.right.lower())
        kind = comparison_type(left_type, right_type, field.tolerance)
        if kind is None:
            invalid_comparisons.append({"field": name, "left_type": left_type, "right_type": right_type})
        else:
            types[name] = kind
    invalid_filters = []
    for side, fields, source in (("left", left, contract.left), ("right", right, contract.right)):
        for index, rule in enumerate(source.filters):
            if not runner.supports_filter(fields.get(rule.column.lower()), rule):
                invalid_filters.append({"side": side, "index": index, "column": rule.column})
    return {"invalid_keys": invalid_keys, "invalid_comparisons": invalid_comparisons,
            "invalid_filters": invalid_filters}, types


def population_sql(source, catalog, cross_file):
    parts = (catalog, source.schema_name, source.table)
    table = (".".join(map(runner.identifier, parts)) if cross_file
             else runner.table_name(source.schema_name, source.table, catalog))
    predicate = f" WHERE {runner.conditions_sql(source.filters)}" if source.filters else ""
    return f'SELECT * FROM {table} AS "base"{predicate}'


def check_keys(db, query, keys, minimum):
    columns = ", ".join(map(runner.identifier, keys))
    null_key = " OR ".join(f"{runner.identifier(key)} IS NULL" for key in keys)
    rows, null_rows, duplicate_keys = db.execute(f"""
        WITH population AS ({query}),
             duplicates AS (
                 SELECT {columns} FROM population WHERE NOT ({null_key})
                 GROUP BY {columns} HAVING count(*) > 1
             )
        SELECT count(*), count(*) FILTER (WHERE {null_key}), (SELECT count(*) FROM duplicates)
        FROM population
    """).fetchone()
    return {"rows": rows, "null_key_rows": null_rows, "duplicate_key_groups": duplicate_keys,
            "min_rows": minimum, "passed": rows >= minimum and not null_rows and not duplicate_keys}


def field_sql(field, kind, left, right):
    null_comparison = (f"{left} IS NULL OR {right} IS NULL" if field.require_values
                       else f"({left} IS NULL) <> ({right} IS NULL)")
    if kind == "exact":
        return f"({null_comparison} OR {left} IS DISTINCT FROM {right})", "FALSE"
    if kind == "DOUBLE":
        a, b = f"cast({left} AS DOUBLE)", f"cast({right} AS DOUBLE)"
        invalid = f"NOT isfinite({a}) OR NOT isfinite({b})"
    else:
        a, b = f"try_cast({left} AS {kind})", f"try_cast({right} AS {kind})"
        invalid = f"({left} IS NOT NULL AND {a} IS NULL) OR ({right} IS NOT NULL AND {b} IS NULL)"
    tolerance = f"cast({format(field.tolerance, 'f')} AS {kind})"
    predicate = f"{null_comparison} OR coalesce(abs({a} - {b}) > {tolerance}, FALSE)"
    return f"({predicate})", f"coalesce(({invalid}), FALSE)"


def compile_reconciliation(contract, populations, types):
    q, col = runner.identifier, runner.qualified
    left_key, right_key = col("l", contract.keys[0].left), col("r", contract.keys[0].right)
    matched = f"{left_key} IS NOT NULL AND {right_key} IS NOT NULL"
    columns = [f"{left_key} IS NOT NULL AS has_left", f"{right_key} IS NOT NULL AS has_right"]
    for index, key in enumerate(contract.keys, 1):
        columns.append(f"coalesce({col('l', key.left)}, {col('r', key.right)}) AS {q(f'key_{index}')}")
    for name, field in contract.comparisons.items():
        left, right = col("l", field.left), col("r", field.right)
        diff, invalid = field_sql(field, types[name], left, right)
        columns.extend([
            f"{left} AS {q('left_' + name)}", f"{right} AS {q('right_' + name)}",
            f"CASE WHEN {matched} THEN {diff} END AS {q('diff_' + name)}",
            f"CASE WHEN {matched} THEN {invalid} END AS {q('invalid_' + name)}",
        ])
    keys = " AND ".join(f"{col('l', key.left)} = {col('r', key.right)}" for key in contract.keys)
    mismatch = " OR ".join(q("diff_" + name) for name in contract.comparisons)
    invalid = " OR ".join(q("invalid_" + name) for name in contract.comparisons)
    return f"""WITH left_input AS ({populations["left"]}),
right_input AS ({populations["right"]}),
comparisons AS (
    SELECT {', '.join(columns)}
    FROM left_input AS l FULL OUTER JOIN right_input AS r ON {keys}
)
SELECT *, CASE
    WHEN NOT has_right THEN 'LEFT_ONLY'
    WHEN NOT has_left THEN 'RIGHT_ONLY'
    WHEN {invalid} THEN 'INVALID_VALUE'
    WHEN {mismatch} THEN 'MISMATCH'
    ELSE 'MATCHED'
END AS status
FROM comparisons;
"""


def compare_draft(candidate, expected, catalog, contract):
    if len(candidate) > 24000:
        return {RESULT: []}
    try:
        statements = parse(candidate, read="duckdb")
    except (SqlglotError, RecursionError):
        return {PARSE: []}
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        return {RESULT: []}
    actual, = statements
    wanted, = parse(expected, read="duckdb")
    for query in (actual, wanted):
        runner.normalize_draft(query, catalog)
    if actual == wanted:
        return {}
    observed = {cte.alias_or_name: cte.this for cte in actual.ctes}
    required = {cte.alias_or_name: cte.this for cte in wanted.ctes}
    findings = {}
    for name in ("left_input", "right_input"):
        current = observed.get(name)
        expected_side = required[name]
        if not isinstance(current, exp.Select):
            findings.setdefault(POPULATION, []).append(name)
            continue
        if current.args.get("from_") != expected_side.args.get("from_"):
            findings.setdefault(SOURCE, []).append(name)
        if any(current.args.get(key) != expected_side.args.get(key)
               for key in current.args.keys() | expected_side.args.keys() if key != "from_"):
            findings.setdefault(POPULATION, []).append(name)
    body = observed.get("comparisons")
    expected_body = required["comparisons"]
    if not isinstance(body, exp.Select):
        findings[KEY] = []
        findings[COMPARISON] = list(contract.comparisons)
    else:
        outputs = {expr.alias_or_name: expr for expr in body.expressions}
        expected_outputs = {expr.alias_or_name: expr for expr in expected_body.expressions}
        key_outputs = ["has_left", "has_right", *(f"key_{i}" for i in range(1, len(contract.keys) + 1))]
        if any(body.args.get(key) != expected_body.args.get(key) for key in ("from_", "joins")) or any(
            outputs.get(name) != expected_outputs[name] for name in key_outputs
        ):
            findings[KEY] = []
        fields = [name for name in contract.comparisons if any(
            outputs.get(prefix + name) != expected_outputs[prefix + name]
            for prefix in ("left_", "right_", "diff_", "invalid_")
        )]
        if fields:
            findings[COMPARISON] = fields
        if set(outputs) != set(expected_outputs) or len(body.expressions) != len(expected_body.expressions) or any(
            body.args.get(key) != expected_body.args.get(key)
            for key in body.args.keys() | expected_body.args.keys() if key not in {"from_", "joins", "expressions"}
        ):
            findings[RESULT] = []
    actual.set("with_", None)
    wanted.set("with_", None)
    if actual != wanted or set(observed) != set(required) or not findings:
        findings[RESULT] = []
    return findings


def count_differences(db, sql, contract):
    counts = [f"count(*) FILTER (WHERE status='{status}')" for status in STATUSES]
    for name in contract.comparisons:
        invalid = runner.identifier("invalid_" + name)
        counts.append(f"count(*) FILTER (WHERE {runner.identifier('diff_' + name)} AND NOT {invalid})")
        counts.append(f"count(*) FILTER (WHERE {invalid})")
        counts.append(f"count(*) FILTER (WHERE has_left AND has_right AND NOT {invalid} "
                      f"AND {runner.identifier('left_' + name)} IS NOT NULL "
                      f"AND {runner.identifier('right_' + name)} IS NOT NULL)")
    values = db.execute(f"SELECT {', '.join(counts)} FROM ({sql.strip().removesuffix(';')}) AS output").fetchone()
    summary = dict(zip(STATUSES, values[:len(STATUSES)], strict=True))
    per_field = {}
    for index, name in enumerate(contract.comparisons):
        offset = len(STATUSES) + 3 * index
        different, invalid, comparable = values[offset:offset + 3]
        per_field[name] = {"different_rows": different, "invalid_value_rows": invalid, "comparable_rows": comparable}
    limits = {"LEFT_ONLY": contract.max_left_only, "RIGHT_ONLY": contract.max_right_only,
              "MISMATCH": contract.max_mismatched, "INVALID_VALUE": 0}
    return {"counts": summary, "comparisons": per_field, "limits": limits,
            "passed": all(summary[kind] <= limit for kind, limit in limits.items())}


def preview_differences(db, sql, contract, limit, count):
    keys = [f"key_{i}" for i in range(1, len(contract.keys) + 1)]
    columns = [*keys, "status"]
    for name in contract.comparisons:
        columns.extend(prefix + name for prefix in ("left_", "right_", "diff_", "invalid_"))
    display = ", ".join(f"left(cast({runner.identifier(name)} AS VARCHAR), 256)" for name in columns)
    ordering = ", ".join(map(runner.identifier, keys))
    rows = db.execute(f"""
        SELECT {display} FROM ({sql.strip().removesuffix(';')}) AS output
        WHERE status <> 'MATCHED' ORDER BY status, {ordering} LIMIT ?
    """, [limit]).fetchall()
    return {"columns": columns, "rows": rows, "limited": count > limit, "cell_limit": 256, "total_rows": count}


def check_group_gate(db, sql, gate):
    names = [f"key_{index}" for index in gate.key_positions]
    grouping = ", ".join(names)
    display_keys = ", ".join(f"left(cast({name} AS VARCHAR), 256)" for name in names)
    rows = db.execute(f"""
        WITH differences AS ({sql.strip().removesuffix(';')}),
        groups AS (
            SELECT {grouping},
                count(*) FILTER (WHERE status='LEFT_ONLY') AS left_only,
                count(*) FILTER (WHERE status='RIGHT_ONLY') AS right_only,
                count(*) FILTER (WHERE status='MISMATCH') AS mismatched
            FROM differences GROUP BY {grouping}
        )
        SELECT count(*) OVER (), {display_keys}, left_only, right_only, mismatched
        FROM groups WHERE left_only > ? OR right_only > ? OR mismatched > ?
        ORDER BY {grouping} LIMIT 20
    """, [gate.max_left_only, gate.max_right_only, gate.max_mismatched]).fetchall()
    return {
        "key_positions": gate.key_positions, "limits": gate.model_dump(exclude={"key_positions"}),
        "failed_groups": rows[0][0] if rows else 0,
        "examples": [{"keys": row[1:-3], "left_only": row[-3], "right_only": row[-2], "mismatched": row[-1]} for row in rows],
    }


@contextmanager
def open_sources(database, right_database, *, output=None):
    allowed_output = [str(output) + suffix for suffix in ("", ".wal", ".wal.checkpoint")] if output else []
    if right_database is None:
        connection = (duckdb.connect(str(database.resolve()), read_only=True) if output
                      else runner.open_database(database))
        with connection as db:
            if allowed_output:
                db.execute("SET allowed_paths = ?", [allowed_output])
                db.execute("SET enable_external_access = false")
            catalog = db.execute("SELECT current_database()").fetchone()[0]
            yield db, {"left": catalog, "right": catalog}
        return
    left, right = database.resolve(), right_database.resolve()
    if left == right or (left.is_file() and right.is_file() and left.samefile(right)):
        raise ValueError("Cross-file reconciliation requires two distinct files")
    paths = {"left": str(left), "right": str(right)}
    allowed = [item for path in paths.values() for item in (path, path + ".wal")]
    with duckdb.connect() as db:
        db.execute("SET allowed_paths = ?", [allowed + allowed_output])
        db.execute("SET enable_external_access = false")
        catalogs = {side: f"source_{side}" for side in paths}
        for side, path in paths.items():
            db.execute(f"ATTACH {runner.sql_literal(path)} AS {catalogs[side]} (READ_ONLY)")
        yield db, catalogs


def run(database, contract, candidate, knowledge=None, *, preview_limit=0, right_database=None, preflight=False,
        revision=None, capture_full_result=False, checkpoint_scope=None):
    if not 0 <= preview_limit <= 50:
        raise ValueError("Preview limit must be between 0 and 50")
    if preflight or (revision is None and (contract.reject_sample_snapshots or checkpoint_scope)):
        revision = runner.input_revision(database, contract, candidate, right_database)
    runner.verify_revision(revision, database, contract, candidate, right_database)
    report = {"task": contract.task, "model_calls": 0}
    cross_file = right_database is not None
    left_proof = runner.snapshot_receipt(database)
    proofs = {"left": left_proof, "right": runner.snapshot_receipt(right_database) if cross_file else left_proof}
    if any(proof["mode"] != "local_file" for proof in proofs.values()):
        report["source_captures"] = proofs
    if contract.reject_sample_snapshots and any(proof["mode"] in {"sample", "unverified"} for proof in proofs.values()):
        return report | {"status": "RECONCILIATION_SNAPSHOT_INCOMPLETE"}
    if cross_file:
        report["source_mode"] = "cross_file"
    resumed = []
    with open_sources(database, right_database) as (db, catalogs):
        db.begin()
        catalog = db.execute("SELECT current_database()").fetchone()[0]
        relations = [(catalogs[side], getattr(contract, side).schema_name, getattr(contract, side).table)
                     for side in ("left", "right")]
        checkpoints = runner.task_checkpoints(db, relations, knowledge, checkpoint_scope, revision, CHECKPOINT_VALIDATOR)
        source_checks, types = inspect_sources(db, contract, catalogs)
        report["source_checks"] = source_checks
        if any(source_checks.values()):
            return report | {"status": "SOURCE_CONTRACT_FAILED"}
        populations = {
            side: population_sql(getattr(contract, side), catalogs[side], cross_file)
            for side in ("left", "right")
        }
        input_checks = checkpoints.load("inputs") if checkpoints else None
        if input_checks is None:
            input_checks = {
                "left": check_keys(db, populations["left"], [key.left for key in contract.keys], contract.left.min_rows),
                "right": check_keys(db, populations["right"], [key.right for key in contract.keys], contract.right.min_rows),
            }
            if checkpoints and all(side["passed"] for side in input_checks.values()):
                runner.verify_revision(revision, database, contract, candidate, right_database)
                checkpoints.save("inputs", input_checks)
        else:
            resumed.append("inputs")
        report["reconciliation_inputs"] = input_checks
        if not all(side["passed"] for side in input_checks.values()):
            return report | {"status": "RECONCILIATION_INPUT_FAILED"}
        sql = compile_reconciliation(contract, populations, types)
        findings = compare_draft(candidate, sql, catalog, contract) if candidate else {}
        if preflight:
            guidance = approved_guidance(contract, knowledge, cross_file=cross_file) if knowledge is not None else []
            runner.verify_revision(revision, database, contract, candidate, right_database)
            if resumed:
                report["resumed_stages"] = resumed
            return runner.preflight_result(report, task_scope(cross_file), findings, guidance, candidate, revision)
        output_stage = "output:" + sha256(sql.encode()).hexdigest()
        checks = checkpoints.load(output_stage) if checkpoints else None
        if checks is None:
            checks = count_differences(db, sql, contract)
            if contract.group_gate:
                groups = check_group_gate(db, sql, contract.group_gate)
                checks["group_gate"] = groups
                checks["passed"] = checks["passed"] and groups["failed_groups"] == 0
            if checkpoints and not checks.get("group_gate", {}).get("examples"):
                runner.verify_revision(revision, database, contract, candidate, right_database)
                checkpoints.save(output_stage, checks)
        else:
            resumed.append("output_quality")
        counts = checks["counts"]
        differences = sum(count for name, count in counts.items() if name != "MATCHED")
        preview = preview_differences(db, sql, contract, preview_limit, differences) if preview_limit else None
        captured = runner.capture_result(db, sql, differences_only=True) if capture_full_result else {}
    runner.verify_revision(revision, database, contract, candidate, right_database)
    report.update(
        status="PASSED" if checks["passed"] else "RECONCILIATION_MISMATCH",
        reconciliation=checks, sql=sql,
    )
    insufficient = {COMPARISON} if checks["passed"] and any(
        checks["comparisons"][name]["comparable_rows"] == 0 for name in findings.get(COMPARISON, [])
    ) else set()
    runner.attach_repair_results(report, findings, "recompiled_reconciliation_contract", task_scope(cross_file),
                                 database, knowledge, insufficient_coverage=insufficient, right_database=right_database)
    if resumed:
        report["resumed_stages"] = resumed
    if preview is not None:
        report["preview"] = preview
    report.update(captured)
    return report
