"""Validate and repair data tasks expressed as portable DuckDB contracts."""

import argparse
import json
import math
import os
import re
import sqlite3
from contextlib import closing
from datetime import date
from difflib import get_close_matches
from hashlib import sha256
from pathlib import Path
from threading import Timer
from typing import Literal, get_args
from uuid import UUID

import duckdb
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

from platform_app.contract_checkpoints import ContractCheckpoints
from platform_app.lever import ROOT, sha256 as file_sha256
from platform_app.model_projection import validate_projection

DEFAULT_KNOWLEDGE = ROOT / "workspaces/knowledge/contract-repairs.sqlite3"
DATASET_DIRECTORY = ROOT / "workspaces/contract-datasets"
NAME = r"^[A-Za-z_][A-Za-z0-9_]*$"
INTEGER = re.compile(r"U?(?:TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)")
NUMERIC = re.compile(r"U?(?:TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)|DECIMAL\(\d+,\d+\)|FLOAT|DOUBLE")
COMPARISONS = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
NULL_OPERATORS = {"is_null": "IS NULL", "not_null": "IS NOT NULL"}
CALENDAR_TYPES = {"DATE", "TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}
INSTANT_TYPES = CALENDAR_TYPES | {"TIMESTAMP WITH TIME ZONE"}
RepairScope = Literal[
    "projection", "filtered_projection", "joined_projection", "aggregate", "grouped_aggregate", "conditional_aggregate",
    "ratio_aggregate", "period_comparison", "temporal_join", "reconciliation", "cross_file_reconciliation",
]
PERIOD_COUNTS = ("baseline_rows", "comparison_rows")
CHECKPOINT_VALIDATOR = (duckdb.__version__, file_sha256(Path(__file__)))


class ContractModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ProjectionField(ContractModel):
    source: str | None = Field(default=None, pattern=NAME)
    relation: str = Field(default="base", pattern=NAME)
    trim: bool = False
    aggregate: Literal["count_rows", "count", "count_distinct", "sum", "avg", "min", "max"] | None = None
    zero_if_empty: bool = False
    conditions: list["SourceFilter"] = Field(default_factory=list, max_length=8)

    @model_validator(mode="after")
    def validate_source(self):
        if (self.source is None) != (self.aggregate == "count_rows"):
            raise ValueError("Only count_rows omits a source field")
        if self.trim and self.aggregate:
            raise ValueError("TRIM is supported for direct fields")
        if self.zero_if_empty and self.aggregate != "sum":
            raise ValueError("zero_if_empty is supported for sum outputs")
        if self.conditions and not self.aggregate:
            raise ValueError("Only aggregate outputs support metric conditions")
        return self


class JoinKey(ContractModel):
    left: str = Field(pattern=NAME)
    right: str = Field(pattern=NAME)


class JoinValidity(ContractModel):
    event_time: str = Field(pattern=NAME)
    valid_from: str = Field(pattern=NAME)
    valid_to: str = Field(pattern=NAME)

    @model_validator(mode="after")
    def distinct_bounds(self):
        if self.valid_from.casefold() == self.valid_to.casefold():
            raise ValueError("Validity start and end must use distinct columns")
        return self


class JoinContract(ContractModel):
    schema_name: str = Field(pattern=NAME)
    table: str = Field(pattern=NAME)
    alias: str = Field(pattern=NAME)
    left_alias: str = Field(default="base", pattern=NAME)
    kind: Literal["left", "inner"] = "left"
    keys: list[JoinKey] = Field(min_length=1, max_length=8)
    require_match: bool = False
    validity: JoinValidity | None = None


Scalar = str | bool | int | float


class SourceFilter(ContractModel):
    relation: str = Field(default="base", pattern=NAME)
    column: str = Field(pattern=NAME)
    op: Literal["eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in", "is_null", "not_null"]
    values: list[Scalar] = Field(default_factory=list, max_length=30)

    @model_validator(mode="after")
    def validate_values(self):
        size = len(self.values)
        if self.op in NULL_OPERATORS:
            valid = size == 0
        elif self.op in COMPARISONS:
            valid = size == 1
        else:
            valid = size > 0
        if not valid:
            raise ValueError("Incorrect number of values for filter operator")
        if any(
            (isinstance(value, str) and (len(value) > 256 or "\x00" in value))
            or (type(value) is float and not math.isfinite(value))
            or (type(value) is int and abs(value) >= 10**38)
            for value in self.values
        ):
            raise ValueError("Filter value exceeds the supported range")
        return self


class MetricCheck(ContractModel):
    left: str = Field(pattern=NAME)
    op: Literal["eq", "ne", "gt", "gte", "lt", "lte"]
    right: str = Field(pattern=NAME)
    allow_null: bool = False


class RatioMetric(ContractModel):
    numerator: str = Field(pattern=NAME)
    denominator: str = Field(pattern=NAME)
    zero_denominator: Literal["null", "zero", "fail"]
    unit: Literal["fraction", "percent"] = "fraction"


class DateWindow(ContractModel):
    start: date
    end: date

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.start >= self.end:
            raise ValueError("A date window must start before its exclusive end")
        return self


class PeriodComparison(ContractModel):
    column: str = Field(pattern=NAME)
    baseline: DateWindow
    comparison: DateWindow
    metrics: list[str] = Field(min_length=1, max_length=12)
    require_both: bool = True

    @model_validator(mode="after")
    def validate_periods(self):
        if self.baseline.end > self.comparison.start:
            raise ValueError("Baseline must finish before or at the start of the comparison period")
        if len(set(self.metrics)) != len(self.metrics):
            raise ValueError("Period metrics must be distinct")
        return self

    @property
    def metric_names(self):
        return [f"{metric}_{suffix}" for metric in self.metrics for suffix in ("baseline", "comparison", "delta")]

    @property
    def outputs(self):
        return [*PERIOD_COUNTS, *self.metric_names]


class ProjectionContract(ContractModel):
    schema_name: str = Field(pattern=NAME)
    table: str = Field(pattern=NAME)
    fields: dict[str, ProjectionField] = Field(min_length=1, max_length=64)
    grain: list[str] = Field(default_factory=list)
    not_null: list[str] = Field(default_factory=list)
    joins: list[JoinContract] = Field(default_factory=list, max_length=6)
    group_by: list[str] = Field(default_factory=list)
    filters: list[SourceFilter] = Field(default_factory=list, max_length=20)
    min_input_rows: int = Field(default=0, ge=0)
    min_rows: int = Field(default=0, ge=0)
    metric_checks: dict[str, MetricCheck] = Field(default_factory=dict, max_length=20)
    ratios: dict[str, RatioMetric] = Field(default_factory=dict, max_length=16)
    periods: PeriodComparison | None = None

    @model_validator(mode="after")
    def validate_fields(self):
        if any(not re.fullmatch(r"[a-z_][a-z0-9_]*", name) for name in self.output_names):
            raise ValueError("Output names must be simple lowercase SQL identifiers")
        if len(set(self.output_names)) != len(self.output_names):
            raise ValueError("Base, ratio and period output names must be distinct")
        for group, valid_fields in ((self.grain, self.fields), (self.not_null, self.output_names)):
            if len(group) != len(set(group)) or not set(group).issubset(valid_fields):
                raise ValueError("Grain and required fields must refer to distinct output fields")
        known = {"base"}
        for join in self.joins:
            if join.left_alias not in known or join.alias.lower() in {name.lower() for name in known}:
                raise ValueError("Join aliases must be unique and their left inputs must already exist")
            left = {key.left.lower() for key in join.keys}
            right = {key.right.lower() for key in join.keys}
            if len(left) != len(join.keys) or len(right) != len(join.keys):
                raise ValueError("Join key columns must not be repeated")
            known.add(join.alias)
        if any(field.relation not in known for field in self.fields.values()):
            raise ValueError("Output fields must refer to known relation aliases")
        if any(rule.relation != "base" for rule in self.filters):
            raise ValueError("Source filters must refer to the base relation")
        if any(rule.relation not in known for field in self.fields.values() for rule in field.conditions):
            raise ValueError("Metric conditions must refer to known relation aliases")
        numeric_metrics = {
            name for name, field in self.fields.items()
            if field.aggregate in {"count_rows", "count", "count_distinct", "sum", "avg"}
        }
        for ratio in self.ratios.values():
            if not {ratio.numerator, ratio.denominator} <= numeric_metrics:
                raise ValueError("Ratios must reference numeric base aggregates")
        comparable = numeric_metrics | self.ratios.keys()
        if self.periods:
            if not set(self.periods.metrics) <= numeric_metrics:
                raise ValueError("Period metrics must reference numeric base aggregates")
            comparable.update(self.periods.outputs)
        for name, check in self.metric_checks.items():
            if not re.fullmatch(NAME, name) or check.left == check.right or not {check.left, check.right} <= comparable:
                raise ValueError("Metric checks require a simple name and two distinct numeric outputs")
        dimensions = {name for name, field in self.fields.items() if not field.aggregate}
        if self.aggregated:
            if len(set(self.group_by)) != len(self.group_by) or set(self.group_by) != dimensions:
                raise ValueError("All nonaggregate outputs must be listed exactly once in group_by")
            if self.grain and set(self.grain) != dimensions:
                raise ValueError("Aggregate grain must match the grouping fields")
        elif self.group_by:
            raise ValueError("group_by requires an aggregate metric")
        return self

    @property
    def aggregated(self):
        return any(field.aggregate for field in self.fields.values())

    @property
    def relational(self):
        return bool(self.joins or self.aggregated or self.filters)

    @property
    def relation(self):
        return f"{self.schema_name}.{self.table}"

    @property
    def output_names(self):
        return [*self.fields, *self.ratios, *(self.periods.outputs if self.periods else [])]

    @property
    def repair_scope(self) -> RepairScope:
        if any(join.validity for join in self.joins):
            return "temporal_join"
        if self.periods:
            return "period_comparison"
        if self.ratios:
            return "ratio_aggregate"
        if any(field.conditions for field in self.fields.values()):
            return "conditional_aggregate"
        if self.aggregated:
            return "grouped_aggregate" if self.group_by else "aggregate"
        if self.joins:
            return "joined_projection"
        return "filtered_projection" if self.filters else "projection"

    @property
    def mapping(self):
        return {name: (field.source.lower(), field.trim) for name, field in self.fields.items()}


def identifier(value):
    return '"' + value.replace('"', '""') + '"'


def compile_projection(contract):
    projections = []
    for output, field in contract.fields.items():
        expression = identifier(field.source)
        if field.trim:
            expression = f"trim({expression})"
        projections.append(f"{expression} AS {identifier(output)}")
    source = ".".join(identifier(part) for part in (contract.schema_name, contract.table))
    return validate_projection(f"SELECT {', '.join(projections)} FROM {source}", contract.relation, contract.mapping)


def qualified(alias, column):
    return f"{identifier(alias)}.{identifier(column)}"


def table_name(schema, table, catalog):
    parts = (catalog, schema, table) if catalog and catalog.casefold() == schema.casefold() else (schema, table)
    return ".".join(map(identifier, parts))


def join_condition(join):
    predicates = [f"{qualified(join.left_alias, key.left)} = {qualified(join.alias, key.right)}"
                  for key in join.keys]
    if join.validity:
        time = qualified(join.left_alias, join.validity.event_time)
        start = qualified(join.alias, join.validity.valid_from)
        end = qualified(join.alias, join.validity.valid_to)
        predicates.extend([f"isfinite({time})", f"{time} >= {start}", f"({time} < {end} OR {end} IS NULL)"])
    return " AND ".join(predicates)


def input_relation(contract, catalog):
    return f"{table_name(contract.schema_name, contract.table, catalog)} AS {identifier('base')}"


def join_clause(join, catalog):
    return (f" {join.kind.upper()} JOIN {table_name(join.schema_name, join.table, catalog)} AS {identifier(join.alias)}"
            f" ON {join_condition(join)}")


def sql_literal(value):
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if type(value) is bool:
        return "TRUE" if value else "FALSE"
    return str(value)


def conditions_sql(rules):
    predicates = []
    for rule in rules:
        column = qualified(rule.relation, rule.column)
        if rule.op in NULL_OPERATORS:
            predicate = f"{column} {NULL_OPERATORS[rule.op]}"
        elif rule.op in COMPARISONS:
            predicate = f"{column} {COMPARISONS[rule.op]} {sql_literal(rule.values[0])}"
        else:
            operator = "IN" if rule.op == "in" else "NOT IN"
            predicate = f"{column} {operator} ({', '.join(map(sql_literal, rule.values))})"
        predicates.append(predicate)
    return " AND ".join(predicates)


def period_predicate(periods, window):
    column = qualified("base", periods.column)
    return f"{column} >= DATE '{window.start.isoformat()}' AND {column} < DATE '{window.end.isoformat()}'"


def where_clause(contract):
    predicates = [conditions_sql(contract.filters)] if contract.filters else []
    if contract.periods:
        periods = contract.periods
        baseline = period_predicate(periods, periods.baseline)
        comparison = period_predicate(periods, periods.comparison)
        predicates.append(f"(({baseline}) OR ({comparison}))")
    return " WHERE " + " AND ".join(predicates) if predicates else ""


def metric_sql(field, period_condition=None):
    if field.aggregate == "count_rows":
        expression = "count(*)"
    else:
        expression = qualified(field.relation, field.source)
        if field.trim:
            expression = f"trim({expression})"
        if field.aggregate == "count_distinct":
            expression = f"count(DISTINCT {expression})"
        elif field.aggregate:
            expression = f"{field.aggregate}({expression})"
    predicates = [conditions_sql(field.conditions)] if field.conditions else []
    if period_condition:
        predicates.append(period_condition)
    if predicates:
        expression += f" FILTER (WHERE {' AND '.join(predicates)})"
    if field.zero_if_empty:
        expression = f"coalesce({expression}, 0)"
    return expression


def compile_relational(contract, catalog=None):
    expressions = {name: metric_sql(field) for name, field in contract.fields.items()}
    if contract.periods:
        periods = contract.periods
        for label, window in (("baseline", periods.baseline), ("comparison", periods.comparison)):
            predicate = period_predicate(periods, window)
            expressions[f"{label}_rows"] = f"count(*) FILTER (WHERE {predicate})"
            for name in periods.metrics:
                expressions[f"{name}_{label}"] = metric_sql(contract.fields[name], predicate)
    select = ", ".join(f"{expression} AS {identifier(name)}" for name, expression in expressions.items())
    group = " GROUP BY " + ", ".join(expressions[name] for name in contract.group_by) if contract.group_by else ""
    joins = "".join(join_clause(join, catalog) for join in contract.joins)
    aggregation = f"SELECT {select} FROM {input_relation(contract, catalog)}{joins}{where_clause(contract)}{group}"
    if not contract.ratios and not contract.periods:
        return aggregation + ";\n"
    outputs = [qualified("metrics", name) for name in contract.fields]
    for name, ratio in contract.ratios.items():
        numerator = qualified("metrics", ratio.numerator)
        denominator = qualified("metrics", ratio.denominator)
        expression = f"({numerator} / nullif({denominator}, 0))"
        if ratio.unit == "percent":
            expression += " * 100.0"
        if ratio.zero_denominator == "zero":
            expression = f"case when {denominator} = 0 and {numerator} is not null then 0.0 else {expression} end"
        outputs.append(f"{expression} AS {identifier(name)}")
    if contract.periods:
        outputs.extend(qualified("metrics", name) for name in PERIOD_COUNTS)
        for name in contract.periods.metrics:
            baseline = period_value(name, "baseline")
            comparison = period_value(name, "comparison")
            for suffix, expression in (("baseline", baseline), ("comparison", comparison),
                                       ("delta", f"({comparison}) - ({baseline})")):
                outputs.append(f"{expression} AS {identifier(f'{name}_{suffix}')}")
    return f"SELECT {', '.join(outputs)} FROM ({aggregation}) AS {identifier('metrics')};\n"


def period_value(name, period):
    count = qualified("metrics", f"{period}_rows")
    value = qualified("metrics", f"{name}_{period}")
    return f"case when {count} > 0 then {value} end"


def compare_draft(candidate, expected, catalog, contract):
    if len(candidate) > 24000:
        return {"RELATIONAL_OUTPUT_CONTRACT": []}
    try:
        original = parse(candidate, read="duckdb")
    except (SqlglotError, RecursionError):
        return {"RELATIONAL_PARSE": []}
    wanted, = parse(expected, read="duckdb")
    if len(original) != 1 or not isinstance(original[0], exp.Select):
        return {"RELATIONAL_OUTPUT_CONTRACT": []}
    actual = original[0]
    for query in (wanted, actual):
        normalize_draft(query, catalog)
    if contract.ratios or contract.periods:
        return compare_derived_query(actual, wanted, contract)
    return compare_query_body(actual, wanted, contract)


def sort_conjunction(expression, key):
    predicate = expression.args.get(key)
    if isinstance(predicate, exp.And):
        terms = sorted(predicate.flatten(), key=lambda term: term.sql(dialect="duckdb"))
        expression.set(key, exp.and_(*terms, wrap=False))


def normalize_draft(query, catalog):
    for table in query.find_all(exp.Table):
        if table.catalog.casefold() == catalog.casefold():
            table.set("catalog", None)
    for column in query.find_all(exp.Identifier):
        column.set("this", column.name.lower())
        column.set("quoted", False)
    for condition in query.find_all(exp.Where):
        sort_conjunction(condition, "this")
    for join in query.find_all(exp.Join):
        sort_conjunction(join, "on")


def compare_derived_query(actual, wanted, contract):
    derived = {}
    if contract.ratios:
        derived["RATIO_CONTRACT"] = list(contract.ratios)
    if contract.periods:
        derived["PERIOD_COMPARISON_CONTRACT"] = contract.periods.outputs
    derived_names = {name for names in derived.values() for name in names}
    actual_source = actual.args.get("from_")
    actual_input = actual_source.this if actual_source else None
    wanted_input = wanted.args["from_"].this
    if not isinstance(actual_input, exp.Subquery) or not isinstance(actual_input.this, exp.Select):
        return derived | compare_query_body(actual, wanted_input.this, contract)
    actual_outputs = {output.alias_or_name: output for output in actual.expressions}
    wanted_outputs = {output.alias_or_name: output for output in wanted.expressions}
    findings = {}
    for code, names in derived.items():
        affected = [name for name in names if actual_outputs.get(name) != wanted_outputs[name]]
        if affected:
            findings[code] = affected
    current_body, canonical_body = actual_input.this.copy(), wanted_input.this.copy()
    if contract.periods:
        code = "PERIOD_COMPARISON_CONTRACT"
        affected = set(findings.get(code, []))
        affected.update(compare_period_inputs(current_body, canonical_body, contract.periods))
        if affected:
            findings[code] = [name for name in contract.periods.outputs if name in affected]
    findings.update(compare_query_body(current_body, canonical_body, contract))
    actual_base = [output for output in actual.expressions if output.alias_or_name not in derived_names]
    wanted_base = [output for output in wanted.expressions if output.alias_or_name not in derived_names]
    outside = {key for key in actual.args.keys() | wanted.args.keys() if key not in {"from_", "expressions"}
               and actual.args.get(key) != wanted.args.get(key)}
    if (actual_base != wanted_base or outside or actual_input.alias != wanted_input.alias
            or len(actual.expressions) != len(wanted.expressions)
            or (actual != wanted and not findings)):
        findings["RELATIONAL_OUTPUT_CONTRACT"] = []
    return findings


def compare_period_inputs(actual, wanted, periods):
    inner_names = set(periods.outputs)
    expected_outputs = {item.alias_or_name: item for item in wanted.expressions if item.alias_or_name in inner_names}
    actual_outputs = {item.alias_or_name: item for item in actual.expressions if item.alias_or_name in inner_names}
    affected = {name for name, item in expected_outputs.items() if actual_outputs.get(name) != item}
    for query in (actual, wanted):
        query.set("expressions", [item for item in query.expressions if item.alias_or_name not in inner_names])
    actual_window = remove_period_window(actual, periods.column.lower())
    expected_window = remove_period_window(wanted, periods.column.lower())
    if actual_window != expected_window or affected.intersection(PERIOD_COUNTS):
        return set(periods.outputs)
    for name in periods.metrics:
        if f"{name}_baseline" in affected or f"{name}_comparison" in affected:
            affected.add(f"{name}_delta")
    return affected


def remove_period_window(query, column):
    where = query.args.get("where")
    if where is None:
        return None
    terms = list(where.this.flatten()) if isinstance(where.this, exp.And) else [where.this]
    for index, term in enumerate(terms):
        node = term.unnest()
        if isinstance(node, exp.Or) and {field.name for field in node.find_all(exp.Column)} == {column}:
            terms.pop(index)
            query.set("where", exp.Where(this=exp.and_(*terms, wrap=False)) if terms else None)
            return node
    return None


def join_findings(actual, wanted, temporal_aliases):
    current = actual.args.get("joins") or []
    expected = wanted.args.get("joins") or []
    if current == expected:
        return {}
    findings = {}
    for alias in temporal_aliases:
        # Include position because a chained join can depend on an earlier alias.
        actual_matches = [(i, join) for i, join in enumerate(current) if join.this.alias_or_name == alias]
        expected_matches = [(i, join) for i, join in enumerate(expected) if join.this.alias_or_name == alias]
        if actual_matches != expected_matches:
            findings.setdefault("TEMPORAL_JOIN_CONTRACT", []).append(alias)
    plain_current = [join for join in current if join.this.alias_or_name not in temporal_aliases]
    plain_expected = [join for join in expected if join.this.alias_or_name not in temporal_aliases]
    if plain_current != plain_expected or not findings:
        findings["JOIN_CONTRACT"] = []
    return findings


def compare_query_body(actual, wanted, contract):
    if actual == wanted:
        return {}
    findings = join_findings(actual, wanted, [join.alias.lower() for join in contract.joins if join.validity])
    actual_measures = [output for output in actual.expressions if output.find(exp.AggFunc)]
    wanted_measures = [output for output in wanted.expressions if output.find(exp.AggFunc)]
    actual_filters = {output.alias_or_name: tuple(item.expression for item in output.find_all(exp.Filter))
                      for output in actual_measures if output.find(exp.Filter)}
    wanted_filters = {output.alias_or_name: tuple(item.expression for item in output.find_all(exp.Filter))
                      for output in wanted_measures if output.find(exp.Filter)}
    changed_metric_filters = sorted(name for name in actual_filters.keys() | wanted_filters.keys()
                                    if actual_filters.get(name) != wanted_filters.get(name))
    if changed_metric_filters:
        findings["METRIC_FILTER_CONTRACT"] = changed_metric_filters
    actual_core = [output.transform(remove_measure_filter) for output in actual_measures]
    wanted_core = [output.transform(remove_measure_filter) for output in wanted_measures]
    fields = {
        "JOIN_CONTRACT": {"from_"},
        "FILTER_CONTRACT": {"where", "having", "qualify"},
        "AGGREGATION_CONTRACT": {"group"},
    }
    differences = {key for key in actual.args.keys() | wanted.args.keys()
                   if actual.args.get(key) != wanted.args.get(key)}
    differences.discard("joins")
    for code, keys in fields.items():
        if differences & keys or (code == "AGGREGATION_CONTRACT" and actual_core != wanted_core):
            findings[code] = []
        differences -= keys
    actual_dimensions = [output for output in actual.expressions if not output.find(exp.AggFunc)]
    wanted_dimensions = [output for output in wanted.expressions if not output.find(exp.AggFunc)]
    if actual_dimensions != wanted_dimensions or differences - {"expressions"} or not findings:
        findings["RELATIONAL_OUTPUT_CONTRACT"] = []
    return findings


def remove_measure_filter(node):
    return node.this if isinstance(node, exp.Filter) and isinstance(node.this, exp.AggFunc) else node


def relation_columns(db, schema, table, catalog=None):
    return {name.lower(): kind for name, kind in db.execute(
        """SELECT column_name,data_type FROM information_schema.columns
        WHERE lower(table_schema)=lower(?) AND lower(table_name)=lower(?)
          AND table_catalog=coalesce(?, current_database())""", [schema, table, catalog],
    ).fetchall()}


def open_database(database):
    return duckdb.connect(str(database.resolve()), read_only=True, config={"enable_external_access": "false"})


def describe_dataset(database):
    tables = {}
    with open_database(database) as db:
        columns = db.execute("""
            SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns
            WHERE table_catalog=current_database()
            ORDER BY table_schema, table_name, ordinal_position LIMIT 4001
        """).fetchall()
    for schema, table, name, kind in columns[:4000]:
        tables.setdefault((schema, table), []).append({"name": name, "type": kind})
    return {"tables": [{"schema_name": schema, "table": table, "columns": fields}
                       for (schema, table), fields in tables.items()], "truncated": len(columns) > 4000}


def profile_dataset(database, schema, table):
    """Return observed quality and declared relationships without disclosing row values."""
    with open_database(database) as db:
        db.begin()
        columns = db.execute("""
            SELECT column_name, data_type, is_nullable FROM information_schema.columns
            WHERE table_catalog=current_database() AND table_schema=? AND table_name=?
            ORDER BY ordinal_position LIMIT 65
        """, [schema, table]).fetchall()
        if not columns:
            raise LookupError("Unknown table")
        constraints = db.execute("""
            SELECT constraint_type, constraint_column_names, referenced_table, referenced_column_names
            FROM duckdb_constraints() WHERE database_name=current_database()
              AND schema_name=? AND table_name=? AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY', 'UNIQUE')
            ORDER BY constraint_index LIMIT 65
        """, [schema, table]).fetchall()
        fields = columns[:64]
        candidates = [name for name, kind, _ in fields
                      if re.search(r"(^id$|_id$|_key$|_code$)", name, re.IGNORECASE)
                      and (INTEGER.fullmatch(kind) or kind in {"UUID", "VARCHAR"})][:8]
        relation = ".".join(map(identifier, (db.execute("SELECT current_database()").fetchone()[0], schema, table)))
        projections = ["count(*)", *(f"count({identifier(name)})" for name, _, _ in fields),
                       *(f"approx_count_distinct({identifier(name)})" for name in candidates)]
        timer = Timer(15, db.interrupt)
        timer.start()
        try:
            total, *counts = db.execute(f"SELECT {', '.join(projections)} FROM {relation}").fetchone()
            primary = next((keys for kind, keys, _, _ in constraints if kind == "PRIMARY KEY"), [])
            plausible = [name for name, distinct in zip(candidates, counts[len(fields):], strict=True)
                         if name not in primary and total and distinct >= total * 0.8]
            exact = []
            if plausible:
                exact = db.execute(
                    "SELECT " + ", ".join(f"count(DISTINCT {identifier(name)})" for name in plausible)
                    + f" FROM {relation}"
                ).fetchone()
        finally:
            timer.cancel()
            timer.join()
    key_candidates = [name for name, distinct in zip(plausible, exact, strict=True) if distinct == total]
    required = [name for name, _, nullable in fields if nullable == "NO"]
    keys = set(primary + key_candidates)
    keys.update(key for kind, names, _, _ in constraints if kind == "FOREIGN KEY" for key in names)
    roles = {"time": [], "measure": [], "dimension": [], "identifier": []}
    for name, kind, _ in fields:
        if name in keys or re.search(r"(^id$|_id$|_key$|_code$)", name, re.IGNORECASE):
            roles["identifier"].append(name)
        elif kind in INSTANT_TYPES:
            roles["time"].append(name)
        elif NUMERIC.fullmatch(kind):
            roles["measure"].append(name)
        elif kind in {"BOOLEAN", "VARCHAR"}:
            roles["dimension"].append(name)
    return {
        "rows": total,
        "suggested_roles": roles,
        "truncated": len(columns) > 64 or len(constraints) > 64,
        "columns": [{"name": name, "type": kind, "null_rows": total - present}
                    for (name, kind, _), present in zip(fields, counts[:len(fields)], strict=True)],
        "constraints": [
            {"type": kind, "columns": keys, "referenced_table": target, "referenced_columns": target_keys}
            for kind, keys, target, target_keys in constraints[:64]
        ],
        "quality_candidates": {"declared_grain": primary, "declared_not_null": required,
                               "observed_unique_columns": key_candidates},
    }


def source_checks(columns, contract):
    missing = sorted({field.source for field in contract.fields.values() if field.source.lower() not in columns})
    invalid_trim = sorted({field.source for field in contract.fields.values()
                           if field.trim and field.source.lower() in columns
                           and columns[field.source.lower()] != "VARCHAR"})
    return {"missing_columns": missing, "incompatible_trim_columns": invalid_trim}


def supports_filter(kind, rule):
    if kind is None:
        return False
    if rule.op in NULL_OPERATORS:
        return True
    if INTEGER.fullmatch(kind):
        return all(type(value) is int for value in rule.values)
    if NUMERIC.fullmatch(kind):
        return all(type(value) in {int, float} for value in rule.values)
    if kind == "BOOLEAN":
        return rule.op in {"eq", "ne", "in", "not_in"} and all(type(value) is bool for value in rule.values)
    if kind == "VARCHAR":
        return all(isinstance(value, str) for value in rule.values)
    if kind == "DATE":
        try:
            return all(isinstance(value, str) and date.fromisoformat(value).isoformat() == value
                       for value in rule.values)
        except ValueError:
            return False
    return False


def relational_source_checks(by_alias, contract):
    missing = {alias for alias, columns in by_alias.items() if not columns}
    bad_fields = []
    bad_keys = []
    for output, field in contract.fields.items():
        if field.source is None:
            continue
        kind = by_alias[field.relation].get(field.source.lower())
        if kind is None or (field.trim and kind != "VARCHAR") or (
            field.aggregate in {"sum", "avg"} and not NUMERIC.fullmatch(kind)
        ):
            bad_fields.append(output)
    for join in contract.joins:
        for key in join.keys:
            left = by_alias[join.left_alias].get(key.left.lower())
            right = by_alias[join.alias].get(key.right.lower())
            if not left or left != right:
                bad_keys.append({"join": join.alias, "left": key.left, "right": key.right})
    checks = {"missing_relations": sorted(missing), "invalid_output_fields": bad_fields, "invalid_join_keys": bad_keys}
    if contract.filters:
        checks["invalid_filters"] = [
            {"index": index, "column": rule.column, "type": by_alias["base"].get(rule.column.lower())}
            for index, rule in enumerate(contract.filters)
            if not supports_filter(by_alias["base"].get(rule.column.lower()), rule)
        ]
    if any(field.conditions for field in contract.fields.values()):
        checks["invalid_metric_conditions"] = [
            {"output": output, "index": index, "relation": rule.relation, "column": rule.column,
             "type": by_alias[rule.relation].get(rule.column.lower())}
            for output, field in contract.fields.items()
            for index, rule in enumerate(field.conditions)
            if not supports_filter(by_alias[rule.relation].get(rule.column.lower()), rule)
        ]
    if contract.periods:
        column = contract.periods.column
        kind = by_alias["base"].get(column.lower())
        checks["invalid_period_column"] = (
            [] if kind in CALENDAR_TYPES
            else [{"column": column, "type": kind}]
        )
    temporal = [join for join in contract.joins if join.validity]
    if temporal:
        checks["invalid_validity_columns"] = []
        for join in temporal:
            validity = join.validity
            types = {
                "event_time": by_alias[join.left_alias].get(validity.event_time.lower()),
                "valid_from": by_alias[join.alias].get(validity.valid_from.lower()),
                "valid_to": by_alias[join.alias].get(validity.valid_to.lower()),
            }
            if types["event_time"] not in INSTANT_TYPES or len(set(types.values())) != 1:
                checks["invalid_validity_columns"].append({"join": join.alias, "types": types})
    return checks


def suggest_source_mappings(contract, columns_by_alias):
    suggestions = []
    for output, field in contract.fields.items():
        if field.source is None:
            continue
        columns = columns_by_alias[field.relation]
        if not columns or field.source.lower() in columns:
            continue
        compatible = [
            name for name, kind in columns.items()
            if (not field.trim or kind == "VARCHAR")
            and (field.aggregate not in {"sum", "avg"} or NUMERIC.fullmatch(kind))
        ]
        matches = get_close_matches(field.source.lower(), compatible, n=3, cutoff=0.67)
        if matches:
            suggestions.append({"output": output, "relation": field.relation, "missing_column": field.source,
                                "candidate_columns": matches})
    return suggestions


def check_temporal_history(db, join, right):
    validity = join.validity
    start, end = identifier(validity.valid_from), identifier(validity.valid_to)
    right_keys = [identifier(key.right) for key in join.keys]
    null_key = " OR ".join(f"{key} IS NULL" for key in right_keys)
    invalid = db.execute(f"""
        SELECT count(*) FROM {right}
        WHERE {null_key} OR {start} IS NULL OR NOT isfinite({start})
          OR ({end} IS NOT NULL AND (NOT isfinite({end}) OR {end} <= {start}))
    """).fetchone()[0]
    if invalid:
        return {"invalid_history_rows": invalid, "overlapping_history_rows": None, "history_passed": False}
    keys = ", ".join(right_keys)
    overlaps = db.execute(f"""
        WITH history AS (
            SELECT {start} AS current_start,
                   max({end}) OVER previous_rows AS latest_end,
                   count(*) FILTER (WHERE {end} IS NULL) OVER previous_rows AS open_versions
            FROM {right}
            WINDOW previous_rows AS (
                PARTITION BY {keys} ORDER BY {start}, {end} NULLS LAST
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            )
        )
        SELECT count(*) FROM history WHERE open_versions > 0 OR current_start < latest_end
    """).fetchone()[0]
    return {"invalid_history_rows": 0, "overlapping_history_rows": overlaps, "history_passed": overlaps == 0}


def check_join_cardinality(db, contract, catalog):
    origin = input_relation(contract, catalog)
    filters = where_clause(contract)
    evidence = []
    for join in contract.joins:
        right = table_name(join.schema_name, join.table, catalog)
        if join.validity:
            history = check_temporal_history(db, join, right)
            if not history["history_passed"]:
                evidence.append({"alias": join.alias, "kind": join.kind, "validity": history, "passed": False})
                break
        else:
            history = None
        right_keys = ", ".join(identifier(key.right) for key in join.keys)
        nonnull = " AND ".join(f"{identifier(key.right)} IS NOT NULL" for key in join.keys)
        if history is None:
            duplicate_keys = db.execute(f"SELECT count(*) FROM (SELECT {right_keys} FROM {right}"
                                        f" WHERE {nonnull} GROUP BY {right_keys} HAVING count(*) > 1)").fetchone()[0]
            if duplicate_keys:
                evidence.append({"alias": join.alias, "duplicate_right_key_groups": duplicate_keys, "passed": False})
                break
        invalid_time_measure = ""
        if join.validity:
            time = qualified(join.left_alias, join.validity.event_time)
            invalid_time_measure = f", count(*) FILTER (WHERE NOT coalesce(isfinite({time}), FALSE))"
        matches = db.execute(f"SELECT count(*) FILTER (WHERE {qualified(join.alias, join.keys[0].right)} IS NULL), "
                             f"count(*){invalid_time_measure} FROM {origin} LEFT JOIN {right} AS {identifier(join.alias)} "
                             f"ON {join_condition(join)}{filters}").fetchone()
        unmatched, input_rows, *invalid_times = matches
        passed = not join.require_match or unmatched == 0
        result = {"alias": join.alias, "kind": join.kind, "input_rows": input_rows,
                  "unmatched_left_rows": unmatched, "require_match": join.require_match, "passed": passed}
        if history is None:
            result["duplicate_right_key_groups"] = 0
        else:
            result["validity"] = history | {"invalid_event_time_rows": invalid_times[0],
                                           "no_active_version_rows": unmatched - invalid_times[0]}
        evidence.append(result)
        if not passed:
            break
        origin += join_clause(join, catalog)
    return evidence


def check_projection(db, contract, sql):
    required = sorted(set(contract.not_null) | set(contract.grain))
    fields = [f"count(*) FILTER (WHERE {identifier(name)} IS NULL)" for name in required]
    output = sql.strip().removesuffix(";")
    ctes = f"output AS ({output})"
    duplicate_count = "0"
    if contract.grain:
        grouping = ", ".join(identifier(name) for name in contract.grain)
        ctes += f", duplicates AS (SELECT {grouping} FROM output GROUP BY {grouping} HAVING count(*) > 1)"
        duplicate_count = "(SELECT count(*) FROM duplicates)"
    metric_fields = []
    for check in contract.metric_checks.values():
        left, right = identifier(check.left), identifier(check.right)
        missing = "TRUE" if check.allow_null else "FALSE"
        metric_fields.append(f"count(*) FILTER (WHERE NOT coalesce({left} {COMPARISONS[check.op]} {right}, {missing}))")
    ratio_fields = []
    for name, ratio in contract.ratios.items():
        numerator, denominator = identifier(ratio.numerator), identifier(ratio.denominator)
        ratio_fields.extend([
            f"count(*) FILTER (WHERE {denominator} = 0)",
            f"count(*) FILTER (WHERE {numerator} IS NULL OR {denominator} IS NULL)",
            f"count(*) FILTER (WHERE NOT isfinite({numerator}) OR NOT isfinite({denominator}))",
            f"count(*) FILTER (WHERE NOT isfinite({identifier(name)}))",
        ])
    period_fields = []
    if contract.periods:
        period_fields = [f"count(*) FILTER (WHERE {identifier(name)} = 0)" for name in PERIOD_COUNTS]
        period_fields.extend(
            f"count(*) FILTER (WHERE NOT isfinite({identifier(name)}))" for name in contract.periods.metric_names)
    checks = ", ".join(["count(*)", duplicate_count, *fields, *metric_fields, *ratio_fields, *period_fields])
    count, duplicate_groups, *violations = db.execute(f"WITH {ctes} SELECT {checks} FROM output").fetchone()
    nulls = violations[:len(required)]
    metrics_end = len(required) + len(metric_fields)
    result = {"rows": count, "null_counts": dict(zip(required, nulls, strict=True)),
              "duplicate_grain_groups": duplicate_groups,
              "passed": not any(violations[:metrics_end]) and not duplicate_groups and count >= contract.min_rows}
    if contract.metric_checks:
        result["metric_violations"] = dict(zip(contract.metric_checks, violations[len(required):metrics_end], strict=True))
    if contract.ratios:
        result["ratio_checks"] = {}
        for index, (name, ratio) in enumerate(contract.ratios.items()):
            start = metrics_end + 4 * index
            zero, missing, invalid_operand, non_finite = violations[start:start + 4]
            result["ratio_checks"][name] = {
                "zero_denominator_rows": zero, "missing_operand_rows": missing,
                "non_finite_operand_rows": invalid_operand,
                "non_finite_rows": non_finite, "zero_denominator": ratio.zero_denominator,
            }
            if invalid_operand or non_finite or (zero and ratio.zero_denominator == "fail"):
                result["passed"] = False
    if contract.periods:
        baseline_empty, comparison_empty, *non_finite = violations[metrics_end + len(ratio_fields):]
        require_both = contract.periods.require_both
        result["period_checks"] = {"baseline_empty_groups": baseline_empty, "comparison_empty_groups": comparison_empty,
                                   "non_finite_rows": dict(zip(contract.periods.metric_names, non_finite, strict=True)),
                                   "require_both": require_both}
        if any(non_finite) or (require_both and (not count or baseline_empty or comparison_empty)):
            result["passed"] = False
    if contract.min_rows:
        result["min_rows"] = contract.min_rows
    return result


def preview_output(db, contract, sql, limit, row_count):
    columns = contract.output_names
    display = ", ".join(f"left(cast({identifier(name)} AS VARCHAR), 256)" for name in columns)
    ordering = ", ".join(map(identifier, contract.grain or contract.group_by))
    order_by = f" ORDER BY {ordering}" if ordering else ""
    output = sql.strip().removesuffix(";")
    rows = db.execute(f"SELECT {display} FROM ({output}) AS preview{order_by} LIMIT ?", [limit]).fetchall()
    return {"columns": columns, "rows": rows, "limited": row_count > limit, "cell_limit": 256}


PATTERNS = {
    "PROJECTION_PARSE": "Regenerate the direct SELECT from the verified mapping after a parsing error.",
    "PROJECTION_CONTRACT": "Regenerate the direct SELECT from the verified mapping when a draft changes its structure or fields.",
    "RELATIONAL_PARSE": "Recompile the approved sources, joins and projected fields after a parsing error.",
    "RELATIONAL_OUTPUT_CONTRACT": "Restore the declared output structure and columns.",
    "JOIN_CONTRACT": "Recompile the stated join type and key pairs after checking uniqueness on the right.",
    "TEMPORAL_JOIN_CONTRACT": "Rebuild the key and half-open validity interval predicates after checking history for overlaps.",
    "FILTER_CONTRACT": "Restore task filters from the verified source columns, types and comparison operators.",
    "METRIC_FILTER_CONTRACT": "Restore each metric's own conditions while preserving the shared row population.",
    "AGGREGATION_CONTRACT": "Rebuild aggregate expressions and grouping at the declared output grain.",
    "RATIO_CONTRACT": "Calculate the ratio from the declared aggregate operands, unit and zero-denominator policy.",
    "PERIOD_COMPARISON_CONTRACT": "Apply the declared half-open date windows and compare the same metric at the same grain.",
    "RECONCILIATION_PARSE": "Regenerate the reconciliation query from the verified side definitions and field rules.",
    "RECONCILIATION_POPULATION": "Read the declared source and apply its filters on each side before matching keys.",
    "RECONCILIATION_SOURCE": "Restore each side's declared catalog and table before checking reconciliation.",
    "RECONCILIATION_KEY": "Restore the full outer match on the declared keys and retain both unmatched sides.",
    "RECONCILIATION_COMPARISON": "Restore field comparisons, null policies and numeric tolerances from the contract.",
    "RECONCILIATION_RESULT": "Restore the reconciliation output and keep unmatched records visible.",
}


def knowledge_db(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE IF NOT EXISTS repair_patterns (
        code TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'CANDIDATE', evidence_sha256 TEXT NOT NULL,
        verified_occurrences INTEGER NOT NULL DEFAULT 1, reuse_count INTEGER NOT NULL DEFAULT 0
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS repair_observations (
        code TEXT NOT NULL, evidence_sha256 TEXT NOT NULL, PRIMARY KEY(code,evidence_sha256)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS repair_scopes (
        code TEXT NOT NULL, scope TEXT NOT NULL, decision TEXT, verified_occurrences INTEGER NOT NULL DEFAULT 0,
        reuse_count INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(code, scope)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS repair_scope_observations (
        code TEXT NOT NULL, scope TEXT NOT NULL, evidence_sha256 TEXT NOT NULL, PRIMARY KEY(code,scope,evidence_sha256)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS repair_review_log (
        id INTEGER PRIMARY KEY, code TEXT NOT NULL, scope TEXT, previous_status TEXT NOT NULL,
        status TEXT NOT NULL, reviewed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS repair_source_evidence (
        code TEXT NOT NULL, scope TEXT NOT NULL, source_sha256 TEXT NOT NULL, evidence_sha256 TEXT NOT NULL,
        approved_match INTEGER NOT NULL,
        verified_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(code,scope,source_sha256,evidence_sha256)
    )""")
    return db


def approved_projection_guidance(path=DEFAULT_KNOWLEDGE):
    if not path.is_file():
        return []
    with closing(knowledge_db(path)) as db:
        return [{"code": row["code"], "guidance": PATTERNS[row["code"]]} for row in db.execute(
            """SELECT pattern.code FROM repair_patterns AS pattern
            LEFT JOIN repair_scopes AS scope ON pattern.code=scope.code AND scope.scope='projection'
            WHERE coalesce(scope.decision,pattern.status)='APPROVED'
            ORDER BY pattern.verified_occurrences DESC, pattern.code"""
        ) if row["code"].startswith("PROJECTION_") and row["code"] in PATTERNS]


def approved_contract_guidance(contract, path=DEFAULT_KNOWLEDGE):
    enabled = {"PROJECTION_PARSE", "PROJECTION_CONTRACT"}
    if contract.relational:
        enabled = {"RELATIONAL_PARSE", "RELATIONAL_OUTPUT_CONTRACT"}
        features = {
            "JOIN_CONTRACT": any(join.validity is None for join in contract.joins),
            "TEMPORAL_JOIN_CONTRACT": any(join.validity for join in contract.joins),
            "FILTER_CONTRACT": contract.filters,
            "AGGREGATION_CONTRACT": contract.aggregated,
            "METRIC_FILTER_CONTRACT": any(field.conditions for field in contract.fields.values()),
            "RATIO_CONTRACT": contract.ratios,
            "PERIOD_COMPARISON_CONTRACT": contract.periods,
        }
        enabled.update(code for code, present in features.items() if present)
    return approved_scope_guidance(contract.repair_scope, enabled, path)


def approved_scope_guidance(scope, enabled, path):
    if not path.is_file():
        return []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        available = db.execute("""
            SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('repair_scopes', 'repair_patterns')
        """).fetchone()[0]
        if available != 2:
            return []
        rows = db.execute("""
            SELECT pattern.code, ? AS scope, coalesce(scope.verified_occurrences,0) AS verified_occurrences,
                   coalesce(scope.reuse_count,0) AS reuse_count,
                   CASE WHEN scope.decision IS NULL THEN 'global_review' ELSE 'scope_review' END AS evidence_origin
            FROM repair_patterns AS pattern
            LEFT JOIN repair_scopes AS scope ON scope.code=pattern.code AND scope.scope=?
            WHERE coalesce(scope.decision,pattern.status)='APPROVED'
            ORDER BY verified_occurrences DESC, pattern.code
        """, (scope, scope))
        return [dict(row) | {"guidance": PATTERNS[row["code"]]} for row in rows if row["code"] in enabled]


def list_repair_patterns(path=DEFAULT_KNOWLEDGE):
    if not path.is_file():
        return []
    with closing(knowledge_db(path)) as db:
        patterns = [dict(row) | {"guidance": PATTERNS[row["code"]]}
                    for row in db.execute("SELECT * FROM repair_patterns ORDER BY code") if row["code"] in PATTERNS]
        for pattern in patterns:
            pattern["scopes"] = [dict(row) | {"effective_status": row["decision"] or pattern["status"]}
                                 for row in db.execute("""
                SELECT scope.*, count(DISTINCT evidence.source_sha256) AS verified_sources,
                    count(DISTINCT evidence.source_sha256) FILTER (WHERE evidence.approved_match=1) AS approved_sources
                FROM repair_scopes AS scope
                LEFT JOIN repair_source_evidence AS evidence ON evidence.code=scope.code AND evidence.scope=scope.scope
                WHERE scope.code=? GROUP BY scope.code,scope.scope ORDER BY scope.scope
            """, (pattern["code"],))]
            pattern["history"] = [dict(row) for row in db.execute(
                """SELECT scope,previous_status,status,reviewed_at FROM repair_review_log
                WHERE code=? ORDER BY id DESC LIMIT 8""", (pattern["code"],))]
        return patterns


def list_repair_evidence(code, scope, path=DEFAULT_KNOWLEDGE, *, limit=10):
    if code not in PATTERNS or scope not in get_args(RepairScope):
        raise LookupError("Unknown repair code or scope")
    if not 1 <= limit <= 50:
        raise ValueError("Evidence limit must be between 1 and 50")
    if not path.is_file():
        return []
    with closing(knowledge_db(path)) as db:
        rows = db.execute("""
            SELECT source_sha256, evidence_sha256, verified_at, approved_match
            FROM repair_source_evidence
            WHERE code=? AND scope=?
            ORDER BY verified_at DESC, rowid DESC LIMIT ?
        """, (code, scope, limit))
        return [dict(row) | {"approved_match": bool(row["approved_match"])} for row in rows]


def review_repair_pattern(code, approved, path=DEFAULT_KNOWLEDGE, *, scope=None):
    if code not in PATTERNS or not path.is_file() or (scope is not None and scope not in get_args(RepairScope)):
        raise LookupError("No verified evidence is registered for this pattern")
    if approved is None and scope is None:
        raise ValueError("Only a scope decision can return to inheriting the default")
    status = None if approved is None else ("APPROVED" if approved else "REJECTED")
    with closing(knowledge_db(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        pattern = db.execute("SELECT status FROM repair_patterns WHERE code=?", (code,)).fetchone()
        if pattern is None:
            raise LookupError("No verified evidence is registered for this pattern")
        previous = pattern["status"]
        if scope is None:
            if previous == status:
                return status
            db.execute("UPDATE repair_patterns SET status=? WHERE code=?", (status, code))
        else:
            scoped = db.execute("SELECT decision FROM repair_scopes WHERE code=? AND scope=?", (code, scope)).fetchone()
            if scoped is None:
                raise LookupError("No verified evidence is registered for this scope")
            if scoped["decision"] == status:
                return status or pattern["status"]
            previous = scoped["decision"] or previous
            db.execute("UPDATE repair_scopes SET decision=? WHERE code=? AND scope=?", (status, code, scope))
        db.execute("INSERT INTO repair_review_log(code,scope,previous_status,status) VALUES (?,?,?,?)",
                   (code, scope, previous, status or "INHERITED"))
    return status or pattern["status"]


def registered_datasets(directory=None):
    directory = DATASET_DIRECTORY if directory is None else directory
    return sorted(path.name for path in directory.glob("*.duckdb")
                  if path.is_file() and not path.is_symlink() and path.resolve().parent == directory.resolve())


def registered_dataset(name, directory=None):
    directory = DATASET_DIRECTORY if directory is None else directory
    if name not in registered_datasets(directory):
        raise LookupError("The requested DuckDB dataset is not registered")
    return directory / name


def register_verified_repair(db, problem, report, scope, source_key):
    evidence = sha256(json.dumps(report, sort_keys=True).encode()).hexdigest()
    inserted = db.execute("INSERT OR IGNORE INTO repair_observations VALUES (?,?)",
                          (problem, evidence)).rowcount == 1
    row = db.execute("""SELECT coalesce(scope.decision, pattern.status) AS status FROM repair_patterns AS pattern
        LEFT JOIN repair_scopes AS scope ON scope.code=pattern.code AND scope.scope=? WHERE pattern.code=?""",
        (scope, problem)).fetchone()
    status = row["status"] if row else "CANDIDATE"
    reuse = int(status == "APPROVED")
    if inserted:
        db.execute("""
            INSERT INTO repair_patterns(code,evidence_sha256) VALUES (?,?)
            ON CONFLICT(code) DO UPDATE SET evidence_sha256=excluded.evidence_sha256,
                verified_occurrences=verified_occurrences+1,
                    reuse_count=reuse_count+?
        """, (problem, evidence, reuse))
    scoped = db.execute("INSERT OR IGNORE INTO repair_scope_observations VALUES (?,?,?)",
                        (problem, scope, evidence)).rowcount == 1
    if scoped:
        db.execute("""INSERT INTO repair_scopes(code,scope,verified_occurrences,reuse_count) VALUES (?,?,1,?)
            ON CONFLICT(code,scope) DO UPDATE SET verified_occurrences=verified_occurrences+1,
                reuse_count=reuse_count+excluded.reuse_count""", (problem, scope, reuse))
    seen_source = db.execute("""SELECT 1 FROM repair_source_evidence
        WHERE code=? AND scope=? AND source_sha256=? LIMIT 1""", (problem, scope, source_key)).fetchone()
    recorded = db.execute(
        """INSERT OR IGNORE INTO repair_source_evidence(code,scope,source_sha256,evidence_sha256,approved_match)
        VALUES (?,?,?,?,?)""", (problem, scope, source_key, evidence, reuse)
    ).rowcount == 1
    if not recorded:
        evidence_kind = "REPLAY"
    else:
        evidence_kind = "ADDITIONAL_CHECK" if seen_source else "NEW_SOURCE"
    return status, evidence_kind


class InputRevisionChanged(ValueError):
    """Inputs changed after preflight or while the guarded query ran."""


def input_revision(database, contract, candidate, right_database=None):
    files = []
    for source in (database, right_database):
        if source is None:
            continue
        resolved = source.resolve()
        stats = []
        for path in (resolved, resolved.with_name(resolved.name + ".wal"), snapshot_receipt_path(resolved)):
            try:
                info = path.stat()
            except FileNotFoundError:
                stats.append(None)
            else:
                stats.append([info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_ino, info.st_dev])
        files.append([os.path.normcase(str(resolved)), stats])
    payload = ["portable-input-v1", files, contract.model_dump(mode="json"), candidate or None]
    return sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def snapshot_receipt_path(database):
    return database.with_name(database.name + ".snapshot.json")


def snapshot_receipt(database):
    if not database.name.startswith("snapshot-"):
        return {"mode": "local_file"}
    try:
        receipt = json.loads(snapshot_receipt_path(database).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"mode": "sample"}
    except (ValueError, OSError):
        return {"mode": "unverified", "reason": "invalid_receipt"}
    if not isinstance(receipt, dict):
        return {"mode": "unverified", "reason": "invalid_receipt"}
    if receipt.get("mode") == "sample":
        return receipt
    try:
        UUID(receipt.get("audit_id") or "")
    except (ValueError, AttributeError, TypeError):
        return {"mode": "unverified", "reason": "invalid_receipt"}
    rows = receipt.get("rows")
    if (receipt.get("mode") != "row_count_checked" or type(rows) is not int or not 0 <= rows <= 1000
            or receipt.get("expected_rows") != rows):
        return {"mode": "unverified", "reason": "invalid_receipt"}
    expected_hash = receipt.get("file_sha256")
    if expected_hash is None:
        return {"mode": "unverified", "reason": "legacy_receipt"}
    if not isinstance(expected_hash, str) or not re.fullmatch(r"[a-f0-9]{64}", expected_hash):
        return {"mode": "unverified", "reason": "invalid_receipt"}
    try:
        if database.with_name(database.name + ".wal").exists() or file_sha256(database) != expected_hash:
            return {"mode": "unverified", "reason": "file_changed"}
    except OSError:
        return {"mode": "unverified", "reason": "file_unreadable"}
    return receipt


def verify_revision(revision, database, contract, candidate, right_database=None):
    if revision is not None and revision != input_revision(database, contract, candidate, right_database):
        raise InputRevisionChanged("Inputs changed. Run preflight again.")


def capture_result(db, sql, *, differences_only=False):
    query = sql.strip().removesuffix(";")
    predicate = " WHERE status <> 'MATCHED'" if differences_only else ""
    columns = [column[0] for column in db.execute(f"SELECT * FROM ({query}) AS output LIMIT 0").description]
    expressions = ", ".join(f"cast({identifier(column)} AS VARCHAR)" for column in columns)
    rows = db.execute(f"SELECT {expressions} FROM ({query}) AS output{predicate} LIMIT 10001").fetchall()
    if len(rows) > 10000:
        return {"result_export_blocked": "row_limit"}
    if len(json.dumps(rows, ensure_ascii=False).encode("utf8")) > 4 * 1024 * 1024:
        return {"result_export_blocked": "byte_limit"}
    return {"result": {"columns": columns, "rows": rows}}


def base_tables_only(db, relations):
    tables = set(db.execute("""
        SELECT lower(table_catalog), lower(table_schema), lower(table_name) FROM information_schema.tables
        WHERE table_type='BASE TABLE'
    """).fetchall())
    return all(tuple(part.lower() for part in relation) in tables for relation in relations)


def task_checkpoints(db, relations, knowledge, scope, revision, version=CHECKPOINT_VALIDATOR):
    if scope and knowledge is not None and base_tables_only(db, relations):
        return ContractCheckpoints(knowledge.with_name("contract-checkpoints.sqlite3"), scope, revision, version)
    return None


def run(database, contract, candidate, knowledge=None, *, preview_limit=0, preflight=False, revision=None,
        capture_full_result=False, checkpoint_scope=None):
    if not 0 <= preview_limit <= 50:
        raise ValueError("Preview limit must be between 0 and 50")
    if preflight or (checkpoint_scope and revision is None):
        revision = input_revision(database, contract, candidate)
    verify_revision(revision, database, contract, candidate)
    report = {"source": contract.relation, "grain": contract.grain or contract.group_by, "model_calls": 0}
    resumed = []
    with open_database(database) as db:
        db.begin()
        catalog = db.execute("SELECT current_database()").fetchone()[0]
        relations = {"base": (contract.schema_name, contract.table)}
        relations.update({join.alias: (join.schema_name, join.table) for join in contract.joins})
        checkpoints = task_checkpoints(db, [(catalog, *relation) for relation in relations.values()],
                                       knowledge, checkpoint_scope, revision)
        verified_input = checkpoints.load("inputs") if checkpoints else None
        if verified_input is not None:
            report.update(verified_input)
            resumed.append("inputs")
        else:
            input_report = validate_contract_inputs(db, contract, catalog, relations)
            report.update(input_report)
            if "status" in input_report:
                return report
            if checkpoints:
                verify_revision(revision, database, contract, candidate)
                checkpoints.save("inputs", input_report)
        problems = {}
        if contract.relational:
            sql = compile_relational(contract, catalog)
            problems = compare_draft(candidate, sql, catalog, contract) if candidate else {}
        elif candidate is None:
            sql = compile_projection(contract)
        else:
            try:
                sql = validate_projection(candidate, contract.relation, contract.mapping)
            except ValueError as exc:
                problems = {"PROJECTION_PARSE" if exc.__cause__ else "PROJECTION_CONTRACT": []}
                sql = compile_projection(contract)
        if not contract.relational and catalog.casefold() == contract.schema_name.casefold():
            query, = parse(sql, read="duckdb")
            query.args["from_"].this.set("catalog", exp.to_identifier(catalog, quoted=True))
            sql = query.sql(dialect="duckdb") + ";\n"
        if preflight:
            guidance = approved_contract_guidance(contract, knowledge) if knowledge is not None else []
            verify_revision(revision, database, contract, candidate)
            if resumed:
                report["resumed_stages"] = resumed
            return preflight_result(report, contract.repair_scope, problems, guidance, candidate, revision)
        output_stage = "output:" + sha256(sql.encode("utf8")).hexdigest()
        cache_output = checkpoints and (contract.relational or candidate is None)
        checks = checkpoints.load(output_stage) if cache_output else None
        if checks is None:
            checks = check_projection(db, contract, sql)
            if cache_output and checks["passed"]:
                verify_revision(revision, database, contract, candidate)
                checkpoints.save(output_stage, checks)
        else:
            resumed.append("output_quality")
        preview = preview_output(db, contract, sql, preview_limit, checks["rows"]) if checks["passed"] and preview_limit else None
        captured = capture_result(db, sql) if capture_full_result and checks["passed"] else {}
    verify_revision(revision, database, contract, candidate)
    report.update(status="PASSED" if checks["passed"] else "OUTPUT_CONTRACT_FAILED", checks=checks, sql=sql)
    if not checks["passed"]:
        report["next_action"] = "review_output_quality"
    action = "recompiled_declared_relational_contract" if contract.relational else "recompiled_explicit_mapping"
    attach_repair_results(report, problems, action, contract.repair_scope, database, knowledge)
    if resumed:
        report["resumed_stages"] = resumed
    if preview is not None:
        report["preview"] = preview
    report.update(captured)
    return report


def validate_contract_inputs(db, contract, catalog, relations):
    catalogs = {relation: relation_columns(db, *relation) for relation in dict.fromkeys(relations.values())}
    columns = {alias: catalogs[relation] for alias, relation in relations.items()}
    checks = (relational_source_checks(columns, contract) if contract.relational
              else source_checks(columns["base"], contract))
    report = {"source_checks": checks}
    if any(checks.values()):
        return report | {"status": "SOURCE_CONTRACT_FAILED", "next_action": "review_source_mapping",
                         "mapping_suggestions": suggest_source_mappings(contract, columns)}
    if contract.filters or contract.min_input_rows or contract.periods:
        population = check_input_population(db, contract, catalog)
        report["input_checks"] = population
        if population["qualified_rows"] < contract.min_input_rows or population.get("missing_required_period"):
            return report | {"status": "INPUT_CONTRACT_FAILED", "next_action": "review_input_population"}
    if contract.relational:
        joins = check_join_cardinality(db, contract, catalog)
        report["join_checks"] = joins
        if not all(check["passed"] for check in joins):
            return report | {"status": "JOIN_DATA_CONTRACT_FAILED", "next_action": "review_join_keys_and_grain"}
    return report


def preflight_result(report, scope, findings, guidance, candidate, revision):
    approved = {item["code"] for item in guidance}
    report.update(status="PREFLIGHT_READY", scope=scope, guidance=guidance, candidate_provided=bool(candidate),
                  input_revision=revision, next_action="recompile_and_verify" if findings else "verify_output")
    report["draft_findings"] = [
        {"category": code, "affected": affected, "approved_guidance": code in approved}
        for code, affected in findings.items()
    ]
    return report


def attach_repair_results(report, problems, action, scope, database, knowledge, *,
                          insufficient_coverage=(), right_database=None):
    if not problems:
        return
    passed = report["status"] == "PASSED"
    repairs = [{"category": problem, "action": action, "verified": passed and problem not in insufficient_coverage}
               for problem in problems]
    verified = [repair for repair in repairs if repair["verified"]]
    if verified and knowledge is not None:
        try:
            paths = [os.path.normcase(str(database.resolve()))]
            if right_database is not None:
                paths.append(os.path.normcase(str(right_database.resolve())))
            identity = paths[0] if len(paths) == 1 else json.dumps(paths)
            source_key = sha256(identity.encode("utf-8")).hexdigest()
            with closing(knowledge_db(knowledge)) as db, db:
                for repair in verified:
                    status, evidence_kind = register_verified_repair(
                        db, repair["category"], report | {"repair": repair}, scope, source_key)
                    repair.update(knowledge_status=status, evidence_kind=evidence_kind)
        except (OSError, sqlite3.Error):
            for repair in verified:
                repair["knowledge_status"] = "UNAVAILABLE"
                repair.pop("evidence_kind", None)
    for repair in repairs:
        repair["scope"] = scope
        if repair["category"] in insufficient_coverage:
            repair["verification_status"] = "INSUFFICIENT_COVERAGE"
        affected = problems[repair["category"]]
        if affected:
            key = "affected_joins" if repair["category"] == "TEMPORAL_JOIN_CONTRACT" else "affected_outputs"
            repair[key] = affected
        if repair.get("knowledge_status") == "APPROVED":
            repair["approved_guidance"] = PATTERNS[repair["category"]]
    report.update(repair=repairs[0], repairs=repairs)


def check_input_population(db, contract, catalog):
    counts = ["count(*)"]
    periods = contract.periods
    if periods:
        counts.extend(f"count(*) FILTER (WHERE {period_predicate(periods, window)})"
                      for window in (periods.baseline, periods.comparison))
    rows, *period_counts = db.execute(f"SELECT {', '.join(counts)} FROM {input_relation(contract, catalog)}"
                                     f"{where_clause(contract)}").fetchone()
    result = {"qualified_rows": rows, "min_input_rows": contract.min_input_rows}
    if periods:
        result.update(dict(zip(PERIOD_COUNTS, period_counts, strict=True)),
                      missing_required_period=periods.require_both and not all(period_counts),
                      baseline=periods.baseline.model_dump(mode="json"),
                      comparison=periods.comparison.model_dump(mode="json"))
    return result


def main():
    from pydantic import TypeAdapter

    from platform_app import reconciliation

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--knowledge", type=Path, default=DEFAULT_KNOWLEDGE)
    commands = parser.add_subparsers(dest="command", required=True)
    execute = commands.add_parser("run")
    execute.add_argument("--database", type=Path, required=True)
    execute.add_argument("--right-database", type=Path)
    execute.add_argument("--contract", type=Path, required=True)
    execute.add_argument("--candidate", type=Path)
    execute.add_argument("--preview", type=int, default=0, metavar="ROWS")
    execute.add_argument("--preflight", action="store_true")
    execute.add_argument("--input-revision")
    commands.add_parser("list")
    evidence = commands.add_parser("evidence")
    evidence.add_argument("code", choices=PATTERNS)
    evidence.add_argument("--scope", required=True, choices=get_args(RepairScope))
    evidence.add_argument("--limit", type=int, default=10)
    guidance = commands.add_parser("guidance")
    guidance.add_argument("--contract", type=Path, required=True)
    guidance.add_argument("--cross-file", action="store_true")
    review = commands.add_parser("review")
    review.add_argument("code", choices=PATTERNS)
    review.add_argument("decision", choices=("approve", "reject", "inherit"))
    review.add_argument("--scope", choices=get_args(RepairScope))
    args = parser.parse_args()
    try:
        if args.command in {"run", "guidance"}:
            adapter = TypeAdapter(ProjectionContract | reconciliation.ReconciliationContract)
            contract = adapter.validate_json(args.contract.read_text(encoding="utf-8"))
            is_reconciliation = isinstance(contract, reconciliation.ReconciliationContract)
        if args.command == "run":
            candidate = args.candidate.read_text(encoding="utf-8") if args.candidate else None
            execute = reconciliation.run if is_reconciliation else run
            options = {"preview_limit": args.preview, "preflight": args.preflight, "revision": args.input_revision}
            if args.right_database is not None:
                if not is_reconciliation:
                    raise ValueError("--right-database requires a reconciliation contract")
                options["right_database"] = args.right_database
            report = execute(args.database, contract, candidate, args.knowledge, **options)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return int(report["status"] not in {"PASSED", "PREFLIGHT_READY"})
        if args.command == "review":
            decision = None if args.decision == "inherit" else args.decision == "approve"
            review_repair_pattern(args.code, decision, args.knowledge, scope=args.scope)
        if args.command == "guidance":
            lookup = reconciliation.approved_guidance if is_reconciliation else approved_contract_guidance
            if args.cross_file and not is_reconciliation:
                raise ValueError("--cross-file requires a reconciliation contract")
            options = {"cross_file": True} if args.cross_file else {}
            print(json.dumps(lookup(contract, args.knowledge, **options), indent=2, ensure_ascii=False))
            return 0
        if args.command == "evidence":
            rows = list_repair_evidence(args.code, args.scope, args.knowledge, limit=args.limit)
            print(json.dumps(rows, indent=2, ensure_ascii=False))
            return 0
        print(json.dumps(list_repair_patterns(args.knowledge), indent=2, ensure_ascii=False))
        return 0
    except (OSError, ValueError, LookupError, duckdb.Error, sqlite3.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
