"""Verify native SQL drafts against reviewed single-table field mappings."""

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError


LEVER_SOURCE = "raw.requisition"
LEVER_MODEL_COLUMNS = {
    "requisition_id": ("id", True),
    "requisition_name": ("name", True),
    "status": ("status", True),
    "team": ("team", True),
}


def validate_projection(sql, source_name, mapping):
    if not isinstance(sql, str) or not sql.strip() or len(sql) > 5000:
        raise ValueError("A short SELECT is required")
    try:
        statements = parse(sql, read="duckdb")
    except SqlglotError as exc:
        raise ValueError("The SQL could not be parsed") from exc
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Expected one SELECT")
    query = statements[0]
    if any(value for key, value in query.args.items() if key not in {"expressions", "from_"}):
        raise ValueError("Expected a direct source projection")
    source = query.args.get("from_")
    table = source.this if isinstance(source, exp.From) else None
    if not isinstance(table, exp.Table) or table.catalog or set(table.args) - {"this", "db", "alias"}:
        raise ValueError("Expected the configured source relation")
    if f"{table.db}.{table.name}".casefold() != source_name.casefold():
        raise ValueError("Unexpected source relation")
    observed = {}
    for projection in query.expressions:
        field = projection.unalias()
        trimmed = isinstance(field, exp.Trim) and all(
            value is None for key, value in field.args.items() if key != "this"
        )
        if trimmed:
            field = field.this
        alias = projection.alias_or_name.lower()
        if (not isinstance(field, exp.Column) or alias in observed or field.db or field.catalog
                or field.table.lower() not in {"", table.alias_or_name.lower()}):
            raise ValueError("Invalid field mapping")
        observed[alias] = field.name.lower(), trimmed
    if observed != mapping:
        raise ValueError("SQL field mappings differ from the reviewed projection")
    return query.sql(dialect="duckdb") + ";\n"
