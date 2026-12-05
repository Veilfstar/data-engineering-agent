"""Query the two verified source metrics through native Datus compilation and execution."""

import json
from ast import literal_eval

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

SOURCES = {
    "lever": ("source_requisition_count", "requisitions.status", "raw.requisition", "DATUS_URL", 8000),
    "retail": ("source_warehouse_count", "warehouses.warehouse_type", "raw_wms.warehouses", "DATUS_RETAIL_URL", 8001),
}


def endpoint(project):
    from platform_app import store

    _, _, _, setting, port = SOURCES[project]
    return store.setting(setting, f"http://127.0.0.1:{port}")


def response_data(response):
    response.raise_for_status()
    payload = response.json()
    if payload.get("success") is not True or not isinstance(payload.get("data"), dict):
        raise ValueError("Native Datus did not return a metric result")
    return payload["data"]


async def query(client, project, grouped):
    metric, dimension, source, _, _ = SOURCES[project]
    compiled = response_data(await client.post("/api/v1/subject/metric/preview", json={
        "subject_path": [metric], "dimensions": [dimension] if grouped else [], "limit": 100,
    }))
    sql = compiled.get("sql")
    if not sql:
        raise ValueError("Native Dosi did not compile this metric")
    try:
        statements = parse(sql, read="duckdb")
    except SqlglotError as error:
        raise ValueError("The compiled metric SQL could not be parsed") from error
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Metric SQL must be a single SELECT")
    query = statements[0]
    tables = {f"{table.db}.{table.name}".casefold() for table in query.find_all(exp.Table) if table.db}
    ctes = {cte.alias_or_name.casefold() for cte in query.ctes}
    unscoped = {table.name.casefold() for table in query.find_all(exp.Table) if not table.db}
    if tables != {source} or not unscoped.issubset(ctes):
        raise ValueError("Native metric resolved to an unexpected source table")
    data = response_data(await client.post("/api/v1/sql/execute", json={
        "datasource": project, "sql_query": sql, "result_format": "json",
    }))
    field = dimension.rsplit(".", 1)[-1]
    columns = [field, metric] if grouped else [metric]
    raw = data.get("sql_return") or "[]"
    if not isinstance(raw, str) or len(raw) > 100_000:
        raise ValueError("Native metric result exceeds the preview contract")
    try:
        rows = json.loads(raw)
    except json.JSONDecodeError:
        # DuckDB's non-Arrow branch in Datus 0.4.3 returns a Python literal.
        try:
            rows = literal_eval(raw)
        except (ValueError, SyntaxError, RecursionError) as error:
            raise ValueError("Native metric result could not be decoded") from error
    if (not isinstance(rows, list) or len(rows) > 100 or len(rows) != data.get("row_count")
            or (data.get("columns") and set(data["columns"]) != set(columns))
            or any(not isinstance(row, dict) or set(row) != set(columns)
                   or type(row[metric]) is not int or row[metric] < 0
                   or (grouped and row[field] is not None and not isinstance(row[field], str)) for row in rows)):
        raise ValueError("Metric results do not match the verified aggregate fields")
    return {"datasource": project, "metric": metric, "columns": columns, "rows": rows,
            "sql": data.get("sql_query") or sql, "execution_id": data.get("execute_task_id")}
