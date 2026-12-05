"""Trace downstream Retail columns against one version of compiled dbt SQL."""

from collections import defaultdict, deque

from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.lineage import lineage
from sqlglot.schema import MappingSchema


def relation(node):
    return node.get("database"), node.get("schema"), node.get("alias") or node.get("identifier")


def table_key(parts):
    return tuple(part.casefold() if part else "" for part in parts)


def node_fields(node, schema, inputs):
    sql = node.get("compiled_code")
    if not sql:
        return None
    try:
        outputs = lineage(None, sql, schema=schema, dialect="duckdb")
    except (SqlglotError, ValueError, LookupError):
        return None
    results = {}
    for field, output in outputs.items():
        sources = set()
        proven = True
        for part in output.walk():
            if part.downstream:
                continue
            if isinstance(part.expression, exp.Table):
                table = part.expression
                key = table_key((table.catalog or node.get("database"), table.db, table.name))
                source_name = inputs.get(key)
                if source_name is not None:
                    sources.add((source_name, part.name.rsplit(".", 1)[-1].strip('"').casefold()))
                    continue
            if isinstance(part.expression, (exp.Placeholder, exp.Table, exp.Column, exp.Star)):
                proven = False
        results[field] = sources, proven
    return results


def retail_field_impact(manifest, initial, column, catalog):
    models = {name: node for name, node in manifest["nodes"].items() if node.get("resource_type") == "model"}
    relations = {**manifest.get("sources", {}), **models}
    schema = MappingSchema(dialect="duckdb")
    for node in relations.values():
        database, namespace, name = relation(node)
        if not namespace or not name:
            continue
        asset = f"{namespace}.{name}".casefold()
        columns = catalog.get(asset)
        if not columns:
            columns = {key: value.get("data_type") or "UNKNOWN" for key, value in node.get("columns", {}).items()}
        if columns:
            table = exp.table_(name.casefold(), db=namespace.casefold(), catalog=database.casefold() if database else None)
            schema.add_table(table, {key.casefold(): value for key, value in columns.items()}, match_depth=False)

    children = defaultdict(list)
    for key, node in models.items():
        for source in node.get("depends_on", {}).get("nodes", []):
            children[source].append(key)

    seen = {(key, column.casefold()) for key in initial}
    frontier = deque(sorted(seen))
    downstream = set()
    unresolved = set()
    parsed = {}
    while frontier:
        source, field = frontier.popleft()
        for model in children[source]:
            if model not in parsed:
                node = models[model]
                inputs = {table_key(relation(relations[key])): key for key in node["depends_on"]["nodes"]
                          if key in relations}
                parsed[model] = node_fields(node, schema, inputs)
            outputs = parsed[model]
            if outputs is None:
                unresolved.add(model)
                continue
            for output, (references, proven) in outputs.items():
                label = f"{model}.{output}"
                if not proven:
                    unresolved.add(label)
                if (source, field) not in references:
                    continue
                downstream.add(label)
                token = (model, output.casefold())
                if token not in seen:
                    seen.add(token)
                    frontier.append(token)
    return sorted(downstream), sorted(unresolved)
