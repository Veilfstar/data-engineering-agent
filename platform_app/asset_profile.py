"""Bounded inspection of registered assets in read-only snapshots."""

from threading import Timer

import duckdb


PREVIEW_FIELDS = {
    ("lever", "raw.requisition"): ("status", "employment_status", "team"),
    ("lever", "marts.lever__requisition_enhanced"): (
        "status", "employment_status", "team", "count_postings", "count_offers",
    ),
    ("retail", "raw_wms.warehouses"): ("warehouse_type", "country_code"),
    ("retail", "main.stg_wms__warehouses"): ("warehouse_type", "country_code"),
}


def identifier(name):
    return '"' + name.replace('"', '""') + '"'


def inspect_asset(database, project, asset, fields, *, limit):
    with duckdb.connect(str(database), read_only=True, config={
        "enable_external_access": "false", "threads": "2", "memory_limit": "256MB",
    }) as connection:
        return inspect_relation(connection, project, asset, fields, limit=limit)


def inspect_relation(connection, project, asset, fields, *, limit):
    schema, table = asset.split(".", 1)
    relation = f"{identifier(schema)}.{identifier(table)}"
    allowed = PREVIEW_FIELDS.get((project, asset.casefold()), ())
    names = {name.casefold(): name for name in fields}
    preview_fields = [names[name] for name in allowed if name in names]

    timer = Timer(8, connection.interrupt)
    timer.start()
    try:
        aggregates = ", ".join(["count(*)", *(f"count({identifier(name)})" for name in fields)])
        total, *present = connection.execute(f"SELECT {aggregates} FROM {relation}").fetchone()
        samples = []
        if preview_fields:
            projection = ", ".join(
                f"left(cast({identifier(name)} AS VARCHAR), 160)" for name in preview_fields
            )
            samples = connection.execute(f"SELECT {projection} FROM {relation} LIMIT ?", [limit]).fetchall()
    finally:
        timer.cancel()
        timer.join()

    return {
        "rows": total,
        "fields": [
            {"name": name, "type": data_type, "nulls": total - count}
            for (name, data_type), count in zip(fields.items(), present, strict=True)
        ],
        "preview_fields": preview_fields,
        "preview": samples,
    }
