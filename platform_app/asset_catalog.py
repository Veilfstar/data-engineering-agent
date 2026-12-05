"""Store asset metadata from immutable source and model reports."""

import argparse
import json

from psycopg.types.json import Jsonb

REPORTS = ("retail_catalog.json", "build_report.json", "dbt_assets.json")
GRAIN = {
    ("lever", "raw.requisition"): ["id"],
    ("lever", "marts.lever__requisition_enhanced"): ["requisition_id"],
    ("retail", "raw_wms.warehouses"): ["warehouse_id"],
    ("retail", "main.stg_wms__warehouses"): ["warehouse_id"],
    ("retail", "main.platform_warehouse_projection"): ["warehouse_id"],
}


def register(db, owner, project, mode, artifact, version, name, document):
    source = document.get("source_sha256") or document["snapshot_sha256"]
    version = document.get("version") or document.get("database_sha256") or version
    items = []
    for relation, data in document["assets"].items():
        qualified = relation.casefold()
        schema, table = qualified.split(".", 1)
        raw = name == "retail_catalog.json" or (project == "lever" and schema == "raw")
        fields = data["columns"] if name == "dbt_assets.json" else data
        grain = GRAIN.get((project, qualified))
        quality = "NOT_EVALUATED" if raw else "BUILT" if mode == "retail_prepare" else "VALIDATED"
        items.append((owner, project, f"{project}/{project}/{schema}/{table}", relation,
                      source if raw else version, "SOURCE" if raw else "MODEL", Jsonb(fields),
                      Jsonb(grain) if grain is not None else None, source, quality, artifact))
    with db.cursor() as cursor:
        cursor.executemany("""
            INSERT INTO asset_catalog
                (owner,project_id,asset_id,qualified_name,version,kind,fields,grain,source_sha256,quality_status,artifact_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (owner,project_id,asset_id,version) DO NOTHING
        """, items)
    return len(items)


def backfill(owner):
    from platform_app import store

    store.migrate()
    with store.connect() as db:
        rows = db.execute("""
            SELECT DISTINCT ON (w.project_id,w.mode,f.logical_name)
                w.project_id,w.mode,f.id,f.relative_path,f.sha256,f.logical_name
            FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id
            JOIN task t ON t.id=a.task_id JOIN workflow w ON w.id=t.workflow_id
            WHERE w.owner=%s AND w.revision=t.revision AND f.validation_status='PASSED'
              AND f.logical_name=ANY(%s)
            ORDER BY w.project_id,w.mode,f.logical_name,a.finished_at DESC
        """, (owner, list(REPORTS))).fetchall()
        for row in rows:
            if not store.artifact_matches(row):
                raise ValueError(f"Cannot index modified asset report {row['id']}")
            data = json.loads(store.artifact_path(row["relative_path"]).read_text(encoding="utf-8"))
            register(db, owner, row["project_id"], row["mode"], row["id"], row["sha256"], row["logical_name"], data)
        return db.execute("""
            SELECT project_id,kind,count(*) AS versions FROM asset_catalog WHERE owner=%s
            GROUP BY project_id,kind ORDER BY project_id,kind
        """, (owner,)).fetchall()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--owner", default="local-operator")
    args = parser.parse_args()
    print(json.dumps(backfill(args.owner)))
