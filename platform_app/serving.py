"""Load the same Lever projection into the selected local serving schema."""

import json
from hashlib import sha256 as digest

import duckdb
from psycopg import sql

from platform_app.lever import MART, sha256


def projection(database, report_file, *, release):
    report = json.loads(report_file.read_text(encoding="utf-8"))
    if report["status"] != "PASSED" or report["release_eligible"] is not release:
        raise ValueError("Serving input did not pass the requested mode's quality gate")
    if report.get("database_sha256") != sha256(database):
        raise ValueError("Serving database hash does not match the quality report")
    with duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"}) as warehouse:
        rows = warehouse.execute(f"""
            SELECT requisition_id, requisition_code, team, status, count_postings, count_offers
            FROM {MART} ORDER BY requisition_id
        """).fetchall()
    if len(rows) != report["row_count"]:
        raise ValueError("Serving rows do not match the quality report")
    return rows


def load_lever(db, rows, *, release):
    schema = "published" if release else "validation_preview"
    table = sql.Identifier(schema, "lever_requisitions")
    db.execute("SELECT pg_advisory_xact_lock(638403694)")
    db.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    db.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            requisition_id text PRIMARY KEY, requisition_code text UNIQUE NOT NULL,
            team text, status text, posting_links bigint NOT NULL, offer_links bigint NOT NULL
        )
    """).format(table))
    db.execute(sql.SQL("TRUNCATE {}").format(table))
    with db.cursor() as cursor:
        cursor.executemany(sql.SQL("INSERT INTO {} VALUES (%s,%s,%s,%s,%s,%s)").format(table), rows)


def publish_lever(db, rows, *, release_id, run_id, logical_date):
    """Atomically publish a validated snapshot and its Airflow run receipt."""
    checksum = digest(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
    db.execute("SELECT pg_advisory_xact_lock(638403694)")
    db.execute("CREATE SCHEMA IF NOT EXISTS published")
    db.execute("""
        CREATE TABLE IF NOT EXISTS published.lever_receipt (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            release_id text NOT NULL, run_id text NOT NULL, logical_date timestamptz NOT NULL,
            rows_sha256 text NOT NULL, row_count integer NOT NULL, published_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    current = db.execute("""
        SELECT release_id,run_id,logical_date,rows_sha256 FROM published.lever_receipt WHERE singleton
    """).fetchone()
    if current is not None:
        version, previous_run, previous_date, installed_hash = current
        if logical_date < previous_date:
            raise ValueError("An older Airflow run cannot replace a newer serving snapshot")
        if logical_date == previous_date:
            if (version, previous_run, installed_hash) == (release_id, run_id, checksum):
                return False
            raise ValueError("A conflicting snapshot is already published for this Airflow logical date")
    load_lever(db, rows, release=True)
    db.execute("""
        INSERT INTO published.lever_receipt (release_id,run_id,logical_date,rows_sha256,row_count)
        VALUES (%s,%s,%s,%s,%s)
        ON CONFLICT (singleton) DO UPDATE SET
            release_id=EXCLUDED.release_id, run_id=EXCLUDED.run_id, logical_date=EXCLUDED.logical_date,
            rows_sha256=EXCLUDED.rows_sha256, row_count=EXCLUDED.row_count, published_at=now()
    """, (release_id, run_id, logical_date, checksum, len(rows)))
    return True
