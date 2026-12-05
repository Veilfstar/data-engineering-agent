"""Archive reviewed read-only SQL through the native Datus reference store."""

from hashlib import sha256
from uuid import uuid4

import httpx

from platform_app import metrics, store

SUBJECT = "reviewed_sql"
REFERENCE = "/api/v1/subject/reference_sql"


def candidate(actor, project, artifact_id, checksum, sql, summary):
    name = f"projection_{sha256(sql.encode()).hexdigest()}"
    with store.connect() as db:
        inserted = db.execute("""
            INSERT INTO knowledge_review(id,owner,project_id,artifact_id,sha256,subject_name,summary,status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,'CANDIDATE')
            ON CONFLICT (owner,project_id,sha256) DO NOTHING RETURNING *
        """, (uuid4(), actor, project, artifact_id, checksum, name, summary)).fetchone()
        return inserted or db.execute("""
            SELECT * FROM knowledge_review WHERE owner=%s AND project_id=%s AND sha256=%s
        """, (actor, project, checksum)).fetchone()


def find(actor, entry):
    with store.connect() as db:
        return db.execute("SELECT * FROM knowledge_review WHERE owner=%s AND id=%s", (actor, entry)).fetchone()


def transition(actor, entry, target, reason, prior):
    with store.connect() as db:
        return db.execute("""
            UPDATE knowledge_review SET status=%s,decision_reason=%s,updated_at=now()
            WHERE owner=%s AND id=%s AND (status=ANY(%s) OR (
                %s='SYNCING' AND status='SYNCING' AND updated_at < now()-interval '10 minutes'
            )) RETURNING *
        """, (target, reason, actor, entry, list(prior), target)).fetchone()


def context_references(actor, project, *, limit=2):
    with store.connect() as db:
        entries = db.execute("""
            SELECT DISTINCT subject_name FROM knowledge_review WHERE owner=%s AND project_id=%s AND status='PUBLISHED'
            ORDER BY subject_name LIMIT %s
        """, (actor, project, limit)).fetchall()
    return [f"{SUBJECT}/{row['subject_name']}" for row in entries]


async def sync_native(project, entry, sql):
    path = [SUBJECT, entry["subject_name"]]
    async with httpx.AsyncClient(base_url=metrics.endpoint(project), timeout=httpx.Timeout(40, connect=5)) as client:
        response = await client.post(REFERENCE, json={"subject_path": path})
        result = response.raise_for_status().json()
        if not result.get("success"):
            create = await client.post(REFERENCE + "/create", json={
                "subject_path": path[:-1], "name": path[-1], "sql": sql,
                "summary": entry["summary"], "search_text": entry["summary"],
            })
            create.raise_for_status()
            result = (await client.post(REFERENCE, json={"subject_path": path})).raise_for_status().json()
        if not result.get("success") or (result.get("data") or {}).get("sql") != sql:
            raise ValueError("Native Datus did not confirm the reviewed SQL")
