"""Archive reviewed read-only SQL through the native Datus reference store."""

import json
import re
from hashlib import sha256
from uuid import uuid4

import httpx
from psycopg.types.json import Jsonb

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


def _terms(value):
    words = set(re.findall(r"[a-z][a-z0-9]{2,}", value.lower()))
    for phrase in re.findall(r"[\u3400-\u9fff]+", value):
        words.update(phrase[i:i + 2] for i in range(len(phrase) - 1))
    return words


def context_references(actor, project, *, goal="", limit=2):
    if limit <= 0:
        return []
    with store.connect() as db:
        entries = db.execute("""
            SELECT DISTINCT ON (subject_name) subject_name,summary
            FROM knowledge_review WHERE owner=%s AND project_id=%s AND status='PUBLISHED'
            ORDER BY subject_name,updated_at DESC,id
        """, (actor, project)).fetchall()
    requested = _terms(goal)
    if requested:
        relevant = []
        for row in entries:
            matched = len(requested & _terms(row["summary"]))
            if matched:
                relevant.append((-matched, row["subject_name"]))
        names = [name for _, name in sorted(relevant)[:limit]]
    else:
        names = [row["subject_name"] for row in entries[:limit]]
    return [f"{SUBJECT}/{name}" for name in names]


def reusable_models(actor, project, mode, contract, source_version, semantic_version):
    """Yield intact reviewed candidates for the exact task and current input versions."""
    with store.connect() as db:
        entries = db.execute("""
            SELECT a.*, k.id AS review_id
            FROM knowledge_review k
            JOIN artifact a ON a.id=k.artifact_id
            JOIN task_attempt ta ON ta.id=a.attempt_id
            JOIN task t ON t.id=ta.task_id
            JOIN workflow w ON w.id=t.workflow_id
            WHERE k.owner=%s AND k.project_id=%s AND k.status='PUBLISHED'
              AND w.owner=k.owner AND w.project_id=k.project_id AND w.mode=%s
              AND t.contract=%s
              AND ta.status='SUCCESS' AND a.validation_status='PASSED'
              AND a.logical_name='model_candidate.sql' AND a.sha256=k.sha256 AND a.size<=5000
              AND (w.revision=t.revision OR EXISTS (
                  SELECT 1 FROM task current_task
                  JOIN task_attempt current_attempt ON current_attempt.task_id=current_task.id
                  JOIN artifact current_artifact ON current_artifact.attempt_id=current_attempt.id
                  WHERE current_task.workflow_id=w.id AND current_task.revision=w.revision
                    AND current_task.logical_key=t.logical_key AND current_task.contract=t.contract
                    AND current_task.status='SUCCESS' AND current_attempt.status='SUCCESS'
                    AND current_artifact.logical_name=a.logical_name AND current_artifact.validation_status='PASSED'
                    AND current_artifact.sha256=a.sha256
              ))
            ORDER BY k.updated_at DESC,k.id
        """, (actor, project, mode, Jsonb(contract.model_dump(mode="json")))).fetchall()
    for entry in entries:
        try:
            path = store.artifact_path(entry["relative_path"])
            with path.open("rb") as stream:
                content = stream.read(5001)
            if len(content) != entry["size"] or len(content) > 5000 or sha256(content).hexdigest() != entry["sha256"]:
                continue
            attempt = path.parent.parent
            manifest = json.loads((attempt / "manifest.json").read_text(encoding="utf-8"))
            if (manifest["status"] != "SUCCESS" or not manifest["validated_at"]
                    or manifest["producer_attempt"] != str(entry["attempt_id"])
                    or manifest["source_schema_version"] != source_version
                    or manifest["semantic_version"] != semantic_version):
                continue
            if not any(file["artifact_id"] == str(entry["id"]) and file["sha256"] == entry["sha256"]
                       and file["relative_path"] == entry["relative_path"] for file in manifest["files"]):
                continue
            yield content.decode("utf-8"), {
                "artifact_id": str(entry["id"]), "producer_attempt": str(entry["attempt_id"]),
                "logical_name": "reviewed/model_candidate.sql", "sha256": entry["sha256"],
                "knowledge_review_id": str(entry["review_id"]),
            }
        except (OSError, ValueError, TypeError, KeyError):
            continue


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
