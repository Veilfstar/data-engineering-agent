"""Sync reviewed, Dosi-validated semantic YAML through the native Datus KB API."""

import argparse
import asyncio
import json
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile
from hashlib import sha256 as digest
from uuid import uuid4

import httpx

from platform_app.lever import ROOT, SOURCE_HASH, sha256, project_directory
from platform_app.retail import RETAIL_SOURCE_SHA
from platform_app.runtime.agent_client import events


def verified_model(project, evidence, approved_sha256):
    approved_bytes = evidence.read_bytes()
    if digest(approved_bytes).hexdigest() != approved_sha256.lower():
        raise ValueError("Semantic verification evidence does not match the approved hash")
    report = json.loads(approved_bytes.decode("utf-8-sig"))
    subject = project_directory(project, root=ROOT) / "subject"
    files = {path.relative_to(subject).as_posix(): sha256(path) for path in subject.rglob("*.yaml")}
    models = [name for name in files if name.startswith(f"semantic_models/{project}/")]
    source_hash = SOURCE_HASH if project == "lever" else RETAIL_SOURCE_SHA
    if (report.get("datasource") != project or report.get("source_sha256") != source_hash
            or files != report.get("subject_sha256") or len(models) != 1):
        raise ValueError("Project semantic files do not match the Dosi verification evidence")
    return str(PurePosixPath("/project/subject") / models[0]), report


async def sync(client, project):
    request = {"components": ["semantic_model"], "strategy": "sync-yaml",
               "datasource": project}
    async with client.stream("POST", "/api/v1/kb/bootstrap", json=request) as response:
        response.raise_for_status()
        if not response.headers.get("content-type", "").startswith("text/event-stream"):
            raise RuntimeError("Datus KB did not return an event stream")
        async for event in events(response.aiter_lines()):
            if event.kind == "task_failed":
                raise RuntimeError(event.payload.get("error") or event.payload.get("message") or "Datus KB sync failed")
            if event.kind == "task_completed" and event.payload.get("component") == "all":
                summary = event.payload.get("payload", {}).get("components", {})
                component = summary.get("semantic_model", {})
                if component.get("status") == "success" and component.get("message", "").startswith(
                    "Synced 1 semantic YAML file(s)"
                ):
                    return {"stream_id": event.payload.get("stream_id"), "summary": summary}
                break
    raise RuntimeError("Datus KB did not confirm semantic sync")


async def run(project, evidence, approval, reviewer):
    from platform_app import store

    model, report = verified_model(project, evidence, approval)
    version = digest(json.dumps(report["subject_sha256"], sort_keys=True).encode()).hexdigest()
    git_ref = store.workspace_git_ref(ROOT)
    key = project, model, version
    token = uuid4()
    store.migrate()
    with store.connect() as db:
        reserved = db.execute("""
            INSERT INTO semantic_release (
                project_id, model_path, version, source_sha256, git_ref, evidence_sha256, reviewer, status, sync_token
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,'SYNCING',%s)
            ON CONFLICT (project_id,model_path,version) DO UPDATE SET
                evidence_sha256=EXCLUDED.evidence_sha256, reviewer=EXCLUDED.reviewer, git_ref=EXCLUDED.git_ref,
                status='SYNCING', sync_token=EXCLUDED.sync_token, native_result=NULL, updated_at=now()
            WHERE semantic_release.status IN ('FAILED','UNKNOWN')
               OR (semantic_release.status='SYNCING' AND semantic_release.updated_at < now()-interval '10 minutes')
            RETURNING status
        """, (*key, report["source_sha256"], git_ref, approval, reviewer, token)).fetchone()
        if reserved is None:
            current = db.execute("""
                SELECT status,evidence_sha256,reviewer,native_result FROM semantic_release
                WHERE project_id=%s AND model_path=%s AND version=%s
            """, key).fetchone()
            if current["status"] == "SYNCED":
                write_summary(project, model, version, current["evidence_sha256"], current["reviewer"], current["native_result"])
                return
            raise RuntimeError("This semantic version is already syncing")
    endpoint = store.setting("DATUS_RETAIL_URL", "http://127.0.0.1:8001") if project == "retail" else (
        store.setting("DATUS_URL", "http://127.0.0.1:8000")
    )
    try:
        async with asyncio.timeout(180), httpx.AsyncClient(
            base_url=endpoint, timeout=httpx.Timeout(120, connect=5),
        ) as client:
            result = await sync(client, project)
    except Exception as exc:
        ambiguous = isinstance(exc, (TimeoutError, httpx.TransportError)) or (
            isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code >= 500
        )
        state = "UNKNOWN" if ambiguous else "FAILED"
        record_status(store, key, token, state, {"error_type": type(exc).__name__})
        raise
    record_status(store, key, token, "SYNCED", result)
    write_summary(project, model, version, approval, reviewer, result)


def write_summary(project, model, version, approval, reviewer, result):
    record = {"datasource": project, "approved_evidence_sha256": approval, "reviewer": reviewer,
              "semantic_yaml": model, "version": version, **result}
    directory = ROOT / "workspaces" / project
    directory.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as stream:
        json.dump(record, stream, ensure_ascii=False, indent=2)
    temporary = Path(stream.name)
    try:
        temporary.replace(directory / "semantic_kb_sync.json")
    finally:
        temporary.unlink(missing_ok=True)


def record_status(store, key, token, status, result):
    from psycopg.types.json import Jsonb

    with store.connect() as db:
        updated = db.execute("""
            UPDATE semantic_release SET status=%s, native_result=%s, updated_at=now()
            WHERE project_id=%s AND model_path=%s AND version=%s AND sync_token=%s
        """, (status, Jsonb(result), *key, token)).rowcount
        if updated != 1:
            raise RuntimeError("Semantic sync reservation expired")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", choices=("lever", "retail"))
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--approved-sha256", required=True)
    parser.add_argument("--reviewer", required=True)
    args = parser.parse_args()
    if not args.reviewer.strip():
        parser.error("--reviewer must identify the reviewer")
    asyncio.run(run(args.project, args.evidence, args.approved_sha256, args.reviewer.strip()))


if __name__ == "__main__":
    main()
