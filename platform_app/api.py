"""Local Data Agent workflow API and workbench."""

import asyncio
import hmac
import json
import logging
import os
import sqlite3
import subprocess
import re
from datetime import date
from contextlib import asynccontextmanager
from hashlib import sha256 as digest
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

import duckdb
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from psycopg import OperationalError

from platform_app import bi, business_attribution, contract_runner, evaluation_queue, impact, knowledge_review, metrics, operations, releases, script_drafts, semantic_review, store
from platform_app import reconciliation, workspace_jobs, workspace_publication
from platform_app.asset_profile import inspect_asset
from platform_app.contracts import RETAIL_PREPARE_MODE, RETAIL_REPAIR_MODES, plan
from platform_app.evaluation_records import pass_statistics
from platform_app.lever import ROOT, WORKSPACE, field_impact, sha256
from platform_app.model_projection import LEVER_MODEL_COLUMNS, LEVER_SOURCE, validate_projection
from platform_app.retail import (
    PROJECT_RELEASE_CONTRACT, RETAIL_SOURCE_SHA, pinned_source, source_catalog, validate_warehouse_projection,
)
from platform_app.retail_lineage import retail_field_impact
from platform_app.runtime.acceptance import integration_acceptance_details
from platform_app.runtime.agent_registry import NATIVE_AGENTS, inventory
from platform_app.runtime.agent_client import DatusClient
from platform_app.store import artifact_path


@asynccontextmanager
async def lifespan(app):
    try:
        await asyncio.to_thread(store.migrate)
    except OperationalError:
        logging.getLogger(__name__).warning("Metadata is offline. Filesystem-backed reports remain available.")
    workers = [asyncio.create_task(workspace_jobs.schedule(execute_project_job)) for _ in range(2)]
    try:
        yield
    finally:
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)


app = FastAPI(title="数据开发工作台", lifespan=lifespan)


@app.exception_handler(OperationalError)
async def metadata_unavailable(request, error):
    return JSONResponse({"detail": "PostgreSQL 元数据库暂不可用"}, status_code=503)


def owner(authorization: str = Header(default="")):
    token = store.setting("PLATFORM_API_TOKEN")
    if not token or not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
        raise HTTPException(401, "工作台访问令牌无效")
    return "local-operator"


class WorkflowInput(BaseModel):
    project_id: Literal["lever", "retail"]
    goal: str = Field(min_length=1, max_length=4000)
    mode: Literal["candidate", "validated", "expanded", "expanded_validated", "retail_time_candidate",
                  "retail_duplicate_candidate", "retail_order_status_candidate",
                  "retail_integrated_candidate", "retail_prepare"] = "candidate"


class ReplanInput(BaseModel):
    from_task: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    reason: str = Field(min_length=1, max_length=500)


class ActionReason(BaseModel):
    reason: str = Field(min_length=1, max_length=500, pattern=r"\S")


class InteractionAnswer(BaseModel):
    answers: list[list[str]] = Field(min_length=1, max_length=40)


class ReleaseRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=500)


class ReleaseDecision(ReleaseRequest):
    approved: bool


class ScriptDraftInput(ActionReason):
    sql: str = Field(min_length=1, max_length=script_drafts.MAX_BYTES)
    expected_revision: int = Field(ge=0)


class SemanticReviewInput(ActionReason):
    version: str = Field(pattern=r"^[a-f0-9]{64}$")
    evidence_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    action: Literal["DRAFT", "VALIDATED", "PUBLISHED", "DEPRECATED"]


class KnowledgeCandidateInput(BaseModel):
    artifact_id: UUID
    summary: str = Field(min_length=1, max_length=500, pattern=r"\S")
    source_revision: int | None = Field(default=None, ge=1)


def workflow_for(db, workflow_id, actor):
    row = db.execute("SELECT * FROM workflow WHERE id=%s AND owner=%s", (workflow_id, actor)).fetchone()
    if row is None:
        raise HTTPException(404, "工作流不存在")
    return row


@app.get("/health")
def health():
    with store.connect() as db:
        db.execute("SELECT 1")
    return {"metadata": "ready"}


@app.get("/workbench", include_in_schema=False)
def workbench():
    return FileResponse(ROOT / "web/index.html")


@app.get("/agent/{project_id}", include_in_schema=False)
def agent_web(project_id: Literal["lever", "retail"]):
    return RedirectResponse(metrics.endpoint(project_id).rstrip("/") + "/", status_code=307)


def require_prepared_retail(actor):
    prepared = latest_project_file(actor, "retail", "dbt_report.json", mode=RETAIL_PREPARE_MODE, passed_only=True)
    if not prepared or prepared.get("snapshot_sha256") != RETAIL_SOURCE_SHA:
        raise HTTPException(409, "请先完成 Retail 全仓处理，再运行跨域开发联调。")


@app.post("/v1/workflows", status_code=201)
def create(request: WorkflowInput, actor=Depends(owner)):
    if request.project_id == "retail" and request.mode == "validated":
        raise HTTPException(422, "Retail 全仓处理请选择 retail_prepare。业务发布请使用 Lever 工作区。")
    if request.mode in {"expanded", "expanded_validated"} and request.project_id != "lever":
        raise HTTPException(422, "完整 Lever 模型选项仅适用于 Lever 工作区")
    if (request.mode in RETAIL_REPAIR_MODES or request.mode == RETAIL_PREPARE_MODE) and request.project_id != "retail":
        raise HTTPException(422, "该运行方式仅适用于 Retail 工作区")
    if request.project_id == "retail" and request.mode == "candidate":
        require_prepared_retail(actor)
    workflow_id = store.create_workflow(
        request.project_id, request.goal, request.mode, actor, plan(request.project_id, request.goal, request.mode)
    )
    return {"workflow_id": workflow_id}


@app.get("/v1/workflows")
def workflows(actor=Depends(owner)):
    with store.connect() as db:
        return db.execute("SELECT * FROM workflow WHERE owner=%s ORDER BY created_at DESC LIMIT 100", (actor,)).fetchall()


@app.get("/v1/workflows/{workflow_id}")
@app.get("/v1/workflows/{workflow_id}/graph")
def graph(workflow_id: UUID, actor=Depends(owner)):
    with store.connect() as db:
        workflow = workflow_for(db, workflow_id, actor)
        params = (workflow_id, workflow["revision"])
        nodes = db.execute("SELECT * FROM task WHERE workflow_id=%s AND revision=%s ORDER BY created_at", params).fetchall()
        edges = db.execute("""
            SELECT d.depends_on_id AS source, d.task_id AS target FROM task_dependency d JOIN task t ON t.id=d.task_id
            WHERE t.workflow_id=%s AND t.revision=%s
        """, params).fetchall()
        attempts = db.execute("""
            SELECT a.id,a.task_id,a.attempt_no,a.status,a.error_code,a.started_at,a.finished_at,
                   completion.payload->'model_execution' AS model_execution
            FROM task_attempt a JOIN task t ON t.id=a.task_id
            LEFT JOIN execution_event completion ON completion.workflow_id=t.workflow_id
                AND completion.attempt_id=a.id AND completion.kind='SUCCESS'
                AND completion.payload ? 'model_execution'
            WHERE t.workflow_id=%s AND t.revision=%s
        """, params).fetchall()
        artifacts = db.execute("""
            SELECT f.id,f.logical_name,f.validation_status,f.size,f.sha256,t.logical_key
            FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id JOIN task t ON t.id=a.task_id
            WHERE t.workflow_id=%s AND t.revision=%s ORDER BY t.created_at,f.logical_name
        """, params).fetchall()
        interactions = db.execute("""
            SELECT i.waiting_attempt_id, t.logical_key, i.questions
            FROM task_interaction i JOIN task_attempt a ON a.id=i.waiting_attempt_id
            JOIN task t ON t.id=a.task_id
            WHERE t.workflow_id=%s AND t.revision=%s AND t.status='WAITING_USER' AND i.answers IS NULL
        """, params).fetchall()
    states = {node["status"] for node in nodes}
    if states == {"SUCCESS"}:
        status = "SUCCESS"
    elif states & {"READY", "RUNNING", "RETRY_WAIT", "CANCEL_REQUESTED"}:
        status = "RUNNING"
    elif "WAITING_USER" in states:
        status = "WAITING_USER"
    elif "PENDING" in states:
        status = "PENDING"
    else:
        status = next((value for value in ("UNKNOWN", "FAILED", "CANCELLED", "BLOCKED") if value in states), "PENDING")
    return {"workflow": workflow | {"status": status}, "nodes": nodes, "edges": edges,
            "attempts": attempts, "artifacts": artifacts, "interactions": interactions}


def events_since(workflow_id, cursor):
    with store.connect() as db:
        return db.execute("""
            SELECT * FROM execution_event WHERE workflow_id=%s AND id>%s ORDER BY id LIMIT 100
        """, (workflow_id, cursor)).fetchall()


@app.get("/v1/workflows/{workflow_id}/events")
def workflow_events(workflow_id: UUID, after: int = 0, stream: bool = False, actor=Depends(owner),
                    recent: bool = False):
    with store.connect() as db:
        workflow_for(db, workflow_id, actor)
        if recent and not stream:
            rows = db.execute("""
                SELECT * FROM execution_event WHERE workflow_id=%s AND id>%s ORDER BY id DESC LIMIT 100
            """, (workflow_id, after)).fetchall()
            return list(reversed(rows))
    if not stream:
        return events_since(workflow_id, after)

    async def generate():
        cursor = after
        for _ in range(30):
            results = await asyncio.to_thread(events_since, workflow_id, cursor)
            for event in results:
                cursor = event["id"]
                payload = json.dumps(jsonable_encoder(event), ensure_ascii=False)
                yield f"id: {cursor}\nevent: workflow\ndata: {payload}\n\n"
            if not results:
                yield ": keepalive\n\n"
                await asyncio.sleep(2)

    return StreamingResponse(generate(), media_type="text/event-stream")


@app.post("/v1/workflows/{workflow_id}/cancel")
async def cancel(workflow_id: UUID, request: ActionReason, actor=Depends(owner)):
    try:
        project, pending, running, sessions = await asyncio.to_thread(
            store.begin_cancel, workflow_id, actor, request.reason.strip(),
        )
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    endpoint = store.setting("DATUS_URL", "http://127.0.0.1:8000") if project == "lever" else (
        store.setting("DATUS_RETAIL_URL", "http://127.0.0.1:8001")
    )
    stopped = 0
    async with httpx.AsyncClient(base_url=endpoint, timeout=10) as client:
        for session in sessions:
            confirmed = await DatusClient(client).stop(actor, session["session_id"])
            await asyncio.to_thread(store.finish_cancel, workflow_id, session, confirmed)
            stopped += int(confirmed)
    return {"cancelled_pending": pending, "stopped_sessions": stopped,
            "unconfirmed_sessions": len(sessions) - stopped, "running_without_stop": running}


@app.post("/v1/workflows/{workflow_id}/replan")
def replan(workflow_id: UUID, request: ReplanInput, actor=Depends(owner)):
    try:
        revision = store.replan(workflow_id, actor, request.from_task, request.reason)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"revision": revision}


@app.post("/v1/tasks/{task_id}/retry", status_code=202)
def retry_task(task_id: UUID, request: ActionReason, actor=Depends(owner)):
    try:
        return store.retry_task(task_id, actor, request.reason.strip())
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/v1/workflows/{workflow_id}/interactions/{attempt_id}", status_code=202)
def answer_interaction(workflow_id: UUID, attempt_id: UUID, request: InteractionAnswer, actor=Depends(owner)):
    try:
        store.answer_interaction(workflow_id, actor, attempt_id, request.answers)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"accepted": True}


@app.get("/v1/artifacts/{artifact_id}")
def artifact(artifact_id: UUID, actor=Depends(owner), metadata: bool = False, verify_content: bool = True):
    verified = not metadata or verify_content
    file, path = owned_artifact(artifact_id, actor, verify_content=verified)
    if metadata:
        relative = file["relative_path"].split("/")
        manifest = artifact_path("/".join([*relative[:4], "manifest.json"])) if len(relative) > 5 else None
        provenance = None
        if manifest is not None and manifest.is_file():
            try:
                value = json.loads(manifest.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                raise HTTPException(409, "产物清单不可读") from exc
            if isinstance(value, dict) and any(
                   row.get("relative_path") == file["relative_path"] and row.get("sha256") == file["sha256"]
                   for row in value.get("files", []) if isinstance(row, dict)):
                provenance = {key: value.get(key) for key in (
                    "producer_attempt", "input_artifact_ids", "source_schema_version", "semantic_version",
                    "validated_at", "model_execution",
                )}
        return {key: value for key, value in file.items() if key != "relative_path"} | {
            "provenance": provenance, "content_verified": verified,
        }
    filename = "retail.duckdb" if path.name == "retail_prepared.duckdb" else path.name
    return FileResponse(path, media_type=file["media_type"], filename=filename)


def owned_artifact(artifact_id, actor, *, verify_content=True):
    with store.connect() as db:
        file = db.execute("""
            SELECT f.*,t.revision,t.workflow_id,w.project_id FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id
            JOIN task t ON t.id=a.task_id JOIN workflow w ON w.id=t.workflow_id WHERE f.id=%s AND w.owner=%s
        """, (artifact_id, actor)).fetchone()
    if file is None:
        raise HTTPException(404, "产物不存在")
    try:
        path = artifact_path(file["relative_path"])
        if (not path.is_file() or path.stat().st_size != file["size"]
                or (verify_content and sha256(path) != file["sha256"])):
            raise HTTPException(409, "产物完整性检查失败")
    except (OSError, ValueError) as exc:
        raise HTTPException(409, "产物完整性检查失败") from exc
    return file, path


@app.get("/v1/scripts")
def script_versions(
    project_id: Literal["lever", "retail"] = "lever", actor=Depends(owner),
    workflow_id: UUID | None = None, search: str = Query(default="", max_length=160),
    offset: int = Query(default=0, ge=0), limit: int = Query(default=40, ge=1, le=100),
):
    with store.connect() as db:
        rows = db.execute("""
            SELECT f.id,f.logical_name,f.sha256,f.size,f.validation_status,
                   w.id AS workflow_id,w.goal,t.revision,w.revision AS current_revision,
                   t.logical_key,a.attempt_no,a.status AS attempt_status,a.finished_at
            FROM artifact f
            JOIN task_attempt a ON a.id=f.attempt_id
            JOIN task t ON t.id=a.task_id
            JOIN workflow w ON w.id=t.workflow_id
            WHERE w.owner=%s AND w.project_id=%s AND (%s::uuid IS NULL OR w.id=%s)
                AND right(lower(f.logical_name),4)='.sql'
                AND position(lower(%s) IN lower(f.logical_name))>0
            ORDER BY a.started_at DESC,t.revision DESC,f.logical_name,f.id
            LIMIT %s OFFSET %s
        """, (actor, project_id, workflow_id, workflow_id, search, limit + 1, offset)).fetchall()
    return {"items": rows[:limit], "has_more": len(rows) > limit}


def editable_script(artifact_id, actor):
    file, _ = owned_artifact(artifact_id, actor)
    if not file["logical_name"].lower().endswith(".sql"):
        raise HTTPException(404, "SQL 脚本不存在")
    return file


@app.get("/v1/scripts/{artifact_id}/drafts")
def list_script_drafts(artifact_id: UUID, actor=Depends(owner), offset: int = Query(default=0, ge=0)):
    editable_script(artifact_id, actor)
    return script_drafts.file_revisions(artifact_id, offset)


@app.get("/v1/scripts/{artifact_id}/drafts/{revision}")
def read_script_draft(artifact_id: UUID, revision: int, actor=Depends(owner)):
    editable_script(artifact_id, actor)
    draft = script_drafts.read(artifact_id, revision)
    if draft is None:
        raise HTTPException(404, "SQL 草稿版本不存在")
    return draft


@app.post("/v1/scripts/{artifact_id}/drafts", status_code=201)
def create_script_draft(artifact_id: UUID, payload: ScriptDraftInput, actor=Depends(owner),
                        request_id: UUID = Header(alias="Idempotency-Key")):
    file = editable_script(artifact_id, actor)
    try:
        return script_drafts.save(file, actor, request_id, payload.sql, payload.reason.strip(),
                                  payload.expected_revision, payload.source_revision)
    except ValueError as error:
        raise HTTPException(409, str(error)) from None


@app.get("/v1/workflows/{workflow_id}/quality-runs")
def workflow_quality_runs(workflow_id: UUID, actor=Depends(owner)):
    with store.connect() as db:
        workflow_for(db, workflow_id, actor)
        return db.execute("""
            SELECT r.*, t.revision, t.logical_key
            FROM quality_run r JOIN task_attempt a ON a.id=r.id
            JOIN task t ON t.id=a.task_id
            WHERE t.workflow_id=%s
            ORDER BY r.recorded_at DESC LIMIT 100
        """, (workflow_id,)).fetchall()


@app.get("/v1/workflows/{workflow_id}/quality-runs/{run_id}")
def workflow_quality_run(
    workflow_id: UUID, run_id: UUID, actor=Depends(owner),
    offset: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=200),
):
    with store.connect() as db:
        workflow_for(db, workflow_id, actor)
        run = db.execute("""
            SELECT r.* FROM quality_run r JOIN task_attempt a ON a.id=r.id
            JOIN task t ON t.id=a.task_id WHERE t.workflow_id=%s AND r.id=%s
        """, (workflow_id, run_id)).fetchone()
        if run is None:
            raise HTTPException(404, "质量运行不存在")
        observations = db.execute("""
            SELECT o.rule_id, o.version, o.verdict, o.observed_failures, o.execution_seconds, q.definition
            FROM quality_observation o JOIN quality_rule q USING (project_id,rule_id,version)
            WHERE o.run_id=%s
            ORDER BY CASE o.verdict WHEN 'fail' THEN 0 WHEN 'error' THEN 0 WHEN 'warn' THEN 1
                                    WHEN 'skipped' THEN 2 ELSE 3 END, o.rule_id
            LIMIT %s OFFSET %s
        """, (run_id, limit, offset)).fetchall()
        return {"run": run, "observations": observations}


@app.get("/v1/assets")
def assets(
    project_id: Literal["lever", "retail"] = "lever",
    offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=200), actor=Depends(owner),
    search: str | None = None,
):
    if project_id == "retail":
        models = retail_model_assets(actor)
        candidates = [
            {"name": name, "columns": fields, "mode": "source"} for name, fields in retail_source_assets(actor).items()
            if name not in models
        ]
        candidates.extend(
            {"name": name, "columns": value["columns"], "mode": value["mode"]}
            for name, value in models.items()
        )
    else:
        report = lever_asset_report(actor)
        candidates = [
            {"name": name, "columns": fields, "mode": "candidate"} for name, fields in report.get("assets", {}).items()
        ] if report else []
    records = [
        asset for asset in candidates if not search or search.casefold() in asset["name"].casefold()
    ]
    return records[offset:offset + limit]


@app.get("/v1/assets/registry")
def registered_assets(
    project_id: Literal["lever", "retail"] = "lever", actor=Depends(owner),
    offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=200),
    asset_id: str | None = Query(None, max_length=512),
):
    with store.connect() as db:
        return db.execute("""
            SELECT asset_id,qualified_name,version,kind,fields,grain,update_frequency,source_sha256,
                   quality_status,artifact_id,indexed_at
            FROM asset_catalog WHERE owner=%s AND project_id=%s
              AND (%s::text IS NULL OR asset_id=%s)
            ORDER BY asset_id,indexed_at DESC,version OFFSET %s LIMIT %s
        """, (actor, project_id, asset_id, asset_id, offset, limit)).fetchall()


@app.get("/v1/tools")
def tools_inventory(actor=Depends(owner)):
    return {"tools": inventory(), "native_agent_ids": NATIVE_AGENTS}


def latest_project_file(actor, project_id, name, *, mode=None, passed_only=False):
    path = latest_project_path(actor, project_id, name, mode=mode, passed_only=passed_only)
    return json.loads(path.read_text(encoding="utf-8")) if path is not None else None


def latest_project_path(actor, project_id, name, *, mode=None, passed_only=False, content_hash=None):
    with store.connect() as db:
        record = db.execute("""
            SELECT f.relative_path,f.sha256 FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id
            JOIN task t ON t.id=a.task_id JOIN workflow w ON w.id=t.workflow_id
            WHERE w.owner=%s AND w.project_id=%s AND w.revision=t.revision
              AND (%s::text IS NULL OR w.mode=%s)
              AND f.logical_name=%s AND (NOT %s OR f.validation_status='PASSED')
              AND (%s::text IS NULL OR f.sha256=%s)
            ORDER BY a.finished_at DESC LIMIT 1
        """, (actor, project_id, mode, mode, name, passed_only, content_hash, content_hash)).fetchone()
    if record is None:
        return None
    path = artifact_path(record["relative_path"])
    if not path.is_file() or sha256(path) != record["sha256"]:
        raise HTTPException(409, "项目产物完整性检查失败")
    return path


def lever_expanded_report(actor, *, passed_only=False):
    try:
        return latest_project_file(actor, "lever", "build_report.json", mode="expanded", passed_only=passed_only)
    except OperationalError:
        return None


def lever_asset_report(actor):
    report, _ = lever_asset_snapshot(actor)
    return report


def lever_asset_snapshot(actor):
    try:
        path = latest_project_path(actor, "lever", "build_report.json", mode="expanded", passed_only=True)
    except OperationalError:
        path = None
    if path is not None:
        return json.loads(path.read_text(encoding="utf-8")), path.parent / "candidate/lever.duckdb"
    for location, database_name in (
        ("expanded-grain-review/candidate", "lever_expanded.duckdb"),
        ("candidate", "lever_workbench.duckdb"),
    ):
        path = WORKSPACE / location / "requisition_report.json"
        if path.is_file():
            report = json.loads(path.read_text(encoding="utf-8"))
            if report["status"] == "PASSED":
                return report, path.with_name(database_name)
    return None, None


def retail_source_assets(actor):
    report = latest_project_file(actor, "retail", "retail_catalog.json", passed_only=True)
    if report and report.get("snapshot_sha256") == RETAIL_SOURCE_SHA:
        return report["assets"]
    try:
        return source_catalog()["assets"]
    except (OSError, ValueError, duckdb.Error) as exc:
        raise HTTPException(409, "Retail 固定源快照暂不可读") from exc


def retail_model_assets(actor):
    records = {}
    for mode in ("validated", RETAIL_PREPARE_MODE, "candidate", "retail_time_candidate", "retail_order_status_candidate"):
        report = latest_project_file(actor, "retail", "dbt_assets.json", mode=mode, passed_only=mode != "validated")
        if report is None or report.get("snapshot_sha256") != RETAIL_SOURCE_SHA:
            continue
        label = {
            "validated": "dbt_validated", RETAIL_PREPARE_MODE: "dbt_prepared",
        }.get(mode, "dbt_candidate") if report["passed"] else "dbt_diagnostic"
        for name, asset in report["assets"].items():
            records[name] = {**asset, "mode": label, "workflow_mode": mode, "version": report["version"]}
    return records


def retail_columns_for_manifest(actor, manifest_sha):
    with store.connect() as db:
        record = db.execute("""
            SELECT c.relative_path,c.sha256 FROM artifact c
            JOIN artifact m ON m.attempt_id=c.attempt_id AND m.logical_name='manifest.json'
            JOIN task_attempt a ON a.id=c.attempt_id JOIN task t ON t.id=a.task_id
            JOIN workflow w ON w.id=t.workflow_id
            WHERE c.logical_name='dbt_assets.json' AND m.sha256=%s AND w.project_id='retail' AND w.owner=%s
            ORDER BY a.finished_at DESC LIMIT 1
        """, (manifest_sha, actor)).fetchone()
    if record is None:
        return {}
    if not store.artifact_matches(record):
        raise HTTPException(409, "当前血缘版本的资产清单完整性检查失败")
    assets = json.loads(artifact_path(record["relative_path"]).read_text(encoding="utf-8"))
    if assets["version"] != manifest_sha or assets["snapshot_sha256"] != RETAIL_SOURCE_SHA:
        raise HTTPException(409, "资产清单与当前血缘版本不一致")
    return {name.casefold(): item["columns"] for name, item in assets["assets"].items()}


@app.get("/v1/assets/profile")
def asset_profile(
    asset_id: str = Query(min_length=1, max_length=512),
    project_id: Literal["lever", "retail"] = "lever",
    limit: int = Query(10, ge=1, le=20),
    actor=Depends(owner),
):
    if project_id == "lever":
        report, database = lever_asset_snapshot(actor)
        version = report.get("database_sha256") if report else None
        fields = report.get("assets", {}).get(asset_id) if report else None
    else:
        record = retail_model_assets(actor).get(asset_id)
        if record is not None:
            profile = record.get("profile") or {
                "rows": None,
                "fields": [{"name": name, "type": kind, "nulls": None} for name, kind in record["columns"].items()],
                "preview_fields": [],
                "preview": [],
            }
            return {"asset": asset_id, "project_id": project_id, "version": record["version"], **profile,
                    "preview": profile["preview"][:limit]}
        fields = retail_source_assets(actor).get(asset_id)
        database = None
        version = RETAIL_SOURCE_SHA
    if not fields:
        raise HTTPException(404, "当前版本中没有该资产")
    try:
        if project_id == "retail":
            database = pinned_source()
        elif not version or not database.is_file() or sha256(database) != version:
            raise HTTPException(409, "资产快照完整性检查失败")
        result = inspect_asset(database, project_id, asset_id, fields, limit=limit)
    except duckdb.InterruptException as exc:
        raise HTTPException(504, "资产查询超时") from exc
    except (OSError, ValueError, duckdb.Error) as exc:
        raise HTTPException(409, "资产快照暂不可读") from exc
    return {"asset": asset_id, "project_id": project_id, "version": version, **result}


@app.get("/v1/quality/runs")
def quality(
    project_id: Literal["lever", "retail"] = "lever", actor=Depends(owner),
    workflow_id: UUID | None = None, asset_id: str | None = None,
):
    if asset_id is not None:
        with store.connect() as db:
            return db.execute("""
                SELECT r.*,t.revision,t.logical_key FROM quality_run r
                JOIN task_attempt a ON a.id=r.id JOIN task t ON t.id=a.task_id
                JOIN workflow w ON w.id=t.workflow_id
                WHERE w.owner=%s AND r.project_id=%s AND (%s::uuid IS NULL OR w.id=%s)
                  AND EXISTS (
                      SELECT 1 FROM quality_observation o JOIN quality_rule q USING (project_id,rule_id,version)
                      WHERE o.run_id=r.id AND q.definition->>'asset_id'=%s
                  )
                ORDER BY r.recorded_at DESC LIMIT 100
            """, (actor, project_id, workflow_id, workflow_id, asset_id)).fetchall()
    if workflow_id is not None:
        return workflow_quality_runs(workflow_id, actor)
    if project_id == "retail":
        results = latest_project_file(actor, "retail", "run_results.json")
        if results is None:
            return []
        return results["results"]
    reports = [json.loads(file.read_text(encoding="utf-8")) for file in (
        WORKSPACE / "requisition_report.json", WORKSPACE / "candidate/requisition_report.json",
    ) if file.is_file()]
    expanded = lever_expanded_report(actor)
    review_path = WORKSPACE / "expanded-grain-review/candidate/requisition_report.json"
    if expanded is None and review_path.is_file():
        expanded = json.loads(review_path.read_text(encoding="utf-8"))
    return [*reports, expanded] if expanded is not None else reports


@app.get("/v1/quality/rules")
def quality_rule_versions(
    project_id: Literal["lever", "retail"] = "lever", actor=Depends(owner),
    search: str = Query(default="", max_length=180), offset: int = Query(default=0, ge=0),
    limit: int = Query(default=30, ge=1, le=100),
):
    with store.connect() as db:
        rows = db.execute("""
            SELECT * FROM (
                SELECT DISTINCT ON (q.rule_id,q.version)
                       q.rule_id,q.version,q.definition,o.verdict,o.observed_failures,
                       r.recorded_at,r.report_artifact_id,t.workflow_id
                FROM quality_rule q JOIN quality_observation o USING (project_id,rule_id,version)
                JOIN quality_run r ON r.id=o.run_id
                JOIN task_attempt a ON a.id=r.id JOIN task t ON t.id=a.task_id
                JOIN workflow w ON w.id=t.workflow_id
                WHERE q.project_id=%s AND w.owner=%s
                  AND position(lower(%s) IN lower(q.rule_id))>0
                ORDER BY q.rule_id,q.version,r.recorded_at DESC,r.id DESC
            ) AS latest
            ORDER BY recorded_at DESC,rule_id,version
            LIMIT %s OFFSET %s
        """, (project_id, actor, search, limit + 1, offset)).fetchall()
    return {"items": rows[:limit], "has_more": len(rows) > limit}


@app.get("/v1/quality/retail/details")
def retail_quality_details(prepared: bool = False, actor=Depends(owner)):
    if prepared:
        report = latest_project_file(actor, "retail", "dbt_quality.json", mode=RETAIL_PREPARE_MODE)
        return report or {"statuses": {}, "issues": []}
    contract_hash = sha256(PROJECT_RELEASE_CONTRACT)
    try:
        quality_path = latest_project_path(actor, "retail", "dbt_quality.json", mode="validated")
        build_path = latest_project_path(actor, "retail", "dbt_report.json", mode="validated")
    except OperationalError:
        quality_path, build_path = None, None
    report = json.loads(quality_path.read_text(encoding="utf-8")) if quality_path is not None else None
    if quality_path is not None and build_path is not None and quality_path.parent == build_path.parent:
        build = json.loads(build_path.read_text(encoding="utf-8"))
        contract = build.get("project_contract", {})
        if (report["statuses"] == build.get("native_statuses") and build.get("snapshot_sha256") == RETAIL_SOURCE_SHA
                and contract.get("sha256") == contract_hash):
            return report | {"project_contract_version": contract["version"], "report_origin": "workflow"}
    local_runs = (ROOT / "workspaces/retail").glob("project-gate-*/dbt_report.json")
    for path in sorted(local_runs, key=lambda item: item.stat().st_mtime_ns, reverse=True):
        try:
            local = json.loads(path.read_text(encoding="utf-8"))
            contract = local.get("project_contract", {})
            if (local.get("snapshot_sha256") != RETAIL_SOURCE_SHA or contract.get("sha256") != contract_hash
                    or local.get("source_corrections")):
                continue
            quality = json.loads(path.with_name("dbt_quality.json").read_text(encoding="utf-8"))
            if quality["statuses"] == local["native_statuses"]:
                return quality | {"project_contract_version": contract["version"], "report_origin": "local"}
        except (OSError, ValueError, KeyError):
            continue
    if report is None:
        local_reports = (ROOT / "workspaces/retail").glob("full-*/dbt_quality.json")
        latest = max(local_reports, key=lambda path: path.stat().st_mtime_ns, default=None)
        if latest is not None:
            report = json.loads(latest.read_text(encoding="utf-8"))
    if report is None:
        try:
            report = latest_project_file(actor, "retail", "dbt_quality.json")
        except OperationalError:
            pass
    return report | {"report_origin": "historical"} if report else {"statuses": {}, "issues": []}


@app.get("/v1/lineage/impact")
def lineage_impact(
    asset_id: str, project_id: Literal["lever", "retail"] = "lever", actor=Depends(owner),
    column: str | None = None, version: UUID | None = None,
):
    initial = {asset_id}
    artifact_report = None
    relations = None
    if version is not None:
        file, path = owned_artifact(version, actor)
        expected = "manifest.json" if project_id == "retail" else "build_report.json"
        if file["project_id"] != project_id or file["logical_name"] != expected or file["validation_status"] != "PASSED":
            raise HTTPException(422, "产物不是该数据源已通过校验的血缘版本")
        artifact_report = json.loads(path.read_text(encoding="utf-8"))
    if project_id == "retail":
        manifest = artifact_report
        assets = retail_model_assets(actor)
        manifest_sha = file["sha256"] if version is not None else None
        if version is None:
            asset = assets.get(asset_id)
            if asset is None:
                path = latest_project_path(actor, "retail", "manifest.json", passed_only=True)
            else:
                path = latest_project_path(actor, "retail", "manifest.json", mode=asset["workflow_mode"],
                                           content_hash=asset["version"])
                if path is None:
                    raise HTTPException(409, "资产所属的 dbt 血缘版本不可用")
                initial.add(asset["node"])
            if path is not None:
                manifest = json.loads(path.read_text(encoding="utf-8"))
                manifest_sha = sha256(path)
        lineage = {} if manifest is None else {
            name: {"tables": node.get("depends_on", {}).get("nodes", [])}
            for name, node in manifest["nodes"].items()
        }
        if manifest is not None:
            relations = {}
            for key, node in {**manifest.get("sources", {}), **manifest["nodes"]}.items():
                name = node.get("identifier") or node.get("alias")
                if node.get("schema") and name:
                    relations[key] = f"{node['schema']}.{name}"
        if manifest is not None and asset_id not in lineage:
            for key, node in {**manifest.get("sources", {}), **manifest["nodes"]}.items():
                schema = node.get("schema")
                name = node.get("identifier") or node.get("alias")
                if schema and name and f"{schema}.{name}".casefold() == asset_id.casefold():
                    initial.add(key)
        if column is not None:
            if manifest is None:
                raise HTTPException(409, "尚无可核对的零售 dbt 血缘版本")
            catalog = {name.casefold(): columns for name, columns in retail_source_assets(actor).items()}
            catalog.update(retail_columns_for_manifest(actor, manifest_sha))
            if not any(name.casefold() == column.casefold() for name in catalog.get(asset_id.casefold(), {})):
                raise HTTPException(404, "字段不在当前 dbt 资产版本中")
            tracked = initial.intersection({*manifest["nodes"], *manifest.get("sources", {})})
            if not tracked:
                raise HTTPException(404, "资产不在当前 dbt 血缘中")
            downstream, unresolved = retail_field_impact(manifest, tracked, column, catalog)
            return {"asset": asset_id, "column": column, "downstream": downstream,
                    "unresolved": unresolved, "manifest_sha256": manifest_sha,
                    **impact.related(project_id, asset_id, column, downstream, relations=relations)}
    else:
        report = artifact_report if version else lever_asset_report(actor)
        lineage = report["lineage"] if report else {}
        if column is not None:
            columns = report["assets"].get(asset_id, {}) if report else {}
            if column not in columns:
                raise HTTPException(404, "字段不存在")
            downstream, unresolved = field_impact(lineage, asset_id, column)
            return {"asset": asset_id, "column": column, "downstream": downstream, "unresolved": unresolved,
                    **impact.related(project_id, asset_id, column, downstream)}
    seen, frontier = set(initial), list(initial)
    while frontier:
        current = frontier.pop()
        for target, edge in lineage.items():
            if current in edge["tables"] and target not in seen:
                seen.add(target)
                frontier.append(target)
    downstream = sorted(seen - initial)
    return {"asset": asset_id, "downstream": downstream,
            **impact.related(project_id, asset_id, None, downstream, relations=relations)}


class WrenPlanInput(BaseModel):
    project_id: Literal["lever", "retail"] = "lever"
    dataset: Literal["source", "candidate"] = "candidate"
    case: str = Field(default="by_status", min_length=1, max_length=80)


@app.post("/v1/semantic/wren/plan")
def wren_plan(request: WrenPlanInput, actor=Depends(owner)):
    candidate = request.dataset == "candidate"
    allowed = {"overall", "by_status"} if candidate else {"total", "by_status"}
    if request.project_id != "lever" or request.case not in allowed:
        return {"status": "UNSUPPORTED", "primary_engine": "Dosi"}
    relative = "Scripts/python.exe" if os.name == "nt" else "bin/python"
    python = Path(store.setting("WREN_PYTHON", str(ROOT / ".venv-wren" / relative)))
    if not python.is_file():
        raise HTTPException(503, "Wren 独立运行环境未安装")
    command = [str(python.resolve()), "-X", "utf8", "-m", "platform_app.runtime.verify_wren",
               "--case", request.case]
    if candidate:
        command.append("--candidate")
    try:
        run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=20)
        comparison = json.loads(run.stdout)[request.case]
        if run.returncode not in (0, 1) or comparison["match"] != (run.returncode == 0):
            raise ValueError("Unexpected Wren result")
    except subprocess.TimeoutExpired as exc:
        raise HTTPException(504, "Wren 等价查询超时") from exc
    except (ValueError, OSError, KeyError, TypeError) as exc:
        raise HTTPException(409, "Wren 无法核对该 Dosi 结果或其快照") from exc
    return {"status": "MATCH" if comparison["match"] else "MISMATCH",
            "primary_engine": "Dosi", "dataset": request.dataset, "case": request.case, **comparison}


@app.get("/boards/lever", include_in_schema=False)
def lever_board():
    return RedirectResponse(f"{bi.superset_url()}/superset/dashboard/{bi.DASHBOARD_SLUGS[False]}/")


@app.get("/boards/lever/published", include_in_schema=False)
def published_lever_board():
    return RedirectResponse(f"{bi.superset_url()}/superset/dashboard/{bi.DASHBOARD_SLUGS[True]}/")


@app.get("/v1/semantic/models")
def semantic_models(
    actor=Depends(owner), datasource: Literal["lever", "retail"] | None = None, version: str | None = None,
):
    sources = (
        ("lever", "lever_recruiting", WORKSPACE / "dosi_source_verification.json"),
        ("retail", "retail_warehousing", ROOT / "workspaces/retail/dosi_source_verification.json"),
    )
    results = []
    for project, model, path in sources:
        if not path.is_file() or (datasource and project != datasource):
            continue
        validation = json.loads(path.read_text(encoding="utf-8-sig"))
        versions = validation.get("subject_sha256")
        current = digest(json.dumps(versions, sort_keys=True).encode()).hexdigest() if versions else None
        if version is None or current == version:
            results.append({"datasource": project, "status": "SOURCE_VALIDATED", "model": model,
                            "version": current, "validation": validation})
    return results


@app.get("/v1/semantic/metric")
async def metric_query(project_id: Literal["lever", "retail"], grouped: bool = False, actor=Depends(owner)):
    try:
        async with httpx.AsyncClient(base_url=metrics.endpoint(project_id), timeout=35,
                                     headers={"X-Datus-User-Id": actor}) as client:
            return await metrics.query(client, project_id, grouped)
    except (httpx.HTTPError, ValueError) as exc:
        raise HTTPException(503, "当前 Dosi 指标查询不可用") from exc


@app.get("/v1/semantic/releases")
def semantic_releases(actor=Depends(owner)):
    with store.connect() as db:
        return db.execute("""
            SELECT project_id,model_path,version,source_sha256,git_ref,evidence_sha256,
                   reviewer,status,native_result,updated_at
            FROM semantic_release ORDER BY updated_at DESC LIMIT 100
        """).fetchall()


@app.get("/v1/semantic/reviews/{project_id}")
def semantic_review_history(project_id: Literal["lever", "retail"], actor=Depends(owner)):
    try:
        info, _ = semantic_review.current(project_id)
    except (OSError, ValueError) as exc:
        raise HTTPException(409, "语义文件与当前验证证据不一致") from exc
    return {"current": info, "history": semantic_review.history(project_id)}


@app.post("/v1/semantic/reviews/{project_id}")
async def review_semantic(project_id: Literal["lever", "retail"], request: SemanticReviewInput, actor=Depends(owner)):
    from platform_app.runtime.sync_semantics import run

    try:
        if request.action == "DEPRECATED":
            info = {"project_id": project_id, "version": request.version, "evidence_sha256": request.evidence_sha256}
        else:
            info, evidence = await asyncio.to_thread(semantic_review.current, project_id)
            if (info["version"] != request.version or
                    (request.action != "DRAFT" and (
                        not info["evidence_sha256"] or info["evidence_sha256"] != request.evidence_sha256
                    ))):
                raise ValueError("Current semantic version or evidence changed")
        if request.action == "PUBLISHED":
            if not await asyncio.to_thread(semantic_review.publishable, info):
                raise ValueError("Semantic review needs current validation before publication")
            await run(project_id, evidence, info["evidence_sha256"], actor)
        await asyncio.to_thread(semantic_review.record, info, actor, request.action, request.reason.strip())
    except (OSError, ValueError) as exc:
        raise HTTPException(409, str(exc)) from exc
    except (httpx.HTTPError, TimeoutError, RuntimeError) as exc:
        raise HTTPException(502, "数据助手未确认本次语义发布") from exc
    return {"version": request.version, "status": request.action}


def validated_knowledge_sql(artifact_id, actor):
    file, path = owned_artifact(artifact_id, actor)
    current = graph(file["workflow_id"], actor)["workflow"]
    if (file["logical_name"] != "model_candidate.sql" or file["validation_status"] != "PASSED"
            or current["status"] != "SUCCESS" or current["revision"] != file["revision"] or file["size"] > 20000):
        raise HTTPException(409, "知识候选须来自当前已通过工作流的建模 SQL")
    source = path.read_bytes().decode("utf-8")
    try:
        sql = (validate_warehouse_projection(source) if file["project_id"] == "retail"
               else validate_projection(source, LEVER_SOURCE, LEVER_MODEL_COLUMNS))
    except ValueError as exc:
        raise HTTPException(409, "知识候选未通过只读 SQL 契约") from exc
    return file, sql


@app.get("/v1/knowledge/reviews")
def reviewed_knowledge(project_id: Literal["lever", "retail"], actor=Depends(owner)):
    with store.connect() as db:
        return db.execute("""
            SELECT * FROM knowledge_review WHERE owner=%s AND project_id=%s ORDER BY updated_at DESC LIMIT 100
        """, (actor, project_id)).fetchall()


@app.post("/v1/knowledge/reviews", status_code=201)
def propose_knowledge(request: KnowledgeCandidateInput, actor=Depends(owner)):
    file, sql = validated_knowledge_sql(request.artifact_id, actor)
    return knowledge_review.candidate(actor, file["project_id"], request.artifact_id, file["sha256"], sql,
                                      request.summary.strip())


@app.post("/v1/knowledge/reviews/{entry_id}/decision")
async def decide_knowledge(entry_id: UUID, request: ReleaseDecision, actor=Depends(owner)):
    entry = await asyncio.to_thread(knowledge_review.find, actor, entry_id)
    if entry is None:
        raise HTTPException(404, "知识候选不存在")
    if entry["status"] == ("PUBLISHED" if request.approved else "REJECTED"):
        return entry
    reason = request.reason.strip()
    if not request.approved:
        rejected = await asyncio.to_thread(knowledge_review.transition, actor, entry_id, "REJECTED", reason,
                                           ("CANDIDATE", "FAILED"))
        if rejected is None:
            raise HTTPException(409, "当前知识状态不能拒绝")
        return rejected
    file, sql = await asyncio.to_thread(validated_knowledge_sql, entry["artifact_id"], actor)
    if file["sha256"] != entry["sha256"]:
        raise HTTPException(409, "候选 SQL 已变更")
    reserved = await asyncio.to_thread(knowledge_review.transition, actor, entry_id, "SYNCING", reason,
                                       ("CANDIDATE", "FAILED"))
    if reserved is None:
        raise HTTPException(409, "当前知识状态不能发布")
    try:
        await knowledge_review.sync_native(entry["project_id"], entry, sql)
    except (httpx.HTTPError, ValueError) as exc:
        await asyncio.to_thread(knowledge_review.transition, actor, entry_id, "FAILED", reason, ("SYNCING",))
        raise HTTPException(502, "数据助手未确认知识写入，可重试") from exc
    return await asyncio.to_thread(knowledge_review.transition, actor, entry_id, "PUBLISHED", reason, ("SYNCING",))


@app.get("/v1/jobs")
def jobs(actor=Depends(owner), engine: Literal["airflow"] | None = None, status: str | None = None):
    with store.connect() as db:
        return db.execute("""
            SELECT * FROM external_job WHERE (%s::text IS NULL OR engine=%s)
              AND (%s::text IS NULL OR lifecycle_state=upper(%s))
            ORDER BY started_at DESC LIMIT 100
        """, (engine, engine, status, status)).fetchall()


@app.post("/v1/jobs/candidate/{project_id}", status_code=202)
def start_candidate_job(
    project_id: Literal["lever", "retail", "retail_integrated"], actor=Depends(owner),
    request_id: UUID | None = Header(default=None, alias="Idempotency-Key"),
    projection_artifact: UUID | None = None,
):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    if project_id == "retail":
        require_prepared_retail(actor)

    projection = None
    if projection_artifact is not None:
        if project_id != "retail":
            raise HTTPException(409, "投影产物只支持 Retail 开发作业")
        file, path = owned_artifact(projection_artifact, actor)
        workflow = graph(file["workflow_id"], actor)
        revision = workflow["workflow"]
        reports = [row for row in workflow["artifacts"]
                   if row["logical_key"] == "dbt" and row["logical_name"] == "dbt_report.json"
                   and row["validation_status"] == "PASSED"]
        if (file["logical_name"] != "model_candidate.sql" or file["project_id"] != "retail"
                or file["validation_status"] != "PASSED" or revision["mode"] != "candidate"
                or file["revision"] != revision["revision"] or revision["status"] != "SUCCESS" or len(reports) != 1):
            raise HTTPException(409, "需要当前已通过的 Retail 工作流及模型 SQL")
        _, report_path = owned_artifact(reports[0]["id"], actor)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        candidate = report.get("candidate_projection") or {}
        if (report.get("snapshot_sha256") != RETAIL_SOURCE_SHA
                or candidate.get("source_sql_sha256") != file["sha256"] or not candidate.get("sql_sha256")):
            raise HTTPException(409, "工作流报告未验证这份模型 SQL")
        sql = path.read_bytes().decode("utf-8")
        try:
            validate_warehouse_projection(sql)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        projection = {"artifact_id": str(projection_artifact), "sql": sql, "source_sql_sha256": file["sha256"],
                      "dbt_sql_sha256": candidate["sql_sha256"], "snapshot_sha256": RETAIL_SOURCE_SHA}
    try:
        options = {"projection": projection} if projection is not None else {}
        return operations.submit_preview(project_id, request_id=request_id, **options)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    except (ApiError, ConfigError, RequestException) as exc:
        raise HTTPException(503, "Airflow 暂时无法启动候选作业") from exc


@app.post("/v1/jobs/{job_id}/refresh")
def refresh_candidate_job(job_id: UUID, actor=Depends(owner)):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    with store.connect() as db:
        job = db.execute("""
            SELECT job_id, run_id, mode FROM external_job WHERE id=%s AND engine='airflow'
        """, (job_id,)).fetchone()
    if job is None or job["job_id"] not in (*operations.VALIDATION_DAGS.values(), operations.RELEASE_DAG):
        raise HTTPException(404, "受管作业不存在")
    try:
        return operations.refresh_run(job["job_id"], job["run_id"], mode=job["mode"])
    except (ApiError, ConfigError, RequestException) as exc:
        raise HTTPException(503, "Airflow 暂时无法刷新作业") from exc


@app.post("/v1/jobs/{job_id}/retry", status_code=202)
def retry_candidate_job(job_id: UUID, request: ActionReason, actor=Depends(owner),
                        request_id: UUID = Header(alias="Idempotency-Key")):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    try:
        return operations.retry_preview(job_id, request_id, request.reason.strip())
    except LookupError as error:
        raise HTTPException(404, str(error)) from None
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    except (ApiError, ConfigError, RequestException) as error:
        raise HTTPException(503, "Airflow 暂时无法重试候选作业") from error


@app.post("/v1/jobs/sync")
def sync_jobs(actor=Depends(owner)):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    if not (releases.RELEASES / "active").is_file():
        raise HTTPException(409, "尚未启用每日作业")
    try:
        return {"synced": operations.sync_release_runs()}
    except (ApiError, ConfigError, RequestException) as exc:
        raise HTTPException(503, "Airflow 暂时无法同步每日作业记录") from exc


@app.get("/v1/jobs/{job_id}/diagnostic")
def diagnose_job(job_id: UUID, actor=Depends(owner)):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    with store.connect() as db:
        job = db.execute("SELECT job_id,run_id FROM external_job WHERE id=%s AND engine='airflow'", (job_id,)).fetchone()
    if job is None or job["job_id"] not in (*operations.VALIDATION_DAGS.values(), operations.RELEASE_DAG):
        raise HTTPException(404, "Airflow 作业不存在")
    try:
        return operations.diagnose_run(job["job_id"], job["run_id"])
    except (ApiError, ConfigError, RequestException) as exc:
        raise HTTPException(503, "Airflow 暂时无法读取作业诊断") from exc


@app.get("/v1/jobs/{job_id}/recovery")
def job_recovery(job_id: UUID, actor=Depends(owner)):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    try:
        return operations.recovered_job(job_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (ApiError, ConfigError, RequestException) as exc:
        raise HTTPException(503, "Airflow 暂时无法复核恢复证据") from exc


def release_action(action, *args):
    try:
        return action(*args)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/v1/workflows/{workflow_id}/approvals")
def request_release(workflow_id: UUID, request: ReleaseRequest, actor=Depends(owner)):
    return release_action(releases.request, workflow_id, actor, request.reason)


@app.get("/v1/workflows/{workflow_id}/approvals")
def list_approvals(workflow_id: UUID, actor=Depends(owner)):
    with store.connect() as db:
        workflow_for(db, workflow_id, actor)
        approvals = db.execute("""
            SELECT a.*, t.revision FROM approval a JOIN artifact f ON f.id=a.artifact_id
            JOIN task_attempt ta ON ta.id=f.attempt_id JOIN task t ON t.id=ta.task_id
            WHERE t.workflow_id=%s ORDER BY a.created_at DESC
        """, (workflow_id,)).fetchall()
    try:
        active = (releases.RELEASES / "active").read_text(encoding="ascii").strip()
    except (OSError, ValueError):
        active = None
    return [row | {"active": row["status"] == "DEPLOYED" and row["id"].hex == active} for row in approvals]


@app.post("/v1/approvals/{approval_id}/decision")
def decision(approval_id: UUID, request: ReleaseDecision, actor=Depends(owner)):
    return release_action(releases.decide, approval_id, actor, request.approved, request.reason)


@app.post("/v1/approvals/{approval_id}/activate")
def activate_release(approval_id: UUID, actor=Depends(owner)):
    return release_action(releases.activate, approval_id, actor)


@app.post("/v1/approvals/{approval_id}/run", status_code=202)
def run_release(approval_id: UUID, actor=Depends(owner), request_id: UUID = Header(alias="Idempotency-Key")):
    from datus_airflow_plugin.errors import ApiError, ConfigError
    from requests import RequestException

    release_action(releases.require_active_deployment, approval_id, actor)
    try:
        return operations.submit_release(approval_id, request_id)
    except (ApiError, ConfigError, RequestException) as error:
        raise HTTPException(503, "Airflow 暂时无法启动已发布作业") from error


@app.post("/v1/approvals/{approval_id}/dashboard")
def publish_dashboard(approval_id: UUID, actor=Depends(owner)):
    from psycopg import Error as DatabaseError
    from requests import RequestException
    from datus_superset_plugin.errors import ApiError

    release_action(releases.require_active_deployment, approval_id, actor)
    try:
        result = bi.approved_dashboard(approval_id)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    except (DatabaseError, RequestException, ApiError) as exc:
        raise HTTPException(503, "Serving 或 Superset 暂时无法提供发布看板") from exc
    return {**result, "url": "/boards/lever/published"}


@app.get("/v1/evaluations/requests")
def evaluation_requests(actor=Depends(owner)):
    details = integration_acceptance_details(evaluation_queue.acceptance_path())
    stages = {stage: row["status"] for stage, row in details.items()}
    enabled = all(status == "passed" for status in stages.values())
    with store.connect() as db:
        items = db.execute("""
            SELECT id,spec,status,result_ids,error_category,created_at,started_at,finished_at
            FROM evaluation_request WHERE owner=%s ORDER BY created_at DESC LIMIT 30
        """, (actor,)).fetchall()
    for item in items:
        if item["status"] == "FAILED" and item["spec"]["suite"] == "dacomp-de-impl":
            candidate = next((run for run in reversed(item["result_ids"]) if (
                ROOT / "workspaces/evaluation-predictions" / run.hex / "checkpoint.json"
            ).is_file()), None)
            if candidate is not None:
                try:
                    evaluation_queue.validate_request(evaluation_queue.EvaluationRequest(
                        **(item["spec"] | {"rounds": 1, "resume_from": candidate}),
                    ))
                except ValueError:
                    continue
                item["resume_from"] = candidate
    return {"enabled": enabled, "stages": stages,
            "gate_errors": {stage: row for stage, row in details.items() if row["status"] == "invalid"},
            "groups": list(evaluation_queue.GROUPS), "items": items,
            "primary_suite": evaluation_queue.primary_suite()}


@app.post("/v1/evaluations", status_code=202)
def launch_evaluation(payload: evaluation_queue.EvaluationRequest, actor=Depends(owner),
                      request_key: UUID = Header(alias="Idempotency-Key")):
    try:
        _, checksum = evaluation_queue.acceptance_snapshot()
    except (OSError, ValueError, KeyError, TypeError):
        raise HTTPException(409, "正式测评需先通过 S0–S6 验收") from None
    try:
        item = evaluation_queue.validate_request(payload)
        row = evaluation_queue.submit(actor, request_key, item, checksum)
    except FileExistsError as error:
        raise HTTPException(409, str(error)) from None
    except (ValueError, RuntimeError) as error:
        raise HTTPException(422, str(error)) from None
    return {"id": row["id"], "status": row["status"], "result_ids": row["result_ids"]}


@app.post("/v1/evaluations/matrix", status_code=202)
def launch_evaluation_matrix(payload: evaluation_queue.EvaluationRequest, actor=Depends(owner),
                             request_key: UUID = Header(alias="Idempotency-Key")):
    try:
        _, checksum = evaluation_queue.acceptance_snapshot()
    except (OSError, ValueError, KeyError, TypeError):
        raise HTTPException(409, "正式测评需先通过 S0–S6 验收") from None
    try:
        rows = evaluation_queue.submit_matrix(actor, request_key, payload, checksum)
    except FileExistsError as exc:
        raise HTTPException(409, str(exc)) from exc
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(422, str(exc)) from exc
    return {"items": [{"id": row["id"], "group": row["spec"]["group"], "status": row["status"]} for row in rows]}


@app.get("/v1/evaluations")
def evaluation_runs(actor=Depends(owner)):
    base = ROOT / "workspaces/evaluations"
    return [
        {"id": file.parent.name, **json.loads(file.read_text(encoding="utf-8"))}
        for file in sorted(base.glob("*/run.json"), key=lambda path: path.stat().st_mtime, reverse=True)
    ]


@app.get("/v1/evaluations/{run_id}")
def evaluation_run(run_id: UUID, actor=Depends(owner)):
    path = ROOT / "workspaces/evaluations" / run_id.hex / "run.json"
    if not path.is_file():
        raise HTTPException(404, "测评记录不存在")
    metadata = json.loads(path.read_text(encoding="utf-8"))
    with store.connect() as db:
        cases = db.execute("""
            SELECT task_id,round,status,native_score,passed,elapsed_ms,tokens,tool_calls,
                   error_category,native_report_ref,trace_ref
            FROM evaluation_case_result WHERE run_id=%s ORDER BY task_id,round
        """, (run_id,)).fetchall()
    return {**metadata, "cases": cases, "statistics": pass_statistics(cases)}


@app.get("/v1/evaluations/{run_id}/files/{kind}")
def evaluation_file(run_id: UUID, kind: Literal["report", "log", "diagnostic"], actor=Depends(owner),
                    task_id: str | None = None, round: int | None = Query(default=None, ge=1),
                    evidence: str | None = Query(default=None, pattern=r"^[a-z0-9_-]+\.log$", max_length=100)):
    directory = ROOT / "workspaces/evaluations" / run_id.hex
    summary = directory / "run.json"
    if not summary.is_file():
        raise HTTPException(404, "测评记录不存在")
    metadata = json.loads(summary.read_text(encoding="utf-8"))
    name = metadata.get("native_report" if kind == "report" else "native_log")
    if task_id is not None and round is not None:
        with store.connect() as db:
            entry = db.execute("""
                SELECT native_report_ref,trace_ref FROM evaluation_case_result
                WHERE run_id=%s AND task_id=%s AND round=%s
            """, (run_id, task_id, round)).fetchone()
        if kind == "diagnostic":
            recorded = any(
                item.get("task_id") == task_id and item.get("round") == round
                and any(finding.get("evidence") == evidence for finding in item.get("items", []))
                for item in metadata.get("attribution", [])
            )
            if not evidence or not recorded or not entry or not entry["native_report_ref"]:
                raise HTTPException(404, "归因证据不可用")
            name = (Path(entry["native_report_ref"]).parent / "agent" / evidence).as_posix()
        else:
            name = entry["native_report_ref" if kind == "report" else "trace_ref"] if entry else None
    elif kind == "diagnostic":
        raise HTTPException(404, "归因证据不可用")
    if not name:
        raise HTTPException(404, "原生证据不可用")
    file = (directory / name).resolve()
    if not file.is_relative_to(directory.resolve()) or not file.is_file():
        raise HTTPException(404, "原生证据不可用")
    return FileResponse(file, media_type="text/plain", filename=file.name)


@app.get("/v1/knowledge/repair-patterns")
def repair_patterns(actor=Depends(owner)):
    try:
        return contract_runner.list_repair_patterns(contract_runner.DEFAULT_KNOWLEDGE)
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "修复经验库暂不可用") from exc


@app.get("/v1/knowledge/repair-patterns/{code}/evidence")
def repair_pattern_evidence(code: str, scope: contract_runner.RepairScope,
                            limit: int = Query(default=10, ge=1, le=50), actor=Depends(owner)):
    try:
        rows = contract_runner.list_repair_evidence(code, scope, contract_runner.DEFAULT_KNOWLEDGE, limit=limit)
    except LookupError as exc:
        raise HTTPException(404, "找不到该修复规则或场景") from exc
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "修复经验库暂不可用") from exc
    return {"evidence": rows}


PortableContract = contract_runner.ProjectionContract | reconciliation.ReconciliationContract


class PortableContractInput(BaseModel):
    dataset: str = Field(min_length=1, max_length=180)
    right_dataset: str | None = Field(default=None, min_length=1, max_length=180)
    input_revision: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    capture_full_result: bool = False
    contract: PortableContract
    candidate: str | None = Field(default=None, max_length=24000)
    preview_limit: int = Field(default=0, ge=0, le=50)


@app.get("/v1/contract-runner/datasets")
def portable_contract_datasets(actor=Depends(owner), x_workspace_owner: str = Header(default="", max_length=180)):
    published = set(workspace_jobs.published_datasets(x_workspace_owner))
    return {"datasets": [name for name in contract_runner.registered_datasets()
                         if portable_dataset_visible(name, x_workspace_owner, published)]}


def portable_snapshot_prefix(workspace_owner):
    return f"snapshot-{digest(workspace_owner.encode()).hexdigest()[:24]}-"


def portable_dataset_visible(name, workspace_owner, published=()):
    if name.casefold().startswith("release-"):
        return name in published
    return not name.startswith("snapshot-") or (bool(workspace_owner) and name.startswith(portable_snapshot_prefix(workspace_owner)))


def portable_dataset(name, workspace_owner):
    is_release = name.casefold().startswith("release-")
    expected = workspace_jobs.publication_checksum(workspace_owner, name) if is_release else None
    if not portable_dataset_visible(name, workspace_owner, {name} if expected else ()):
        raise LookupError("Unknown dataset")
    path = contract_runner.registered_dataset(name)
    if is_release:
        try:
            workspace_publication.verify_publication(path, expected)
        except (OSError, ValueError) as exc:
            raise HTTPException(409, "发布数据集已变化或无法核验，请恢复原文件或重新发布。") from exc
    return path


class PortableSnapshotInput(BaseModel):
    columns: list[str] = Field(min_length=1, max_length=64)
    rows: list[list[str | int | float | bool | None]] = Field(max_length=1000)
    column_types: dict[str, str] = Field(default_factory=dict, max_length=64)
    expected_rows: int | None = Field(default=None, ge=0, le=1000)
    audit_id: UUID | None = None
    result_source: str | None = Field(default=None, max_length=240)


def snapshot_column_type(declared, values):
    if "[MASKED]" in values:
        return "VARCHAR"
    kind = declared.strip().upper()
    if kind in {"DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE",
                "SMALLINT", "INTEGER", "BIGINT", "BOOLEAN", "DOUBLE", "FLOAT"}:
        return kind
    decimal = re.fullmatch(r"(?:NUMERIC|DECIMAL)\((\d{1,2}),\s*(\d{1,2})\)", kind)
    if decimal:
        precision, scale = map(int, decimal.groups())
        if 0 <= scale <= precision <= 38 and precision > 0:
            return f"DECIMAL({precision},{scale})"
    present = {type(value) for value in values if value is not None}
    return {bool: "BOOLEAN", int: "BIGINT", float: "DOUBLE"}.get(next(iter(present)), "VARCHAR") if len(present) == 1 else "VARCHAR"


@app.post("/v1/contract-runner/snapshot", status_code=201)
def register_portable_snapshot(payload: PortableSnapshotInput, actor=Depends(owner),
                               x_workspace_owner: str = Header(min_length=1, max_length=180)):
    size = len(payload.columns)
    if any(len(row) != size for row in payload.rows) or len(payload.model_dump_json().encode("utf8")) > 4 * 1024 * 1024:
        raise HTTPException(422, "数据快照超限或字段不齐")
    checked = payload.expected_rows is not None
    if checked and (payload.expected_rows != len(payload.rows) or payload.audit_id is None):
        raise HTTPException(422, "完整快照缺少一致的行数或审计证据")
    labels = [column if re.fullmatch(contract_runner.NAME, column) else f"column_{index + 1}"
              for index, column in enumerate(payload.columns)]
    if len({label.lower() for label in labels}) != size:
        labels = [f"column_{index + 1}" for index in range(size)]
    values = list(zip(*payload.rows)) if payload.rows else [()] * size
    types = [snapshot_column_type(payload.column_types.get(name, ""), column)
             for name, column in zip(payload.columns, values, strict=True)]
    directory = contract_runner.DATASET_DIRECTORY
    directory.mkdir(parents=True, exist_ok=True)
    name = f"{portable_snapshot_prefix(x_workspace_owner)}{uuid4().hex[:16]}.duckdb"
    pending = directory / (name + ".upload")
    target = directory / name
    receipt_path = contract_runner.snapshot_receipt_path(target)
    receipt = {"mode": "row_count_checked" if checked else "sample", "rows": len(payload.rows)}
    if checked:
        receipt.update(audit_id=str(payload.audit_id), source=payload.result_source,
                       expected_rows=payload.expected_rows)
    columns = ", ".join(f"{contract_runner.identifier(label)} {kind}" for label, kind in zip(labels, types, strict=True))
    try:
        with duckdb.connect(str(pending), config={"enable_external_access": "false"}) as db:
            db.execute(f"CREATE TABLE snapshot ({columns})")
            if payload.rows:
                db.executemany(f"INSERT INTO snapshot VALUES ({', '.join(['?'] * size)})", payload.rows)
        if checked:
            receipt["file_sha256"] = sha256(pending)
        receipt_path.write_text(json.dumps(receipt, ensure_ascii=False), encoding="utf-8")
        pending.replace(target)
    except (duckdb.Error, OverflowError) as exc:
        raise HTTPException(422, "无法将取样写入 DuckDB 快照") from exc
    finally:
        pending.unlink(missing_ok=True)
        if not target.is_file():
            receipt_path.unlink(missing_ok=True)
    return {"dataset": name, "rows": len(payload.rows), "columns": dict(zip(labels, payload.columns, strict=True)),
            "sample": not checked, "capture": receipt}


@app.post("/v1/contract-runner/datasets", status_code=201)
async def register_portable_dataset(request: Request, filename: str = Query(min_length=8, max_length=120),
                                    actor=Depends(owner)):
    if not filename.lower().endswith(".duckdb") or any(char in filename for char in "/\\"):
        raise HTTPException(422, "请选择 DuckDB 文件")
    name = uuid4().hex[:12] + "-" + re.sub(r"[^\w.() -]", "_", filename[:-7]).strip(". ") + ".duckdb"
    directory = contract_runner.DATASET_DIRECTORY
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    pending = directory / (name + ".upload")
    total = 0
    try:
        with pending.open("xb") as file:
            async for chunk in request.stream():
                total += len(chunk)
                if total > 128 * 1024 * 1024:
                    raise HTTPException(413, "单个文件上限为 128 MB")
                file.write(chunk)
        await asyncio.to_thread(contract_runner.describe_dataset, pending)
        pending.replace(target)
    except duckdb.Error as exc:
        raise HTTPException(422, "文件无法作为 DuckDB 数据库读取") from exc
    finally:
        pending.unlink(missing_ok=True)
    return {"dataset": name}


@app.get("/v1/contract-runner/catalog")
def portable_contract_catalog(dataset: str = Query(min_length=1, max_length=180), actor=Depends(owner),
                              x_workspace_owner: str = Header(default="", max_length=180)):
    try:
        source = portable_dataset(dataset, x_workspace_owner)
        capture = contract_runner.snapshot_receipt(source)
        return contract_runner.describe_dataset(source) | {"capture": capture}
    except LookupError as exc:
        raise HTTPException(404, "找不到已登记的 DuckDB 数据集") from exc
    except (OSError, duckdb.Error) as exc:
        raise HTTPException(422, "无法读取 DuckDB 数据集的字段目录") from exc


@app.post("/v1/contract-runner/run")
def portable_contract_run(payload: PortableContractInput, actor=Depends(owner),
                          x_workspace_owner: str = Header(default="", max_length=180)):
    return execute_portable_contract(payload, workspace_owner=x_workspace_owner)


class PortableTableInput(BaseModel):
    dataset: str = Field(min_length=1, max_length=180)
    schema_name: str = Field(min_length=1, max_length=256)
    table: str = Field(min_length=1, max_length=256)


@app.post("/v1/contract-runner/profile")
def portable_table_profile(payload: PortableTableInput, actor=Depends(owner),
                           x_workspace_owner: str = Header(default="", max_length=180)):
    try:
        source = portable_dataset(payload.dataset, x_workspace_owner)
        revision = contract_runner.input_revision(source, payload, None)
        profile = contract_runner.profile_dataset(source, payload.schema_name, payload.table)
        contract_runner.verify_revision(revision, source, payload, None)
        return profile | {"capture": contract_runner.snapshot_receipt(source), "input_revision": revision}
    except LookupError as exc:
        raise HTTPException(404, "找不到数据集或数据表") from exc
    except contract_runner.InputRevisionChanged as exc:
        raise HTTPException(409, "画像期间数据集发生变化，请重试") from exc
    except duckdb.InterruptException as exc:
        raise HTTPException(408, "数据画像超时，请缩小数据集") from exc
    except (OSError, duckdb.Error) as exc:
        raise HTTPException(422, "无法读取数据表画像") from exc


@app.post("/v1/contract-runner/preflight")
def portable_contract_preflight(payload: PortableContractInput, actor=Depends(owner),
                                x_workspace_owner: str = Header(default="", max_length=180)):
    return execute_portable_contract(payload, preflight=True, workspace_owner=x_workspace_owner)


def execute_portable_contract(payload, *, preflight=False, workspace_owner=""):
    try:
        source = portable_dataset(payload.dataset, workspace_owner)
        execute = (reconciliation.run if isinstance(payload.contract, reconciliation.ReconciliationContract)
                   else contract_runner.run)
        options = {"preview_limit": payload.preview_limit, "preflight": preflight, "revision": payload.input_revision,
                   "capture_full_result": payload.capture_full_result}
        if workspace_owner:
            options["checkpoint_scope"] = workspace_owner
        if payload.right_dataset is not None:
            if execute is not reconciliation.run:
                raise HTTPException(422, "仅对账任务可以选择第二个数据库")
            options["right_database"] = portable_dataset(payload.right_dataset, workspace_owner)
        return execute(source, payload.contract, payload.candidate, contract_runner.DEFAULT_KNOWLEDGE,
                       **options)
    except LookupError as exc:
        raise HTTPException(404, "找不到已登记的 DuckDB 数据集") from exc
    except contract_runner.InputRevisionChanged as exc:
        raise HTTPException(409, "数据文件、契约或候选 SQL 已变化，请重新预检。") from exc
    except (OSError, ValueError, duckdb.Error, sqlite3.Error) as exc:
        raise HTTPException(422, "无法执行契约，请核对数据源和任务定义") from exc


@app.post("/v1/contract-runner/guidance")
def portable_contract_guidance(contract: PortableContract, cross_file: bool = False, actor=Depends(owner)):
    try:
        if isinstance(contract, reconciliation.ReconciliationContract):
            scope = reconciliation.task_scope(cross_file)
            guidance = reconciliation.approved_guidance(contract, contract_runner.DEFAULT_KNOWLEDGE, cross_file=cross_file)
        else:
            if cross_file:
                raise HTTPException(422, "仅对账任务支持跨文件")
            scope = contract.repair_scope
            guidance = contract_runner.approved_contract_guidance(contract, contract_runner.DEFAULT_KNOWLEDGE)
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "修复经验库暂不可用") from exc
    return {"scope": scope, "guidance": guidance}


class RepairPatternDecision(BaseModel):
    approved: bool | None
    scope: contract_runner.RepairScope | None = None


@app.post("/v1/knowledge/repair-patterns/{code}/decision")
def decide_repair_pattern(code: str, decision: RepairPatternDecision, actor=Depends(owner)):
    try:
        status = contract_runner.review_repair_pattern(code, decision.approved, contract_runner.DEFAULT_KNOWLEDGE,
                                                       scope=decision.scope)
    except LookupError as exc:
        raise HTTPException(404, "找不到已有验证证据的修复经验") from exc
    except ValueError as exc:
        raise HTTPException(422, "只有场景决定可以恢复为继承默认设置") from exc
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "修复经验库暂不可用") from exc
    return {"code": code, "status": status, "scope": decision.scope}


class BusinessAttributionInput(BaseModel):
    project: Literal["lever", "retail"]
    metric: str = Field(max_length=32)
    dimension: str = Field(max_length=32)
    baseline: date
    comparison: date


@app.get("/v1/business-attribution/options")
def business_attribution_options(project: Literal["lever", "retail"], actor=Depends(owner)):
    try:
        return business_attribution.project_options(project)
    except (OSError, ValueError, duckdb.Error) as exc:
        raise HTTPException(503, "归因分析数据源暂不可用") from exc


@app.post("/v1/business-attribution")
def business_attribution_run(payload: BusinessAttributionInput, actor=Depends(owner)):
    try:
        return business_attribution.compare(
            payload.project, payload.metric, payload.dimension, payload.baseline, payload.comparison,
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except (OSError, duckdb.Error) as exc:
        raise HTTPException(503, "归因分析数据源暂不可用") from exc


class DatasetAttributionSource(BaseModel):
    dataset: str = Field(min_length=1, max_length=180)
    schema_name: str = Field(min_length=1, max_length=256)
    table: str = Field(min_length=1, max_length=256)
    date_column: str = Field(min_length=1, max_length=256)
    period: Literal["week", "month", "quarter"] = "month"


class DatasetAttributionPeriods(DatasetAttributionSource):
    before: date | None = None


class AttributionFilter(BaseModel):
    column: str = Field(min_length=1, max_length=256)
    value: str | None = Field(max_length=512)


class ScopedAttributionSource(DatasetAttributionSource):
    filters: list[AttributionFilter] = Field(default_factory=list, max_length=4)


class ScopedAttributionPeriods(ScopedAttributionSource):
    before: date | None = None


class DatasetAttributionValues(ScopedAttributionSource):
    field: str = Field(min_length=1, max_length=256)
    search: str = Field(default="", max_length=512)
    baseline: date | None = None
    comparison: date | None = None


class DatasetAttributionInput(ScopedAttributionSource):
    dimension: str = Field(min_length=1, max_length=256)
    value_column: str | None = Field(default=None, min_length=1, max_length=256)
    denominator_column: str | None = Field(default=None, min_length=1, max_length=256)
    baseline: date
    comparison: date
    discover_dimensions: bool = False
    check_history: bool = False


class ProjectSubmission(BaseModel):
    project: str = Field(min_length=1, max_length=100, pattern=r"\S")
    task: PortableContractInput | DatasetAttributionInput


class ProjectAction(BaseModel):
    id: UUID
    action: Literal["detail", "stop", "publish", "reject", "acknowledge", "check_now"]
    incident: UUID | None = None
    reason: str = Field(default="", max_length=500)


def project_sources(task, workspace):
    source = portable_dataset(task.dataset, workspace)
    right = portable_dataset(task.right_dataset, workspace) if task.right_dataset else None
    if right and not isinstance(task.contract, reconciliation.ReconciliationContract):
        raise ValueError("仅对账任务支持第二个数据集")
    for path in (source, right):
        if path and contract_runner.snapshot_receipt(path)["mode"] not in {"local_file", "row_count_checked"}:
            raise ValueError("后台发布需要本地库或已核对总行数的快照")
    return source, right


def execute_project_job(workspace, kind, spec, previous=None):
    if kind == "monitor":
        task = DatasetAttributionInput.model_validate(spec)
        source = portable_dataset(task.dataset, workspace)
        revision = contract_runner.input_revision(source, task, None)
        if previous and previous.get("revision") == revision and previous["status"] != "timeout":
            return previous
        periods = business_attribution.dataset_periods(
            source, task.schema_name, task.table, task.date_column, task.period, None,
            filters=[(item.column, item.value) for item in task.filters],
        )["periods"]
        if len(periods) < 2:
            return {"status": "insufficient_history", "revision": revision}
        task.comparison, task.baseline = (date.fromisoformat(item["start"]) for item in periods[:2])
        task.check_history = True
        report = dataset_attribution(task, actor=workspace, x_workspace_owner=workspace)
        contract_runner.verify_revision(revision, source, DatasetAttributionInput.model_validate(spec), None)
        return {"status": report["historical_check"]["status"], "revision": revision,
                "comparison": task.comparison.isoformat(),
                "metric": report["metric"], "history": report["historical_check"],
                "capture": report["capture"], "contributions": report["contributions"]}
    task = PortableContractInput.model_validate(spec)
    source, right = project_sources(task, workspace)
    contract_runner.verify_revision(task.input_revision, source, task.contract, task.candidate, right)
    preflight = execute_portable_contract(task, preflight=True, workspace_owner=workspace)
    if preflight["status"] != "PREFLIGHT_READY":
        return preflight
    findings = {item["category"] for item in preflight["draft_findings"]}
    report = execute_portable_contract(task, workspace_owner=workspace)
    report["matched_guidance"] = [item for item in preflight["guidance"] if item["code"] in findings]
    report["validator"] = list(reconciliation.CHECKPOINT_VALIDATOR)
    contract_runner.verify_revision(task.input_revision, source, task.contract, task.candidate, right)
    return report


@app.get("/v1/contract-runner/projects")
def project_list(actor=Depends(owner), x_workspace_owner: str = Header(min_length=1, max_length=180)):
    return workspace_jobs.listing(x_workspace_owner)


@app.post("/v1/contract-runner/projects", status_code=202)
def submit_project(payload: ProjectSubmission, actor=Depends(owner),
                   x_workspace_owner: str = Header(min_length=1, max_length=180)):
    task = payload.task
    try:
        if isinstance(task, PortableContractInput):
            source, right = project_sources(task, x_workspace_owner)
            contract_runner.verify_revision(task.input_revision, source, task.contract, task.candidate, right)
            task.input_revision = contract_runner.input_revision(source, task.contract, task.candidate, right)
            task.capture_full_result = False
            task.preview_limit = 0
            kind = "build"
        else:
            portable_dataset(task.dataset, x_workspace_owner)
            kind = "monitor"
        return {"id": workspace_jobs.enqueue(x_workspace_owner, payload.project.strip(), kind, task)}
    except LookupError as exc:
        raise HTTPException(404, "数据集不存在") from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/v1/contract-runner/project-action")
def project_action(payload: ProjectAction, actor=Depends(owner),
                   x_workspace_owner: str = Header(min_length=1, max_length=180)):
    def verify(item):
        task = PortableContractInput.model_validate(item["input"])
        source, right = project_sources(task, x_workspace_owner)
        contract_runner.verify_revision(task.input_revision, source, task.contract, task.candidate, right)
        if item["report"]["status"] != "PASSED" or not item["report"].get("sql"):
            raise ValueError("缺少已验证 SQL")
        if item["report"].get("validator") != list(reconciliation.CHECKPOINT_VALIDATOR):
            raise ValueError("校验程序已更新，请重新提交")
        return task, source, right

    try:
        if payload.action == "check_now":
            workspace_jobs.schedule_now(x_workspace_owner, str(payload.id))
        elif payload.action != "detail":
            if not payload.reason.strip():
                raise ValueError("请填写操作原因")
            if payload.action == "acknowledge":
                if payload.incident is None:
                    raise ValueError("请选择要确认的告警")
                workspace_jobs.acknowledge(x_workspace_owner, str(payload.id), str(payload.incident), payload.reason.strip())
            elif payload.action == "publish":
                identifier = str(payload.id)
                item = workspace_jobs.detail(x_workspace_owner, identifier)
                if item["state"] != "review":
                    raise ValueError("任务状态已更新，请刷新")
                task, source, right = verify(item)
                name = f"release-{uuid4().hex}.duckdb"
                destination = contract_runner.DATASET_DIRECTORY.resolve() / name
                committed = False
                try:
                    rows = workspace_publication.materialize(source, right, task.contract, item["report"], destination)
                    publication = {"dataset": name, "schema_name": "main", "table": "result",
                                   "rows": rows, "sha256": sha256(destination)}

                    def approve(current):
                        verify(current)
                        return current["report"] | {"publication": publication}

                    workspace_jobs.decide(x_workspace_owner, identifier, "publish", payload.reason.strip(), approve)
                    committed = True
                finally:
                    if not committed:
                        destination.unlink(missing_ok=True)
                        destination.with_name(name + ".wal").unlink(missing_ok=True)
            else:
                workspace_jobs.decide(x_workspace_owner, str(payload.id), payload.action, payload.reason.strip(), verify)
        return workspace_jobs.detail(x_workspace_owner, str(payload.id))
    except LookupError as exc:
        raise HTTPException(404, "找不到任务或数据集") from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    except (OSError, duckdb.Error) as exc:
        raise HTTPException(422, "无法生成发布数据集，审批仍待处理") from exc


@app.get("/v1/contract-runner/attribution/periods")
def dataset_attribution_periods(query: Annotated[DatasetAttributionPeriods, Query()], actor=Depends(owner),
                               x_workspace_owner: str = Header(default="", max_length=180)):
    return read_attribution_periods(query, x_workspace_owner, ())


@app.post("/v1/contract-runner/attribution/periods")
def scoped_attribution_periods(payload: ScopedAttributionPeriods, actor=Depends(owner),
                               x_workspace_owner: str = Header(default="", max_length=180)):
    return read_attribution_periods(payload, x_workspace_owner, [(item.column, item.value) for item in payload.filters])


def read_attribution_periods(query, workspace_owner, filters):
    try:
        source = portable_dataset(query.dataset, workspace_owner)
        return business_attribution.dataset_periods(source, query.schema_name, query.table,
                                                    query.date_column, query.period, query.before, filters=filters)
    except LookupError as exc:
        raise HTTPException(404, "找不到已登记的 DuckDB 数据集") from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except (OSError, duckdb.Error, OverflowError) as exc:
        raise HTTPException(422, "无法读取日期字段的期间") from exc


@app.post("/v1/contract-runner/attribution/filter-values")
def attribution_filter_values(payload: DatasetAttributionValues, actor=Depends(owner),
                              x_workspace_owner: str = Header(default="", max_length=180)):
    try:
        source = portable_dataset(payload.dataset, x_workspace_owner)
        return business_attribution.dataset_filter_values(
            source, payload.schema_name, payload.table, payload.date_column, payload.field, payload.period,
            baseline=payload.baseline, comparison=payload.comparison, search=payload.search,
            filters=[(item.column, item.value) for item in payload.filters],
        )
    except LookupError as exc:
        raise HTTPException(404, "找不到已登记的 DuckDB 数据集") from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except (OSError, duckdb.Error, OverflowError) as exc:
        raise HTTPException(422, "无法读取当前范围的筛选值") from exc


@app.post("/v1/contract-runner/attribution")
def dataset_attribution(payload: DatasetAttributionInput, actor=Depends(owner),
                        x_workspace_owner: str = Header(default="", max_length=180)):
    try:
        source = portable_dataset(payload.dataset, x_workspace_owner)
        revision = contract_runner.input_revision(source, payload, None)
        capture = contract_runner.snapshot_receipt(source)
        report = business_attribution.compare_dataset(
            source, payload.schema_name, payload.table, payload.date_column, payload.dimension,
            payload.baseline, payload.comparison, value_column=payload.value_column,
            denominator_column=payload.denominator_column, period=payload.period,
            filters=[(item.column, item.value) for item in payload.filters],
            discover_dimensions=payload.discover_dimensions,
            check_history=payload.check_history,
        )
        contract_runner.verify_revision(revision, source, payload, None)
        return report | {"capture": capture, "input_revision": revision}
    except LookupError as exc:
        raise HTTPException(404, "找不到已登记的 DuckDB 数据集") from exc
    except contract_runner.InputRevisionChanged as exc:
        raise HTTPException(409, "分析期间数据集发生变化，请重试") from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except (OSError, duckdb.Error, OverflowError) as exc:
        raise HTTPException(422, "无法读取分析数据，请检查数据集和指标类型") from exc


app.mount("/", StaticFiles(directory=ROOT / "web", html=True, check_dir=False), name="workbench")
