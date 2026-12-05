"""Approval and deployment for verified Lever workflow artifacts."""

import json
import os
import shutil
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from uuid import uuid4

import yaml
from psycopg.types.json import Jsonb

from platform_app import lever, store
from platform_app.lever_release import (
    DAILY_DAG_ID, FULL_LAYERS, RELEASE_MODES, REQUISITION, bundle_for,
    verified_bundle, verify_opportunity_approval,
)
from platform_app.worker import artifact_path

RELEASES = lever.ROOT / "workspaces/releases/lever"
SCOPE = "lever.daily"


def checked_inputs(db, workflow_id, actor, artifact_id=None):
    workflow = db.execute(
        "SELECT * FROM workflow WHERE id=%s AND owner=%s FOR UPDATE", (workflow_id, actor),
    ).fetchone()
    if workflow is None:
        raise LookupError("工作流不存在")
    if workflow["project_id"] != "lever" or workflow["mode"] not in RELEASE_MODES:
        raise ValueError("发布需要 Lever 发布门禁工作流")
    selector = (workflow_id, workflow["revision"])
    states = db.execute(
        "SELECT status FROM task WHERE workflow_id=%s AND revision=%s", selector,
    ).fetchall()
    if {row["status"] for row in states} != {"SUCCESS"}:
        raise ValueError("当前工作流版本仍有未通过的任务")
    records = db.execute("""
        SELECT f.* FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id JOIN task t ON t.id=a.task_id
        WHERE t.workflow_id=%s AND t.revision=%s AND t.logical_key='model'
          AND a.status='SUCCESS' AND f.validation_status='PASSED'
          AND f.logical_name IN ('build_report.json','pipeline.sql','data_contract.yaml')
    """, selector).fetchall()
    items = {row["logical_name"]: row for row in records}
    if len(records) != 3 or set(items) != {"build_report.json", "pipeline.sql", "data_contract.yaml"} or (
        artifact_id and items["build_report.json"]["id"] != artifact_id
    ):
        raise ValueError("当前版本缺少绑定的发布产物")
    files = {}
    for name, row in items.items():
        path = artifact_path(row["relative_path"])
        if not path.is_file() or lever.sha256(path) != row["sha256"]:
            raise ValueError(f"产物完整性检查失败：{name}")
        files[name] = path
    report = json.loads(files.pop("build_report.json").read_text(encoding="utf-8"))
    if (
        report["status"] != "PASSED" or not report["release_eligible"]
        or report["source_sha256"] != lever.SOURCE_HASH
        or report.get("runner_sha256") != lever.sha256(Path(lever.__file__))
        or report["sql_sha256"] != items["pipeline.sql"]["sha256"]
        or report.get("contract_sha256") != items["data_contract.yaml"]["sha256"]
    ):
        raise ValueError("质量报告与发布输入不一致，需重新生成产物")
    if report["proposed_corrections"] and report.get("proposal_sha256") != lever.sha256(lever.CORRECTIONS):
        raise ValueError("业务修订版本已变更")
    if report.get("validation_profile", REQUISITION) != RELEASE_MODES[workflow["mode"]]:
        raise ValueError("质量报告与工作流发布范围不符")
    if RELEASE_MODES[workflow["mode"]] == FULL_LAYERS:
        validate_full_layer_report(report)
    return workflow, items["build_report.json"], files, report


def validate_full_layer_report(report):
    layers = yaml.safe_load((lever.DATA / "config/layer_dependencies.yaml").read_text(encoding="utf-8"))["layers"]
    expected = {f"{layer}.{name}" for layer, spec in layers.items() for name in spec["tables"]}
    replay = report.get("rerun_by_model") or {}
    if (not report.get("correction_approval") or not report.get("proposed_corrections")
            or set(replay) != expected or any(replay.values())
            or not expected.issubset(report.get("assets", {}))
            or not report.get("quality") or any(check["violations"] for check in report["quality"])):
        raise ValueError("完整发布需要通过全分层质量检查及重跑对账")
    verify_opportunity_approval(report.get("opportunity_approval"), report["sql_sha256"])


def request(workflow_id, actor, reason):
    with store.connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(638403695)")
        _, artifact, _, _ = checked_inputs(db, workflow_id, actor)
        db.execute("""
            UPDATE approval SET status='EXPIRED'
            WHERE artifact_id=%s AND scope=%s AND status='PENDING' AND expires_at<=now()
        """, (artifact["id"], SCOPE))
        existing = db.execute("""
            SELECT * FROM approval WHERE artifact_id=%s AND scope=%s AND status='PENDING'
        """, (artifact["id"], SCOPE)).fetchone()
        if existing:
            return existing
        row = db.execute("""
            INSERT INTO approval (id,artifact_id,artifact_hash,scope,actor,status,reason,expires_at)
            VALUES (%s,%s,%s,%s,%s,'PENDING',%s,now()+interval '24 hours') RETURNING *
        """, (uuid4(), artifact["id"], artifact["sha256"], SCOPE, actor, reason)).fetchone()
        store.event(db, workflow_id, "RELEASE_APPROVAL_REQUESTED", payload={"approval_id": str(row["id"])})
        return row


def get_approval(db, approval_id, actor):
    row = db.execute("""
        SELECT a.*,t.workflow_id,(a.expires_at>now()) AS current
        FROM approval a JOIN artifact f ON f.id=a.artifact_id JOIN task_attempt ta ON ta.id=f.attempt_id
        JOIN task t ON t.id=ta.task_id JOIN workflow w ON w.id=t.workflow_id
        WHERE a.id=%s AND w.owner=%s AND a.scope=%s FOR UPDATE OF a
    """, (approval_id, actor, SCOPE)).fetchone()
    if not row:
        raise LookupError("审批不存在")
    return row


def decide(approval_id, actor, approved, reason):
    with store.connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(638403695)")
        row = get_approval(db, approval_id, actor)
        if row["status"] != "PENDING" or not row["current"]:
            raise ValueError("审批已经结束或过期")
        if approved:
            checked_inputs(db, row["workflow_id"], actor, row["artifact_id"])
        status = "APPROVED" if approved else "REJECTED"
        db.execute("UPDATE approval SET status=%s,decided_at=now(),decision_reason=%s WHERE id=%s",
                   (status, reason, approval_id))
        store.event(db, row["workflow_id"], "RELEASE_" + status, payload={"approval_id": str(approval_id)})
        return {"id": approval_id, "status": status}


def activate(approval_id, actor):
    with store.connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(638403695)")
        row = get_approval(db, approval_id, actor)
        if row["status"] != "DEPLOYED":
            if row["status"] != "APPROVED" or not row["current"]:
                raise ValueError("激活需要有效的发布审批")
            workflow, artifact, files, report = checked_inputs(db, row["workflow_id"], actor, row["artifact_id"])
            if artifact["sha256"] != row["artifact_hash"]:
                raise ValueError("已审批的质量报告哈希不匹配")
            manifest = stage(approval_id, files, report, row["artifact_hash"])
            db.execute("""
                INSERT INTO deployment (id,workflow_id,revision,manifest,activated_at)
                VALUES (%s,%s,%s,%s,clock_timestamp())
            """, (approval_id, workflow["id"], workflow["revision"], Jsonb(manifest)))
            db.execute("UPDATE approval SET status='DEPLOYED' WHERE id=%s", (approval_id,))
            store.event(db, workflow["id"], "RELEASE_DEPLOYED", payload={"release_id": approval_id.hex})
    with store.connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(638403695)")
        latest = db.execute("SELECT id FROM deployment ORDER BY activated_at DESC,id DESC LIMIT 1").fetchone()
        set_active(latest["id"])
        deployment = db.execute("SELECT * FROM deployment WHERE id=%s", (approval_id,)).fetchone()
        return deployment | {"active": latest["id"] == approval_id}


def require_active_deployment(approval_id, actor):
    with store.connect() as db:
        row = get_approval(db, approval_id, actor)
        deployment = db.execute("SELECT manifest FROM deployment WHERE id=%s", (approval_id,)).fetchone()
        pointer = RELEASES / "active"
        if (row["status"] != "DEPLOYED" or deployment is None or not pointer.is_file()
                or pointer.read_text(encoding="ascii").strip() != approval_id.hex):
            raise ValueError("只有当前已启用且经过审批的版本可以触发生产作业")
        _, manifest = verified_bundle(RELEASES, approval_id)
        if manifest != deployment["manifest"]:
            raise ValueError("部署文件与已审批版本不一致")


def stage(release_id, files, report, artifact_hash):
    if report["status"] != "PASSED" or not report["release_eligible"]:
        raise ValueError("未通过发布门禁的产物不能部署")
    RELEASES.mkdir(parents=True, exist_ok=True)
    destination = bundle_for(RELEASES, release_id)
    profile = report.get("validation_profile", REQUISITION)
    if profile not in RELEASE_MODES.values():
        raise ValueError("发布验证范围无效")
    if profile == FULL_LAYERS:
        validate_full_layer_report(report)
    manifest = {
        "id": release_id.hex, "report_sha256": artifact_hash, "runner_sha256": report["runner_sha256"],
        "dag_id": DAILY_DAG_ID, "git_ref": store.workspace_git_ref(),
        "has_corrections": bool(report["proposed_corrections"]),
        "validation_profile": profile,
        "files": {"pipeline.sql": report["sql_sha256"], "data_contract.yaml": report["contract_sha256"]},
    }
    with TemporaryDirectory(dir=RELEASES) as temp:
        bundle = Path(temp) / "bundle"
        bundle.mkdir()
        for name, source in files.items():
            shutil.copyfile(source, bundle / name)
        if manifest["has_corrections"]:
            shutil.copyfile(lever.CORRECTIONS, bundle / "corrections.json")
            approval = bundle / "correction_approval.json"
            approval.write_text(json.dumps(report["correction_approval"]), encoding="utf-8")
            manifest["files"].update({
                "corrections.json": report["proposal_sha256"], "correction_approval.json": lever.sha256(approval),
            })
        if profile == FULL_LAYERS:
            approval = bundle / "opportunity_approval.json"
            approval.write_text(json.dumps(report["opportunity_approval"]), encoding="utf-8")
            manifest["files"]["opportunity_approval.json"] = lever.sha256(approval)
        for name, digest in manifest["files"].items():
            if lever.sha256(bundle / name) != digest:
                raise ValueError(f"发布文件在复制期间发生变更：{name}")
        (bundle / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        if not destination.exists():
            bundle.rename(destination)
    _, existing = verified_bundle(RELEASES, release_id)
    required = ("id", "report_sha256", "runner_sha256", "has_corrections", "files")
    if (any(existing.get(key) != manifest[key] for key in required)
            or existing.get("validation_profile", REQUISITION) != profile):
        raise ValueError("发布目录与已审批清单不一致")
    return existing


def set_active(release_id):
    verified_bundle(RELEASES, release_id)
    with NamedTemporaryFile(mode="w", encoding="ascii", dir=RELEASES, delete=False) as pointer:
        pointer.write(release_id.hex)
    try:
        os.replace(pointer.name, RELEASES / "active")
    finally:
        Path(pointer.name).unlink(missing_ok=True)
