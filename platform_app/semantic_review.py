"""Review the version and evidence used for native Datus semantic publication."""

import json
from hashlib import sha256 as digest

from platform_app import store
from platform_app.lever import ROOT, sha256, project_directory
from platform_app.runtime import sync_semantics


def current(project):
    subject = project_directory(project, root=ROOT) / "subject"
    files = {p.relative_to(subject).as_posix(): sha256(p) for p in subject.rglob("*.yaml")}
    models = [name for name in files if name.startswith(f"semantic_models/{project}/")]
    if len(models) != 1:
        raise ValueError("A project must contain exactly one source semantic YAML")
    version = digest(json.dumps(files, sort_keys=True).encode()).hexdigest()
    evidence = ROOT / "workspaces" / project / "dosi_source_verification.json"
    info = {"project_id": project, "version": version, "evidence_sha256": None, "source_sha256": None,
            "model_path": f"/project/subject/{models[0]}"}
    try:
        checksum = sha256(evidence)
        _, report = sync_semantics.verified_model(project, evidence, checksum)
    except (OSError, ValueError):
        return info, evidence
    info.update(evidence_sha256=checksum, source_sha256=report["source_sha256"])
    return info, evidence


def history(project):
    with store.connect() as db:
        return db.execute("""
            SELECT project_id,version,evidence_sha256,actor,action,reason,happened_at
            FROM semantic_review WHERE project_id=%s ORDER BY happened_at DESC,version,action
        """, (project,)).fetchall()


def record(info, actor, action, reason):
    with store.connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"semantic-review:{info['project_id']}",))
        previous = db.execute("""
            SELECT action,evidence_sha256 FROM semantic_review WHERE project_id=%s AND version=%s
        """, (info["project_id"], info["version"])).fetchall()
        actions = {event["action"] for event in previous}
        required = {"DRAFT": None, "VALIDATED": "DRAFT", "PUBLISHED": "VALIDATED", "DEPRECATED": "PUBLISHED"}[action]
        if required and required not in actions:
            raise ValueError(f"{required} is required before {action}")
        if action != "DRAFT" and not info["evidence_sha256"]:
            raise ValueError("Current semantic evidence is required")
        if any(event["action"] != "DRAFT" and event["evidence_sha256"] != info["evidence_sha256"]
               for event in previous) or (
            "DEPRECATED" in actions and action != "DEPRECATED"
        ):
            raise ValueError("Semantic review has different evidence or is deprecated")
        if action == "PUBLISHED":
            bound = db.execute("""
                SELECT 1 FROM semantic_release
                WHERE project_id=%s AND version=%s AND evidence_sha256=%s AND status='SYNCED'
            """, (info["project_id"], info["version"], info["evidence_sha256"])).fetchone()
            if not bound:
                raise ValueError("Native Datus sync must confirm the reviewed version")
        db.execute("""
            INSERT INTO semantic_review(project_id,version,evidence_sha256,actor,action,reason)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """, (info["project_id"], info["version"], info["evidence_sha256"] or "", actor, action, reason))


def publishable(info):
    actions = {r["action"] for r in history(info["project_id"]) if r["version"] == info["version"]
               and r["evidence_sha256"] == info["evidence_sha256"]}
    return "VALIDATED" in actions and "DEPRECATED" not in actions
