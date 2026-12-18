"""Transactional workflow state and immutable artifact metadata."""

import os
import json
import shutil
import subprocess
from contextvars import ContextVar
from contextlib import contextmanager
from uuid import uuid4

import psycopg
import networkx as nx
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb

from platform_app.contracts import validate_plan
from platform_app import asset_catalog
from platform_app.lever import ROOT, sha256
from platform_app.quality_audit import register

ARTIFACT_ROOT = ROOT / "workspaces/runs"
SCHEDULER_LOCK = 638403693
_connection_options = ContextVar("connection_options", default={})


@contextmanager
def use_schema(name):
    if not name.isascii() or not name.replace("_", "").isalnum():
        raise ValueError("Invalid isolated schema name")
    token = _connection_options.set({"options": f"-c search_path={name}"})
    try:
        yield
    finally:
        _connection_options.reset(token)


def workspace_git_ref(path=ROOT):
    git = shutil.which("git")
    if not git:
        return None
    result = subprocess.run([git, "rev-parse", "HEAD"], cwd=path, capture_output=True, text=True, check=False)
    return result.stdout.strip() if result.returncode == 0 else None


def artifact_path(relative_path):
    path = (ARTIFACT_ROOT / relative_path).resolve()
    if not path.is_relative_to(ARTIFACT_ROOT.resolve()):
        raise ValueError("Artifact path is outside the workspace")
    return path


def artifact_matches(file):
    try:
        path = artifact_path(file["relative_path"])
        return path.is_file() and sha256(path) == file["sha256"]
    except (ValueError, OSError):
        return False


def setting(name, default=None):
    if name in os.environ:
        return os.environ[name]
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            key, separator, value = line.partition("=")
            if separator and key.strip() == name:
                return value.strip().strip('"')
    return default


def connect(*, row_factory=dict_row):
    options = _connection_options.get()
    dsn = setting("PLATFORM_DATABASE_URL")
    if dsn:
        return psycopg.connect(dsn, row_factory=row_factory, connect_timeout=5, **options)
    password = setting("PLATFORM_DB_PASSWORD")
    if not password:
        raise RuntimeError("PLATFORM_DB_PASSWORD is required")
    return psycopg.connect(
        host="127.0.0.1", port=int(setting("PLATFORM_DB_PORT", "25439")), dbname="platform", user="platform",
        password=password, connect_timeout=5, row_factory=row_factory, **options,
    )


def migrate():
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import create_engine
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.pool import NullPool

    engine = create_engine("postgresql+psycopg://", creator=lambda: connect(row_factory=tuple_row), poolclass=NullPool)
    try:
        with engine.begin() as db:
            db.exec_driver_sql("SELECT pg_advisory_xact_lock(638403692)")
            config = Config()
            config.set_main_option("script_location", (ROOT / "migrations").as_posix().replace("%", "%%"))
            config.attributes["connection"] = db
            command.upgrade(config, "head")
    except OperationalError as error:
        if isinstance(error.orig, psycopg.OperationalError):
            raise error.orig from error
        raise
    finally:
        engine.dispose()


def event(db, workflow, kind, task=None, attempt=None, payload=None):
    db.execute(
        "INSERT INTO execution_event (workflow_id, task_id, attempt_id, kind, payload) VALUES (%s,%s,%s,%s,%s)",
        (workflow, task, attempt, kind, Jsonb(payload or {})),
    )


def create_workflow(project, goal, mode, owner, contracts):
    graph = validate_plan(contracts)
    workflow = uuid4()
    keys = {contract.key: uuid4() for contract in contracts}
    with connect() as db:
        db.execute("INSERT INTO workflow (id,project_id,goal,mode,owner) VALUES (%s,%s,%s,%s,%s)",
                   (workflow, project, goal, mode, owner))
        db.execute("INSERT INTO workflow_revision (workflow_id,revision,reason) VALUES (%s,1,'Created workflow')",
                   (workflow,))
        for contract in contracts:
            db.execute(
                "INSERT INTO task (id,workflow_id,revision,logical_key,contract) VALUES (%s,%s,1,%s,%s)",
                (keys[contract.key], workflow, contract.key, Jsonb(contract.model_dump())),
            )
        for parent, child in graph.edges:
            db.execute("INSERT INTO task_dependency VALUES (%s,%s)", (keys[child], keys[parent]))
        event(db, workflow, "WORKFLOW_CREATED")
    return workflow


def replan(workflow_id, owner, from_key, reason):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        workflow = db.execute("SELECT * FROM workflow WHERE id=%s AND owner=%s FOR UPDATE",
                              (workflow_id, owner)).fetchone()
        if workflow is None:
            raise LookupError("Workflow does not exist")
        revision = workflow["revision"]
        if revision >= 3:
            raise ValueError("Workflow reached the two-revision replan limit")
        nodes = db.execute("SELECT * FROM task WHERE workflow_id=%s AND revision=%s FOR UPDATE",
                           (workflow_id, revision)).fetchall()
        if any(task["status"] in {"RUNNING", "UNKNOWN", "WAITING_USER", "CANCEL_REQUESTED"} for task in nodes):
            raise ValueError("Resolve running, unconfirmed or interactive tasks first")
        previous = {task["logical_key"]: task for task in nodes}
        if from_key not in previous:
            raise ValueError("Unknown logical task key")
        graph = nx.DiGraph()
        graph.add_nodes_from(previous)
        for task in nodes:
            for dependency in task["contract"]["depends_on"]:
                graph.add_edge(dependency, task["logical_key"])
        invalidated = nx.descendants(graph, from_key) | {from_key}
        next_revision = revision + 1
        keys = {key: uuid4() for key in previous}
        db.execute("INSERT INTO workflow_revision (workflow_id,revision,reason) VALUES (%s,%s,%s)",
                   (workflow_id, next_revision, reason))
        for key in nx.topological_sort(graph):
            old = previous[key]
            reuse = key not in invalidated and old["status"] == "SUCCESS"
            if reuse:
                files = db.execute("""
                    SELECT f.* FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id
                    WHERE a.task_id=%s AND a.status='SUCCESS' AND f.validation_status='PASSED'
                """, (old["id"],)).fetchall()
                names = {file["logical_name"] for file in files}
                reuse = set(old["contract"]["outputs"]).issubset(names) and all(map(artifact_matches, files))
                if not reuse:
                    invalidated.update(nx.descendants(graph, key) | {key})
            db.execute("""
                INSERT INTO task (id,workflow_id,revision,logical_key,contract,status)
                VALUES (%s,%s,%s,%s,%s,%s)
            """, (keys[key], workflow_id, next_revision, key, Jsonb(old["contract"]), "SUCCESS" if reuse else "PENDING"))
            if reuse:
                attempt = uuid4()
                db.execute("""
                    INSERT INTO task_attempt (id,task_id,attempt_no,worker_id,lease_token,lease_until,status,finished_at)
                    VALUES (%s,%s,1,'reused',%s,now(),'SUCCESS',now())
                """, (attempt, keys[key], uuid4()))
                for file in files:
                    db.execute("INSERT INTO artifact VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", (
                        uuid4(), attempt, file["logical_name"], file["relative_path"], file["sha256"],
                        file["media_type"], file["size"], file["validation_status"],
                    ))
        for parent, child in graph.edges:
            db.execute("INSERT INTO task_dependency VALUES (%s,%s)", (keys[child], keys[parent]))
        db.execute("UPDATE workflow SET revision=%s WHERE id=%s", (next_revision, workflow_id))
        event(db, workflow_id, "REPLANNED", payload={
            "revision": next_revision, "from": from_key, "invalidated": sorted(invalidated), "reason": reason,
        })
        return next_revision


def claim(worker, workflow_id=None):
    with connect() as db:
        # Serialize dependency/lease maintenance. Claims still skip locked task rows.
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        for row in db.execute("""
            UPDATE task_attempt SET status='UNKNOWN', finished_at=now(),
                error_code=CASE WHEN status='CANCEL_REQUESTED' THEN 'DATUS_STOP_UNCONFIRMED' ELSE 'LEASE_EXPIRED' END
            WHERE status IN ('RUNNING','CANCEL_REQUESTED') AND lease_until <= now() RETURNING id, task_id,error_code
        """).fetchall():
            task = db.execute("UPDATE task SET status='UNKNOWN' WHERE id=%s AND status IN ('RUNNING','CANCEL_REQUESTED') RETURNING workflow_id",
                              (row["task_id"],)).fetchone()
            if task:
                event(db, task["workflow_id"], row["error_code"], row["task_id"], row["id"])
        while True:
            blocked = db.execute("""
                UPDATE task t SET status='BLOCKED'
                WHERE t.status IN ('PENDING','READY') AND EXISTS (
                    SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_id
                    WHERE d.task_id=t.id AND p.status IN ('FAILED','BLOCKED','UNKNOWN','CANCELLED')
                ) RETURNING id, workflow_id
            """).fetchall()
            if not blocked:
                break
            for row in blocked:
                event(db, row["workflow_id"], "BLOCKED", row["id"])
        db.execute("""
            UPDATE task t SET status='READY'
            WHERE t.status IN ('PENDING','RETRY_WAIT') AND t.available_at <= now() AND NOT EXISTS (
                SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_id
                WHERE d.task_id=t.id AND p.status <> 'SUCCESS'
            )
        """)
        row = db.execute("""
            SELECT t.*, w.project_id, w.mode, w.owner
            FROM task t JOIN workflow w ON w.id=t.workflow_id AND w.revision=t.revision
            WHERE t.status='READY' AND (%s::uuid IS NULL OR t.workflow_id=%s)
            ORDER BY t.priority DESC,t.created_at,t.id
            FOR UPDATE OF t SKIP LOCKED LIMIT 1
        """, (workflow_id, workflow_id)).fetchone()
        if row is None:
            return None
        attempt, token = uuid4(), uuid4()
        number = db.execute("SELECT count(*) + 1 AS n FROM task_attempt WHERE task_id=%s", (row["id"],)).fetchone()["n"]
        db.execute("""
            INSERT INTO task_attempt (id,task_id,attempt_no,worker_id,lease_token,lease_until,status)
            VALUES (%s,%s,%s,%s,%s,now() + interval '60 seconds','RUNNING')
        """, (attempt, row["id"], number, worker, token))
        continuation = db.execute("""
            SELECT i.*, a.session_id, a.cursor
            FROM task_interaction i JOIN task_attempt a ON a.id=i.waiting_attempt_id
            WHERE a.task_id=%s AND i.answers IS NOT NULL AND i.resumed_attempt_id IS NULL
            ORDER BY a.attempt_no DESC LIMIT 1
        """, (row["id"],)).fetchone()
        if continuation is not None:
            db.execute("UPDATE task_interaction SET resumed_attempt_id=%s WHERE waiting_attempt_id=%s",
                       (attempt, continuation["waiting_attempt_id"]))
        db.execute("UPDATE task SET status='RUNNING' WHERE id=%s", (row["id"],))
        event(db, row["workflow_id"], "RUNNING", row["id"], attempt)
        return row | {"attempt": attempt, "token": token, "attempt_no": number, "continuation": continuation}


def retry_task(task_id, owner, reason):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        task = db.execute("""
            SELECT t.id,t.status,t.workflow_id,t.revision FROM task t
            JOIN workflow w ON w.id=t.workflow_id AND w.revision=t.revision
            WHERE t.id=%s AND w.owner=%s FOR UPDATE OF t
        """, (task_id, owner)).fetchone()
        if task is None:
            raise LookupError("当前版本的任务不存在")
        if task["status"] != "FAILED":
            raise ValueError("只有已确认失败的任务可以重试")
        reopened = db.execute("""
            WITH RECURSIVE affected(id) AS (
                SELECT %s::uuid
                UNION
                SELECT d.task_id FROM task_dependency d JOIN affected a ON a.id=d.depends_on_id
            )
            UPDATE task SET status='PENDING',available_at=now()
            WHERE workflow_id=%s AND revision=%s AND id IN (SELECT id FROM affected)
              AND (id=%s OR status='BLOCKED')
            RETURNING id
        """, (task_id, task["workflow_id"], task["revision"], task_id)).fetchall()
        event(db, task["workflow_id"], "RETRY_REQUESTED", task_id,
              payload={"reason": reason, "reopened": len(reopened)})
        return {"task_id": task_id, "workflow_id": task["workflow_id"], "reopened": len(reopened)}


def heartbeat(row):
    with connect() as db:
        return db.execute("""
            UPDATE task_attempt SET lease_until=now() + interval '60 seconds'
            WHERE id=%s AND lease_token=%s AND status='RUNNING' AND lease_until > now()
        """, (row["attempt"], row["token"])).rowcount == 1


def checkpoint_session(row, session_id):
    with connect() as db:
        return db.execute("""
            UPDATE task_attempt SET session_id=%s
            WHERE id=%s AND lease_token=%s AND status='RUNNING' AND lease_until > now()
        """, (session_id,row["attempt"],row["token"])).rowcount == 1


def complete(row, status, files, *, error=None, session=None, cursor=None, retryable=False, artifact_ids=None,
             interaction=None, quality=None, model_execution=None):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        updated = db.execute("""
            UPDATE task_attempt SET status=%s, finished_at=now(), error_code=%s,
                session_id=COALESCE(%s, session_id), cursor=%s
            WHERE id=%s AND lease_token=%s AND status='RUNNING' AND lease_until > now()
        """, (status, error, session, cursor, row["attempt"], row["token"])).rowcount
        if updated != 1:
            return False
        if status == "WAITING_USER" and interaction is not None:
            db.execute("""
                INSERT INTO task_interaction (waiting_attempt_id,interaction_key,questions)
                VALUES (%s,%s,%s)
            """, (row["attempt"], interaction["interactionKey"], Jsonb(interaction["requests"])))
        for file in files:
            artifact_id = artifact_ids[file[0]] if artifact_ids is not None else uuid4()
            db.execute("INSERT INTO artifact VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                       (artifact_id, row["attempt"], *file, "PASSED" if status == "SUCCESS" else "DIAGNOSTIC"))
            if status == "SUCCESS" and file[0] in asset_catalog.REPORTS:
                report = json.loads(artifact_path(file[1]).read_text(encoding="utf-8"))
                asset_catalog.register(db, row["owner"], row["project_id"], row["mode"], artifact_id,
                                       file[2], file[0], report)
        if quality is not None:
            register(db, row, quality, artifact_ids[quality[0]], status, error)
        retry = status == "FAILED" and retryable and row["attempt_no"] <= row["contract"]["max_retries"]
        task_status = "RETRY_WAIT" if retry else status
        db.execute("UPDATE task SET status=%s, available_at=now()+make_interval(secs => %s) WHERE id=%s",
                   (task_status, 2 ** row["attempt_no"] if retry else 0, row["id"]))
        payload = {"error": error}
        if status == "SUCCESS" and model_execution is not None:
            payload["model_execution"] = model_execution
        event(db, row["workflow_id"], task_status, row["id"], row["attempt"], payload)
        return True


def begin_cancel(workflow_id, owner, reason):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        workflow = db.execute("SELECT * FROM workflow WHERE id=%s AND owner=%s FOR UPDATE",
                              (workflow_id, owner)).fetchone()
        if workflow is None:
            raise LookupError("工作流不存在")
        selector = (workflow_id, workflow["revision"])
        cancelled = db.execute("""
            UPDATE task SET status='CANCELLED'
            WHERE workflow_id=%s AND revision=%s AND status IN ('READY','PENDING','RETRY_WAIT')
              AND NOT EXISTS (
                  SELECT 1 FROM task_attempt a JOIN task_interaction i ON i.waiting_attempt_id=a.id
                  WHERE a.task_id=task.id AND a.status='WAITING_USER' AND i.answers IS NOT NULL
                    AND i.resumed_attempt_id IS NULL
              )
            RETURNING id
        """, selector).fetchall()
        for task in cancelled:
            event(db, workflow_id, "CANCELLED", task["id"], payload={"reason": reason})
        sessions = db.execute("""
            SELECT t.id AS task_id,a.id AS attempt_id,a.session_id
            FROM task t JOIN task_attempt a ON a.task_id=t.id
            WHERE t.workflow_id=%s AND t.revision=%s
              AND a.session_id IS NOT NULL
              AND ((t.status IN ('RUNNING','WAITING_USER') AND a.status=t.status)
                   OR (t.status='READY' AND a.status='WAITING_USER' AND EXISTS (
                       SELECT 1 FROM task_interaction i WHERE i.waiting_attempt_id=a.id
                         AND i.answers IS NOT NULL AND i.resumed_attempt_id IS NULL
                   )))
            ORDER BY t.id,a.attempt_no DESC
            FOR UPDATE OF t,a
        """, selector).fetchall()
        unique = {}
        for session in sessions:
            unique.setdefault(session["task_id"], session)
        for session in unique.values():
            db.execute("""
                UPDATE task_attempt SET status='CANCEL_REQUESTED',lease_until=now()+interval '60 seconds'
                WHERE id=%s
            """, (session["attempt_id"],))
            db.execute("UPDATE task SET status='CANCEL_REQUESTED' WHERE id=%s", (session["task_id"],))
            event(db, workflow_id, "CANCEL_REQUESTED", session["task_id"], session["attempt_id"], {"reason": reason})
        running = db.execute("""
            SELECT count(*) AS n FROM task WHERE workflow_id=%s AND revision=%s
              AND status IN ('RUNNING','WAITING_USER')
        """, selector).fetchone()["n"]
        return workflow["project_id"], len(cancelled), running, list(unique.values())


def finish_cancel(workflow_id, session, confirmed):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        status, error = ("CANCELLED", None) if confirmed else ("UNKNOWN", "DATUS_STOP_UNCONFIRMED")
        updated = db.execute("""
            UPDATE task_attempt SET status=%s,error_code=%s,finished_at=now()
            WHERE id=%s AND status='CANCEL_REQUESTED'
        """, (status, error, session["attempt_id"])).rowcount
        if updated:
            db.execute("UPDATE task SET status=%s WHERE id=%s AND status='CANCEL_REQUESTED'",
                       (status, session["task_id"]))
            event(db, workflow_id, status, session["task_id"], session["attempt_id"], {"error": error})


def answer_interaction(workflow_id, owner, attempt_id, answers):
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULER_LOCK,))
        waiting = db.execute("""
            SELECT t.id, t.status, i.questions, i.answers FROM task_interaction i
            JOIN task_attempt a ON a.id=i.waiting_attempt_id
            JOIN task t ON t.id=a.task_id
            JOIN workflow w ON w.id=t.workflow_id AND w.revision=t.revision
            WHERE w.id=%s AND w.owner=%s AND i.waiting_attempt_id=%s
            FOR UPDATE OF t, i
        """, (workflow_id, owner, attempt_id)).fetchone()
        if waiting is None:
            raise LookupError("交互请求不存在")
        if waiting["answers"] is not None:
            if waiting["answers"] == answers:
                return
            raise ValueError("该交互已经收到答复")
        if waiting["status"] != "WAITING_USER":
            raise ValueError("任务当前无法接收答复")
        validate_answers(waiting["questions"], answers)
        db.execute("UPDATE task_interaction SET answers=%s, answered_at=now() WHERE waiting_attempt_id=%s",
                   (Jsonb(answers), attempt_id))
        db.execute("UPDATE task SET status='READY', available_at=now() WHERE id=%s", (waiting["id"],))
        event(db, workflow_id, "INTERACTION_ANSWERED", waiting["id"], attempt_id)


def validate_answers(questions, answers):
    if len(questions) != len(answers):
        raise ValueError("请逐项回答")
    for question, answer in zip(questions, answers, strict=True):
        options = {option["key"] for option in question.get("options") or []}
        if (not answer or any(not value.strip() or len(value) > 4000 for value in answer)
                or len(set(answer)) != len(answer) or (len(answer) > 1 and not question.get("multiSelect"))
                or (options and not question.get("allowFreeText") and not set(answer).issubset(options))):
            raise ValueError("答复不符合该问题的选项或文本要求")
