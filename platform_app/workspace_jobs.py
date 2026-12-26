"""Workspace-local project queue and versioned SQL releases."""
import asyncio
import json
import logging
import sqlite3
from contextlib import contextmanager
from hashlib import sha256
from time import time
from uuid import uuid4

from platform_app import contract_runner as runner


@contextmanager
def connection():
    path = runner.DEFAULT_KNOWLEDGE.with_name("workspace-projects.sqlite3")
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, owner TEXT NOT NULL, project TEXT NOT NULL, kind TEXT NOT NULL,
                spec TEXT NOT NULL, state TEXT NOT NULL, created INTEGER NOT NULL, due INTEGER NOT NULL,
                lease TEXT, result TEXT, decision TEXT, decided INTEGER, fingerprint TEXT NOT NULL
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS queue_due ON jobs(state,due)")
            db.execute("CREATE INDEX IF NOT EXISTS workspace_jobs ON jobs(owner,project)")
            db.execute("""CREATE INDEX IF NOT EXISTS workspace_publications
                ON jobs(owner,json_extract(result,'$.publication.dataset')) WHERE state='published'""")
            db.execute("""CREATE TABLE IF NOT EXISTS monitor_incidents(
                id TEXT PRIMARY KEY, job_id TEXT NOT NULL, kind TEXT NOT NULL, period TEXT,
                opened INTEGER NOT NULL, observed INTEGER NOT NULL, resolved INTEGER,
                acknowledged INTEGER, note TEXT, evidence TEXT NOT NULL
            )""")
            db.execute("""CREATE INDEX IF NOT EXISTS monitor_incidents_job
                          ON monitor_incidents(job_id,resolved,opened)""")
            yield db
    finally:
        db.close()


def enqueue(owner, project, kind, payload):
    spec = payload.model_dump_json()
    fingerprint = sha256(spec.encode()).hexdigest()
    now = int(time())
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("""SELECT id FROM jobs WHERE owner=? AND project=? AND kind=? AND fingerprint=?
            AND state IN ('queued','running','watching','review')""",
                              (owner, project, kind, fingerprint)).fetchone()
        if existing:
            return existing["id"]
        identifier = str(uuid4())
        db.execute("""INSERT INTO jobs(id,owner,project,kind,spec,state,created,due,fingerprint)
                      VALUES(?,?,?,?,?,'queued',?,?,?)""", (identifier, owner, project, kind, spec, now, now, fingerprint))
        return identifier


def listing(owner):
    with connection() as db:
        rows = db.execute("""SELECT id,project,kind,state,created,due,decision,decided,
            json_extract(spec,'$.dataset') AS dataset, json_extract(result,'$.status') AS status,
            json_extract(result,'$.comparison') AS period, json_extract(result,'$.metric') AS metric,
            (SELECT count(*) FROM monitor_incidents
             WHERE job_id=jobs.id AND resolved IS NULL AND acknowledged IS NULL) AS unacknowledged
            FROM jobs WHERE owner=? ORDER BY created DESC,rowid DESC""", (owner,)).fetchall()
    return [dict(row) for row in rows]


def detail(owner, identifier):
    with connection() as db:
        row = db.execute("SELECT * FROM jobs WHERE owner=? AND id=?", (owner, identifier)).fetchone()
        if row is None:
            raise LookupError
        incidents = db.execute("""SELECT id,kind,period,opened,observed,resolved,acknowledged,note,evidence
            FROM monitor_incidents WHERE job_id=? ORDER BY resolved IS NULL DESC, opened DESC, rowid DESC LIMIT 50""",
                               (identifier,)).fetchall()
    return {"id": identifier, "project": row["project"], "state": row["state"],
            "input": json.loads(row["spec"]), "report": json.loads(row["result"] or "null"),
            "decision": row["decision"], "decided": row["decided"],
            "incidents": [dict(item) | {"evidence": json.loads(item["evidence"])} for item in incidents]}


def acknowledge(owner, identifier, incident, reason):
    with connection() as db:
        row = db.execute("""UPDATE monitor_incidents SET acknowledged=?,note=?
            WHERE id=? AND job_id=? AND acknowledged IS NULL
              AND EXISTS(SELECT 1 FROM jobs WHERE jobs.id=monitor_incidents.job_id AND owner=?)
            RETURNING id""", (int(time()), reason, incident, identifier, owner)).fetchone()
        if row is None:
            raise LookupError


def schedule_now(owner, identifier):
    with connection() as db:
        updated = db.execute("""UPDATE jobs SET due=? WHERE owner=? AND id=? AND kind='monitor'
            AND state IN ('queued','watching')""", (int(time()), owner, identifier)).rowcount
        if not updated:
            row = db.execute("SELECT 1 FROM jobs WHERE owner=? AND id=?", (owner, identifier)).fetchone()
            if row is None:
                raise LookupError
            raise ValueError("只有等待执行的监控任务可以立即检查")


def update_incidents(db, job_id, report, now):
    status = report["status"]
    period = report.get("comparison")
    if status in {"execution_error", "timeout"}:
        kind = "monitor_error"
        period = None
    else:
        db.execute("""UPDATE monitor_incidents SET resolved=? WHERE job_id=? AND kind='monitor_error'
                      AND resolved IS NULL""", (now, job_id))
        if status == "within_history":
            db.execute("""UPDATE monitor_incidents SET resolved=? WHERE job_id=? AND kind='metric_anomaly'
                AND resolved IS NULL AND period<=?""", (now, job_id, period))
        if status != "unusual":
            return
        kind = "metric_anomaly"
        db.execute("""UPDATE monitor_incidents SET resolved=? WHERE job_id=? AND kind='metric_anomaly'
            AND resolved IS NULL AND period<?""", (now, job_id, period))
    evidence = json.dumps({key: report[key] for key in ("status", "history", "error", "capture") if key in report},
                          ensure_ascii=False, allow_nan=False)
    updated = db.execute("""UPDATE monitor_incidents SET observed=?,evidence=?
        WHERE job_id=? AND kind=? AND period IS ? AND resolved IS NULL""",
                         (now, evidence, job_id, kind, period)).rowcount
    if not updated:
        db.execute("""INSERT INTO monitor_incidents(id,job_id,kind,period,opened,observed,evidence)
            VALUES(?,?,?,?,?,?,?)""", (str(uuid4()), job_id, kind, period, now, now, evidence))


def decide(owner, identifier, action, reason, verify):
    item = detail(owner, identifier)
    if action == "stop":
        previous, state = ("queued", "running", "watching"), "stopped"
    else:
        previous = ("review",)
        state = "published" if action == "publish" else "rejected"
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT kind,state FROM jobs WHERE owner=? AND id=?", (owner, identifier)).fetchone()
        if row["state"] not in previous or (action == "stop" and row["kind"] != "monitor"):
            raise ValueError("任务状态已更新，请刷新")
        result = verify(item) if action == "publish" else item["report"]
        db.execute("UPDATE jobs SET state=?,decision=?,decided=?,lease=NULL,result=? WHERE id=?",
                   (state, reason, int(time()), json.dumps(result, ensure_ascii=False), identifier))


def published_datasets(owner):
    if not owner or not runner.DEFAULT_KNOWLEDGE.with_name("workspace-projects.sqlite3").is_file():
        return []
    with connection() as db:
        rows = db.execute("""SELECT json_extract(result,'$.publication.dataset') AS dataset
            FROM jobs WHERE owner=? AND state='published' AND dataset IS NOT NULL""", (owner,)).fetchall()
    return [row["dataset"] for row in rows]


def publication_checksum(owner, dataset):
    if not owner or not runner.DEFAULT_KNOWLEDGE.with_name("workspace-projects.sqlite3").is_file():
        return None
    with connection() as db:
        row = db.execute("""SELECT json_extract(result,'$.publication.sha256') AS checksum
            FROM jobs WHERE owner=? AND state='published' AND json_extract(result,'$.publication.dataset')=?
            LIMIT 1""", (owner, dataset)).fetchone()
    return row["checksum"] if row else None


def process_one(execute):
    now = int(time())
    token = str(uuid4())
    with connection() as db:
        job = db.execute("""UPDATE jobs SET state='running',lease=?,due=? WHERE id=(
            SELECT id FROM jobs WHERE state IN ('queued','watching','running') AND due<=?
            ORDER BY due,rowid LIMIT 1) RETURNING *""", (token, now + 1800, now)).fetchone()
    if job is None:
        return False
    monitor = job["kind"] == "monitor"
    previous = None
    try:
        previous = json.loads(job["result"]) if job["result"] else None
        report = execute(job["owner"], job["kind"], json.loads(job["spec"]), previous)
        state = "review" if report["status"] == "PASSED" else "failed"
        encoded = json.dumps(report, ensure_ascii=False, allow_nan=False)
    except Exception as exc:
        logging.getLogger(__name__).warning("Project job %s failed (%s)", job["id"], type(exc).__name__)
        state = "failed"
        report = {"status": "execution_error", "error": type(exc).__name__}
        encoded = json.dumps(report)
    delay = 3600
    if monitor:
        state = "watching"
        if report["status"] in {"execution_error", "timeout"}:
            failures = (previous or {}).get("consecutive_failures", 0) + 1
            delay = 60 * 2 ** min(failures - 1, 5)
            report["consecutive_failures"] = failures
            encoded = json.dumps(report, ensure_ascii=False, allow_nan=False)
    finished = int(time())
    with connection() as db:
        updated = db.execute("""UPDATE jobs SET state=?,result=?,due=?,lease=NULL WHERE id=? AND lease=?""",
                             (state, encoded, finished + delay, job["id"], token)).rowcount
        if monitor and updated:
            update_incidents(db, job["id"], report, finished)
    return True


async def schedule(execute):
    while True:
        try:
            if await asyncio.to_thread(process_one, execute):
                continue
        except (OSError, sqlite3.Error):
            logging.getLogger(__name__).exception("Project queue unavailable")
        await asyncio.sleep(4)
