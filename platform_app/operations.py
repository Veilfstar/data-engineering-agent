"""Submit and observe data jobs through the official Datus Airflow plugin."""

import argparse
from ast import literal_eval
import json
import time
from urllib.parse import quote
from uuid import uuid4, uuid5

from psycopg.types.json import Jsonb

from platform_app import store
from platform_app.lever_release import DAILY_DAG_ID

VALIDATION_DAGS = {"lever": "lever_candidate_validation", "retail": "retail_candidate_validation",
                   "retail_integrated": "retail_integrated_candidate_validation"}
RELEASE_DAG = DAILY_DAG_ID
FAILURE_CLASSES = (
    ("RELEASE_INTEGRITY", ("release asset failed integrity", "requires the exact approved runner"),
     "核对部署清单、已审批 SQL 哈希及 Runner 版本。"),
    ("PROJECTION_INTEGRITY", ("projection dbt artifact hash mismatch", "projection input hash mismatch",
                              "projection cannot reproduce the verified dbt artifact"),
     "核对工作流源 SQL、生成模型的字节哈希及运行环境。"),
    ("SQL_BINDING", ("binder error", "referenced column", "catalog error"),
     "用本次构建的源 Schema 核对缺失的列或表，在隔离副本修订 SQL 并重跑质量规则。"),
    ("SQL_SYNTAX", ("parser error", "syntax error"),
     "定位日志中的 SQL 语句，在候选环境修正语法并复跑。"),
    ("DATA_QUALITY", ("failed the release quality gate", "quality gate", "constraint error"),
     "核对质量报告及发生失败的业务粒度，修订需重新经过发布审批。"),
    ("WORKSPACE_PERMISSION", ("permission denied: '/opt/airflow/data",),
     "检查 Airflow 工作卷的目录所有者，运行本项目的工作卷初始化后重新提交候选作业。"),
    ("DEPENDENCY_CONNECTION", ("failed to resolve", "connection refused", "connection timeout", "connecttimeouterror"),
     "核对作业容器中的依赖缓存、DNS 和目标服务连通性。"),
)


def airflow_client():
    from datus_airflow_plugin.client import AirflowClient
    from datus_airflow_plugin.config import Settings

    return AirflowClient(Settings(
        base_url=store.setting("AIRFLOW_URL", f"http://127.0.0.1:{store.setting('AIRFLOW_PORT', '28080')}"),
        api_version="v1", username="dataagent", password=store.setting("AIRFLOW_PASSWORD"), timeout=20,
    ))


def save_run(job, run_id, state, detail, *, mode="candidate"):
    with store.connect() as db:
        updated = db.execute("""
            INSERT INTO external_job (id,engine,job_id,run_id,mode,lifecycle_state,detail)
            VALUES (%s,'airflow',%s,%s,%s,%s,%s)
            ON CONFLICT (engine,job_id,run_id) DO UPDATE SET
                lifecycle_state=EXCLUDED.lifecycle_state,
                detail=CASE WHEN external_job.detail ? 'submitted_projection'
                    THEN jsonb_build_object('submitted_projection', external_job.detail->'submitted_projection')
                         || EXCLUDED.detail ELSE EXCLUDED.detail END,
                updated_at=now()
            WHERE external_job.mode <> 'candidate' OR external_job.lifecycle_state NOT IN ('SUCCESS','FAILED')
               OR EXCLUDED.lifecycle_state IN ('SUCCESS','FAILED')
            RETURNING *
        """, (uuid4(), job, run_id, mode, state, Jsonb(detail))).fetchone()
        return updated or db.execute("""
            SELECT * FROM external_job WHERE engine='airflow' AND job_id=%s AND run_id=%s
        """, (job, run_id)).fetchone()


def sync_release_runs():
    client = airflow_client()
    result = client.request(
        "GET", f"/dags/{RELEASE_DAG}/dagRuns", params={"limit": 25, "order_by": "-execution_date"},
    )
    records = result.get("dag_runs", [])
    for run in records:
        save_run(RELEASE_DAG, run["dag_run_id"], run["state"].upper(), {"run": run}, mode="published")
    return len(records)


def reserve_run(job, run_id, *, mode="candidate", retry_of=None, retry_reason=None, projection=None):
    detail = {"submitted_projection": projection} if projection is not None else {}
    with store.connect() as db:
        row = db.execute("""
            INSERT INTO external_job (id,engine,job_id,run_id,mode,lifecycle_state,retry_of,retry_reason,detail)
            VALUES (%s,'airflow',%s,%s,%s,'SUBMITTING',%s,%s,%s)
            ON CONFLICT (engine,job_id,run_id) DO NOTHING
            RETURNING *
        """, (uuid4(), job, run_id, mode, retry_of, retry_reason, Jsonb(detail))).fetchone()
        if row is not None:
            return row, True
        existing = db.execute("""
            SELECT * FROM external_job WHERE engine='airflow' AND job_id=%s AND run_id=%s
        """, (job, run_id)).fetchone()
        if existing["mode"] != mode or existing["retry_of"] != retry_of or existing["retry_reason"] != retry_reason:
            raise ValueError("该重试编号已用于其他重试原因")
        if projection is not None and (existing["detail"] or {}).get("submitted_projection") != projection:
            raise ValueError("该请求编号已绑定到其他模型产物")
        return existing, False


def submit_preview(project_id, client=None, *, request_id=None, retry_of=None, retry_reason=None, projection=None):
    client = client or airflow_client()
    job = VALIDATION_DAGS[project_id]
    identifier = request_id or uuid4()
    if projection is not None:
        if project_id != "retail":
            raise ValueError("只有 Retail 开发作业支持重放投影产物")
        identifier = uuid5(identifier, projection["artifact_id"])
    run_id = f"platform_validation_{uuid5(retry_of, identifier.hex).hex if retry_of else identifier.hex}"
    conf = {"mode": "candidate"}
    if projection is not None:
        conf["projection"] = projection
    return submit_run(client, job, run_id, conf, retry_of=retry_of, retry_reason=retry_reason)


def submit_run(client, job, run_id, configuration, *, mode="candidate", retry_of=None, retry_reason=None):
    from datus_airflow_plugin.errors import ApiError
    from requests import RequestException

    path = f"/dags/{job}/dagRuns"
    client.request("GET", f"/dags/{job}")
    options = {"projection": configuration["projection"]} if "projection" in configuration else {}
    reservation, submit = reserve_run(job, run_id, mode=mode, retry_of=retry_of, retry_reason=retry_reason, **options)
    if not submit:
        return reservation
    try:
        actual = client.request("POST", path, json_body={"dag_run_id": run_id, "conf": configuration})
    except (ApiError, RequestException):
        try:
            actual = client.request("GET", f"{path}/{run_id}")
        except (ApiError, RequestException):
            return save_run(job, run_id, "UNKNOWN", {"reason": "Unable to reconcile the submitted run ID"}, mode=mode)
    return save_run(job, run_id, str(actual.get("state", "unknown")).upper(), {"run": actual}, mode=mode)


def submit_release(release_id, request_id, client=None):
    run_id = f"platform_release_{uuid5(release_id, request_id.hex).hex}"
    return submit_run(client or airflow_client(), RELEASE_DAG, run_id, {"release_id": release_id.hex}, mode="published")


def retry_preview(identifier, request_id, reason, client=None):
    with store.connect() as db:
        parent = db.execute("""
            SELECT id,job_id,lifecycle_state,detail FROM external_job
            WHERE id=%s AND engine='airflow' AND mode='candidate'
        """, (identifier,)).fetchone()
    project = next((project for project, dag in VALIDATION_DAGS.items() if parent and parent["job_id"] == dag), None)
    if project is None:
        raise LookupError("候选作业不存在")
    if parent["lifecycle_state"] != "FAILED":
        raise ValueError("只有已确认失败的候选作业可以重试")
    detail = parent["detail"] or {}
    projection = detail.get("submitted_projection") or (detail.get("run", {}).get("conf") or {}).get("projection")
    options = {"projection": projection} if projection is not None else {}
    return submit_preview(project, client, request_id=request_id, retry_of=identifier, retry_reason=reason, **options)


def refresh_preview(job, run_id, client=None):
    if job not in VALIDATION_DAGS.values():
        raise ValueError("Unsupported Airflow candidate DAG")
    return refresh_run(job, run_id, client=client, mode="candidate")


def refresh_run(job, run_id, *, client=None, mode):
    from datus_airflow_plugin.errors import ApiError
    from requests import RequestException

    allowed = {"candidate": VALIDATION_DAGS.values(), "published": (RELEASE_DAG,)}
    if job not in allowed.get(mode, ()):
        raise ValueError("Unsupported Airflow job")
    client = client or airflow_client()
    path = f"/dags/{job}/dagRuns/{run_id}"
    try:
        actual = client.request("GET", path)
        state = str(actual.get("state", "unknown")).upper()
    except (ApiError, RequestException):
        if mode == "published":
            raise
        return save_run(job, run_id, "UNKNOWN", {"reason": "Airflow status unavailable"}, mode=mode)
    detail = {"run": actual}
    if state in {"SUCCESS", "FAILED"}:
        try:
            tasks = client.request("GET", f"{path}/taskInstances")
            detail["tasks"] = tasks.get("task_instances", [])
        except (ApiError, RequestException):
            detail["reason"] = "Airflow task details unavailable"
    return save_run(job, run_id, state, detail, mode=mode)


def recovered_job(identifier):
    with store.connect() as db:
        row = db.execute("""
            SELECT retry.job_id,retry.run_id,retry.retry_reason,retry.detail,
                   failed.run_id AS failed_run_id,failed.detail AS failed_detail
            FROM external_job retry JOIN external_job failed ON failed.id=retry.retry_of
            WHERE retry.id=%s AND retry.engine='airflow' AND failed.engine='airflow'
              AND retry.job_id=failed.job_id AND retry.lifecycle_state='SUCCESS'
              AND failed.lifecycle_state='FAILED' AND retry.mode='candidate'
        """, (identifier,)).fetchone()
    if row is None or row["job_id"] not in VALIDATION_DAGS.values():
        raise LookupError("未找到已成功结束并关联原失败的候选重试")
    original = diagnose_run(row["job_id"], row["failed_run_id"])
    succeeded = (row["detail"] or {}).get("tasks", [])
    return {
        "job_id": row["job_id"], "failed_run_id": row["failed_run_id"], "successful_run_id": row["run_id"],
        "retry_reason": row["retry_reason"], "diagnoses": original["failures"],
        "successful_tasks": [task["task_id"] for task in succeeded if task.get("state") == "success"],
        "original_projection": (row["failed_detail"] or {}).get("submitted_projection", {}).get("artifact_id"),
    }


def diagnose_run(job, run_id):
    from datus_airflow_plugin.errors import ApiError
    from requests import RequestException

    client = airflow_client()
    path = f"/dags/{quote(job, safe='')}/dagRuns/{quote(run_id, safe='')}"
    run = client.request("GET", path)
    tasks = client.request("GET", f"{path}/taskInstances").get("task_instances", [])
    failures = []
    for task in tasks:
        if task.get("state") != "failed":
            continue
        task_path = f"{path}/taskInstances/{quote(task['task_id'], safe='')}"
        index = task.get("map_index", -1)
        try:
            data = client.request(
                "GET", f"{task_path}/logs/{task.get('try_number') or 1}",
                params={"map_index": index if index >= 0 else None, "full_content": "true"},
            )
            content = data if isinstance(data, str) else (data or {}).get("content", "")
            if isinstance(content, list):
                content = "\n".join(str(line.get("event", "")) for line in content if isinstance(line, dict))
        except (ApiError, RequestException):
            failures.append({"task_id": task["task_id"], "category": "LOG_UNAVAILABLE", "evidence": []})
            continue
        failures.append({"task_id": task["task_id"], **diagnose_log(content)})
    return {"job_id": job, "run_id": run_id, "state": run.get("state"), "failures": failures}


def diagnose_log(content):
    text = str(content)
    # Airflow 2.x can serialize its (log source, text) tuples as a string.
    if text.startswith("[(") and len(text) <= 1_000_000:
        try:
            chunks = literal_eval(text)
            if isinstance(chunks, list) and all(isinstance(chunk, tuple) and len(chunk) == 2 for chunk in chunks):
                text = "\n".join(str(chunk[1]) for chunk in chunks)
        except (ValueError, SyntaxError, RecursionError):
            text = text.replace("\\n", "\n")
    lines = text.splitlines()
    for category, markers, suggestion in FAILURE_CLASSES:
        evidence = [line.strip() for line in lines if any(marker in line.casefold() for marker in markers)]
        if evidence:
            for name in ("DASHSCOPE_API_KEY", "AIRFLOW_PASSWORD", "PLATFORM_DB_PASSWORD", "SERVING_DB_PASSWORD",
                         "SUPERSET_ADMIN_PASSWORD", "SUPERSET_SECRET_KEY", "PLATFORM_API_TOKEN"):
                value = store.setting(name)
                if value:
                    encoded = quote(value, safe="")
                    evidence = [line.replace(value, "[redacted]").replace(encoded, "[redacted]") for line in evidence]
            return {"category": category, "evidence": [line[:500] for line in dict.fromkeys(evidence)][:5],
                    "repair_draft": suggestion}
    return {"category": "UNCLASSIFIED", "evidence": [], "repair_draft": "核对失败任务的原始 Airflow 日志。"}


def run_preview(timeout=180, *, project_id="lever"):
    client = airflow_client()
    record = submit_preview(project_id, client)
    job, run_id = record["job_id"], record["run_id"]
    deadline = time.monotonic() + timeout
    while True:
        if record["lifecycle_state"] == "UNKNOWN":
            return record
        if record["lifecycle_state"] in {"SUCCESS", "FAILED"}:
            return record if "tasks" in record["detail"] else refresh_preview(job, run_id, client)
        if time.monotonic() >= deadline:
            return save_run(job, run_id, "UNKNOWN", {**record["detail"], "reason": "Monitoring deadline expired"})
        time.sleep(max(0, min(3, deadline - time.monotonic())))
        record = refresh_preview(job, run_id, client)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--project", choices=VALIDATION_DAGS, default="lever")
    args = parser.parse_args()
    store.migrate()
    result = run_preview(args.timeout, project_id=args.project)
    print(json.dumps(result, default=str))
    raise SystemExit(result["lifecycle_state"] != "SUCCESS")
