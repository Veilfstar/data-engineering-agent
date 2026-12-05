"""Dispatch authorized evaluation requests to the existing isolated runners."""

import asyncio
import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4, uuid5

from psycopg import OperationalError
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field
import yaml
from platform_app.harbor_contract import harness_sha256

from platform_app import store
from platform_app.experiments import GROUPS
from platform_app.free_models import EXHAUSTED_SETTING, earliest_free_chat, require_free_model
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.import_dacomp_tasks import formal_source

DACOMP = {"dacomp-de-impl", "dacomp-de-evol", "dacomp-de-arch", "dacomp-da"}
SPECIALIST = {"ontology", "scheduler", "governance", "quality", "dataops"}
REQUEST_LOCK = 638403696


def primary_suite():
    plan = yaml.safe_load((ROOT / "evaluation/plan.yaml").read_text(encoding="utf-8"))
    return plan["primary_suite"]


class EvaluationRequest(BaseModel):
    suite: Literal["bird", "harbor", "dacomp-de-impl", "dacomp-de-evol", "dacomp-de-arch", "dacomp-da",
                   "ontology", "scheduler", "governance", "quality", "dataops"]
    task: str = Field(default="", max_length=120)
    group: str = Field(default="full_platform", max_length=48)
    rounds: int = Field(default=3, ge=1, le=5)
    model: str | None = Field(default=None, max_length=80)
    resume_from: UUID | None = None
    harness_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


def acceptance_snapshot():
    path = acceptance_path()
    checksum = sha256(path)
    require_integration_acceptance(path)
    if sha256(path) != checksum:
        raise ValueError("验收记录正在更新")
    return path, checksum


def acceptance_path():
    return Path(store.setting("PLATFORM_EVALUATION_ACCEPTANCE", ROOT / "evaluation/acceptance.json")).resolve()


def validate_request(item):
    if item.group not in GROUPS:
        raise ValueError("请选择已登记的实验组")
    if item.resume_from and (item.suite != "dacomp-de-impl" or item.rounds != 1 or not item.model):
        raise ValueError("断点续跑需要同一模型和单轮 DAComp 实现任务")
    if item.suite in SPECIALIST:
        if item.task or item.model:
            raise ValueError("专项测评使用服务端预先准备的题集和证据")
        specialist_inputs(item)
        return item
    if item.suite == "bird" and not (item.task.isascii() and item.task.isdecimal() and int(item.task) >= 2):
        raise ValueError("请选择 BIRD 留出题，题号需大于等于 2")
    if item.suite == "harbor" and not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", item.task):
        raise ValueError("请输入官方 Harbor 任务名称")
    if item.harness_sha256 and item.suite != "harbor":
        raise ValueError("Harbor 配置指纹仅适用于 Harbor 测评")
    if item.suite == "harbor":
        current = harness_sha256(ROOT)
        if item.harness_sha256 and item.harness_sha256 != current:
            raise ValueError("Harbor 配置已修改，请重新提交测评")
        item = item.model_copy(update={"harness_sha256": current})
    if item.suite in DACOMP:
        prefix = r"dacomp-(?:zh-)?" if item.suite == "dacomp-da" else f"{item.suite}-"
        if not re.fullmatch(prefix + r"\d{3}", item.task):
            raise ValueError("任务编号与 DAComp 测评套件不匹配")
        if item.suite in {"dacomp-de-impl", "dacomp-de-evol"}:
            try:
                formal_source(item.task)
            except (OSError, KeyError) as exc:
                raise ValueError("该项 DAComp 正式源数据尚未登记") from exc
    exhausted = store.setting(EXHAUSTED_SETTING, "")
    if item.model and item.model in {name.strip() for name in exhausted.split(",")}:
        raise ValueError("该模型的免费额度已用尽")
    return item.model_copy(update={"model": require_free_model(
        item.model or earliest_free_chat(exhausted=exhausted), "chat",
    )})


def specialist_inputs(item):
    from platform_app.specialist import load_cases

    evidence = ROOT / "evaluation/specialist"
    labels = evidence / "scoring" / f"{item.suite}.json"
    observed = evidence / "observations" / item.group / f"{item.suite}.json"
    try:
        cases = load_cases(labels)
        observations = load_cases(observed, by_round=True)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("该专项的独立标签或逐轮执行证据尚未登记") from exc
    expected = {(task, attempt) for task in cases for attempt in range(1, item.rounds + 1)}
    if not expected or observations.keys() != expected:
        raise ValueError("专项证据与留出用例或轮次不一致")
    return labels, observed


def submit(owner, key, item, acceptance_sha256):
    with store.connect() as db:
        return submit_one(db, owner, key, item, acceptance_sha256)


def submit_one(db, owner, key, item, acceptance_sha256):
    spec = item.model_dump(mode="json")
    if item.harness_sha256 is None:
        spec.pop("harness_sha256")
    if item.resume_from is None:
        spec.pop("resume_from")
    else:
        match = db.execute("""
            SELECT 1 FROM evaluation_request q
            JOIN evaluation_case_result c ON c.run_id=ANY(q.result_ids)
            WHERE q.owner=%s AND q.status='FAILED' AND c.run_id=%s AND c.status='FAILED'
              AND q.spec->>'suite'=%s AND q.spec->>'task'=%s
              AND q.spec->>'group'=%s AND q.spec->>'model'=%s
        """, (owner, item.resume_from, item.suite, item.task, item.group, item.model)).fetchone()
        checkpoint = ROOT / "workspaces/evaluation-predictions" / item.resume_from.hex / "checkpoint.json"
        if match is None or not checkpoint.is_file():
            raise ValueError("找不到与同一测评配置匹配的续跑点")
    row = db.execute("""
        INSERT INTO evaluation_request (id,owner,request_key,spec,acceptance_sha256,status)
        VALUES (%s,%s,%s,%s,%s,'QUEUED')
        ON CONFLICT (owner,request_key) DO NOTHING
        RETURNING *
    """, (uuid4(), owner, key, Jsonb(spec), acceptance_sha256)).fetchone()
    if row is None:
        row = db.execute("SELECT * FROM evaluation_request WHERE owner=%s AND request_key=%s",
                         (owner, key)).fetchone()
        if row["spec"] != spec or (item.harness_sha256 and row["acceptance_sha256"] != acceptance_sha256):
            raise FileExistsError("相同请求编号已用于其他测评参数")
    return row


def submit_matrix(owner, key, item, acceptance_sha256):
    if item.resume_from:
        raise ValueError("断点续跑仅适用于单项测评")
    frozen = validate_request(item.model_copy(update={"group": "full_platform"}))
    items = [frozen.model_copy(update={"group": group}) for group in GROUPS]
    if item.suite in SPECIALIST:
        for variant in items:
            specialist_inputs(variant)
    with store.connect() as db:
        return [submit_one(db, owner, uuid5(key, variant.group), variant, acceptance_sha256)
                for variant in items]


def runner(label, arguments, root, log, *, predictions=False):
    env = {key: value for key, value in os.environ.items() if not key.endswith(("_API_KEY", "_AUTH_TOKEN"))}
    if model_secret := store.setting("DASHSCOPE_API_KEY"):
        env["DASHSCOPE_API_KEY"] = model_secret
    env["PYTHONUTF8"] = "1"
    with log.open("ab") as stream:
        stream.write(f"\n[{label}]\n".encode())
        stream.flush()
        process = subprocess.run(arguments, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                 stderr=stream, timeout=15000, check=False)
        stream.write(process.stdout)
    for line in reversed(process.stdout.decode("utf-8", errors="replace").splitlines()):
        path = Path(line.strip())
        if not path.is_absolute():
            continue
        resolved = path.resolve()
        if resolved.is_relative_to(root.resolve()) and resolved.exists() and (
            predictions or (resolved / "run.json").is_file()
        ):
            return process.returncode, resolved
    return process.returncode or 1, None


def execute(row, acceptance, log, record_result):
    item = EvaluationRequest.model_validate(row["spec"])
    common = ["--acceptance", str(acceptance)]
    target = ["--task", item.task, "--group", item.group, "--model", item.model] if item.suite not in SPECIALIST else []
    rounds = ["--rounds", str(item.rounds)]
    outcomes = ROOT / "workspaces/evaluations"
    evaluator = ROOT / ".venv-eval/Scripts/python.exe"
    harbor = evaluator.with_name("harbor.exe")

    def invoke(module, arguments, output=outcomes, *, prediction=False, interpreter=sys.executable):
        code, resource = runner(module, [str(interpreter), "-m", f"platform_app.{module}", *arguments],
                                output, log, predictions=prediction)
        if resource and not prediction:
            record_result(UUID(resource.name))
        return code, resource

    if item.suite == "bird":
        _, prediction = invoke("bird_prediction", [*common, *target, *rounds],
                               ROOT / "workspaces/bird-predictions", prediction=True)
        if prediction is None:
            return False
        code, _ = invoke("bird_score", [*common, "--predictions", str(prediction)])
        return code == 0
    if item.suite == "harbor":
        runtime = ["--harness-sha256", item.harness_sha256] if item.harness_sha256 else []
        code, _ = invoke("measure", ["harbor", *common, *target, *rounds, *runtime, "--executable", str(harbor)],
                         interpreter=evaluator)
        return code == 0
    if item.suite in SPECIALIST:
        labels, observations = specialist_inputs(item)
        arguments = [item.suite, *common, *rounds, "--group", item.group, "--revision", sha256(labels),
                     "--gold", str(labels), "--predictions", str(observations)]
        code, _ = invoke("specialist", arguments)
        return code == 0
    passed = True
    resume = []
    predictions_root = ROOT / "workspaces/evaluation-predictions"
    if item.resume_from:
        resume = ["--resume-from", str(predictions_root / item.resume_from.hex)]
    for number in range(1, item.rounds + 1):
        code, prediction = invoke("dacomp_prediction", [*common, *target, *resume], predictions_root,
                                  prediction=True, interpreter=evaluator)
        if code and prediction and (prediction / "failure.json").is_file():
            from platform_app.evaluation_records import record_prediction_failure

            record_result(record_prediction_failure(prediction, item.suite, item.task, item.group, item.model, number))
            passed = False
            continue
        if code or prediction is None:
            return False
        if item.suite != "dacomp-da":
            prediction = prediction.parent
        arguments = [item.suite, *common, "--predictions", str(prediction), "--task", item.task,
                     "--evaluator-python", str(evaluator), "--judge-model", item.model, "--round", str(number)]
        if item.task.startswith("dacomp-zh-"):
            arguments.extend(["--language", "zh"])
        code, _ = invoke("evaluation", arguments)
        passed = passed and code == 0
    return passed


def dispatch_once():
    with store.connect() as db:
        if not db.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (REQUEST_LOCK,)).fetchone()["acquired"]:
            return False
        # The session lock prevents other workers from touching a running request. A lost
        # worker leaves UNKNOWN; automatic retries could repeat billable calls.
        db.execute("""
            UPDATE evaluation_request SET status='UNKNOWN',error_category='DISPATCH_INTERRUPTED',finished_at=now()
            WHERE status='RUNNING'
        """)
        row = db.execute("""
            UPDATE evaluation_request SET status='RUNNING',started_at=now()
            WHERE id=(SELECT id FROM evaluation_request WHERE status='QUEUED' ORDER BY created_at,id LIMIT 1)
            RETURNING *
        """).fetchone()
        db.commit()
        if row is None:
            return False

        def record_result(run):
            db.execute("UPDATE evaluation_request SET result_ids=array_append(result_ids,%s) WHERE id=%s",
                       (run, row["id"]))
            db.commit()

        try:
            acceptance, checksum = acceptance_snapshot()
            if row["acceptance_sha256"] != checksum:
                raise ValueError("Acceptance changed after submission")
            logs = ROOT / "workspaces/evaluation-dispatch"
            logs.mkdir(parents=True, exist_ok=True)
            successful = execute(row, acceptance, logs / f"{row['id'].hex}.log", record_result)
            status, error = ("COMPLETED", None) if successful else ("FAILED", "EVALUATOR_EXIT")
            if not successful:
                reasons = db.execute("""
                    SELECT DISTINCT c.error_category FROM evaluation_request q
                    JOIN evaluation_case_result c ON c.run_id=ANY(q.result_ids)
                    WHERE q.id=%s AND c.error_category IS NOT NULL
                """, (row["id"],)).fetchall()
                if len(reasons) == 1:
                    error = reasons[0]["error_category"]
        except subprocess.TimeoutExpired:
            status, error = "UNKNOWN", "EVALUATOR_TIMEOUT"
        except (OSError, ValueError, RuntimeError) as exc:
            status, error = "FAILED", type(exc).__name__
        db.execute("UPDATE evaluation_request SET status=%s,error_category=%s,finished_at=now() WHERE id=%s",
                   (status, error, row["id"]))
        if error == "FREE_QUOTA_EXHAUSTED" and row["spec"]["suite"] == "harbor":
            db.execute("""
                UPDATE evaluation_request SET status='FAILED',error_category=%s,finished_at=now()
                WHERE status='QUEUED' AND spec->>'suite'='harbor' AND spec->>'model'=%s
            """, (error, row["spec"]["model"]))
        return True


async def loop(once=False):
    while True:
        try:
            worked = await asyncio.to_thread(dispatch_once)
        except OperationalError:
            if once:
                raise
            logging.getLogger(__name__).warning("Evaluation queue is waiting for PostgreSQL")
            worked = False
        if not worked:
            if once:
                return
            await asyncio.sleep(3)
