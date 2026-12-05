"""Generate isolated BIRD predictions through the platform's Datus and scheduler adapters."""

import argparse
import asyncio
import csv
import json
import os
import shutil
import sqlite3
import subprocess
import time
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZipFile

import httpx
import yaml
from sqlglot import exp, parse

from platform_app import store
from platform_app.contracts import TaskContract
from platform_app.experiments import GROUPS, evaluation_schema
from platform_app.free_models import BASE_URL, earliest_free_chat, require_datus_free_target, require_free_model
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.agent_client import (
    DatusClient, EvaluationContainerError, assistant_sql, prediction_failure_category, trace_usage,
)
from platform_app.runtime.verify_bird_interface import ARCHIVE, ARCHIVE_SHA256

SOURCE = "bird_sqlite"
IMAGE = "data-agent-datus:0.4.3"
MAX_OUTPUT_TOKENS = 4096


def prepare_case(archive, databases, task_id, public):
    cases = json.loads(archive.read("dev_20240627/dev.json"))
    record = next((row for row in cases if row["question_id"] == task_id), None)
    if record is None:
        raise ValueError(f"Unknown BIRD task {task_id}")
    db = record["db_id"]
    members = [member for member in databases.namelist() if member.endswith(f"/{db}/{db}.sqlite")]
    if len(members) != 1:
        raise ValueError(f"Expected one BIRD database for {db}")
    public.mkdir()
    with databases.open(members[0]) as source, (public / "case.sqlite").open("xb") as target:
        shutil.copyfileobj(source, target)
    return {key: record[key] for key in ("question_id", "db_id", "question", "evidence")}


@contextmanager
def serving_case(public, model, max_turns, image=IMAGE, *, datasource=SOURCE,
                 dialect="sqlite", filename="case.sqlite", max_output_tokens=MAX_OUTPUT_TOKENS,
                 metadata_tools_only=False):
    config = {
        "agent": {
            "home": "/tmp/datus", "project_name": datasource, "sql_read_only": True,
            "filesystem": {"strict": True}, "target": "bailian_free",
            "permissions": {"profile": "normal", "rules": [
                {"tool": "filesystem_tools", "pattern": method, "permission": "deny"}
                for method in ("write_*", "edit_*", "delete_*")
            ]},
            "models": {"bailian_free": {
                "type": "openai", "base_url": BASE_URL, "api_key": "${BAILIAN_PROJECT_KEY}",
                "model": model, "enable_thinking": False, "max_tokens": max_output_tokens,
            }},
            "services": {"datasources": {datasource: {
                "type": dialect, "uri": f"{dialect}:////case/{filename}", "read_only": True, "default": True,
            }}},
        },
    }
    if metadata_tools_only:
        config["agent"]["agentic_nodes"] = {"gen_sql": {
            "node_class": "gen_sql", "tools": "db_tools.list_tables, db_tools.describe_table",
        }}
    (public / "agent.yml").write_text(yaml.safe_dump(config), encoding="utf-8")
    key = store.setting("DASHSCOPE_API_KEY")
    if not key:
        raise RuntimeError("DASHSCOPE_API_KEY is missing")
    handle = f"data-agent-eval-{uuid4().hex}"
    start = [
        "docker", "run", "-d", "--rm", "--pull", "never", "--name", handle, "--publish", "127.0.0.1::8000",
        "--read-only", "--tmpfs", "/tmp", "--tmpfs", "/var/tmp", "--workdir", "/tmp",
        "--env", "HOME=/tmp",
        "--env", "BAILIAN_PROJECT_KEY", "--mount", f"type=bind,source={public},target=/case,readonly",
        image, "--config", "/case/agent.yml", "--datasource", datasource,
        "--output-dir", "/tmp/datus-output", "--max_steps", str(max_turns),
    ]
    try:
        try:
            subprocess.run(start, check=True, stdout=subprocess.PIPE,
                           env={**os.environ, "BAILIAN_PROJECT_KEY": key}, timeout=60)
            endpoint = subprocess.check_output(["docker", "port", handle, "8000/tcp"], text=True, timeout=10).strip()
        except (OSError, subprocess.SubprocessError) as error:
            raise EvaluationContainerError(f"Could not start the isolated Datus service: {type(error).__name__}") from error
        if not endpoint:
            raise EvaluationContainerError("The isolated Datus service did not expose its port")
        yield f"http://{endpoint}"
    finally:
        try:
            subprocess.run(["docker", "stop", "--time", "4", handle], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=15, check=False)
        except (OSError, subprocess.SubprocessError):
            # Retain the startup or prediction failure when the engine is unreachable.
            pass


def read_sqlite(database, query, *, enforce_contract, limit):
    if enforce_contract:
        statements = parse(query, read="sqlite")
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError("Prediction must be one SQLite query")
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro&immutable=1", uri=True)) as db:
        allowed = {sqlite3.SQLITE_READ, sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE}
        db.set_authorizer(lambda action, *_: sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY)
        deadline = time.monotonic() + 12
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        cursor = db.execute(query)
        rows = cursor.fetchmany(limit + 1)
        if len(rows) > limit:
            raise ValueError("Prediction exceeded its result row budget")
        return [column[0] for column in cursor.description], rows


def guarded_query(database, query, output, *, enforce_contract):
    columns, rows = read_sqlite(database, query, enforce_contract=enforce_contract, limit=50000)
    with output.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)


def prompt_for(case, database, features):
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro&immutable=1", uri=True)) as db:
        rows = db.execute("SELECT name,sql FROM sqlite_schema WHERE type='table' AND sql IS NOT NULL ORDER BY name").fetchall()
        relationships = []
        if "ontology" in features:
            for table, _ in rows:
                relationships.extend((table, item[3], item[2], item[4]) for item in
                                     db.execute("SELECT * FROM pragma_foreign_key_list(?)", (table,)))
    data = {"question": case["question"], "hint": case["evidence"], "schema": [ddl for _, ddl in rows]}
    if "ontology" in features:
        data["catalog_relationships"] = relationships
    if "memory" in features:
        # Read-only development experience from verify_bird_interface.py.
        data["reviewed_sql_practice"] = "For ranked rates, exclude undefined rates caused by zero or NULL denominators."
    if "contract" in features:
        data["output_contract"] = "One read-only SQLite query, returning the requested fields and grain."
    return "Answer with SQLite SQL in one SQL code block.\n" + json.dumps(data, ensure_ascii=False)


async def native_prediction(endpoint, model, prompt, trace, max_turns, *, subagent, datasource, timeout_seconds=100):
    async with httpx.AsyncClient(base_url=endpoint, timeout=httpx.Timeout(60, connect=3), trust_env=False) as client:
        startup_attempts = 45
        for attempt in range(startup_attempts):
            try:
                if await require_datus_free_target(client) != model:
                    raise ValueError("Unexpected model in the isolated runner")
                break
            except httpx.TransportError:
                if attempt == startup_attempts - 1:
                    raise
            except httpx.HTTPStatusError as error:
                if error.response.status_code not in {502, 503, 504} or attempt == startup_attempts - 1:
                    raise
            await asyncio.sleep(1)
        require_free_model(model, "chat")
        async with asyncio.timeout(timeout_seconds):
            result = await DatusClient(client).run(
                "benchmark", prompt, subagent, trace, datasource=datasource, max_turns=max_turns, interactive=False,
            )
    if result.status != "COMPLETED":
        raise ValueError(f"Native Datus prediction failed: {result.status} {result.error_code}")


async def generate(endpoint, model, prompt, output, max_turns, subagent="gen_sql"):
    trace = output / "trace.jsonl"
    await native_prediction(endpoint, model, prompt, trace, max_turns, subagent=subagent, datasource=SOURCE)
    query = assistant_sql(trace)
    if not query:
        raise ValueError("Native Datus did not return a confirmed SQL prediction")
    (output / "prediction.sql").write_text(query, encoding="utf-8")


async def execute_case(case, public, output, model, max_turns, features, image=IMAGE):
    database = public / "case.sqlite"
    owner = f"bird-eval-{uuid4().hex}"
    workflow = None
    if "scheduler" in features:
        workflow = store.create_workflow(SOURCE, f"BIRD {case['question_id']}", "benchmark", owner, [
            TaskContract(key="predict", capability="explore", goal="Generate SQL", outputs=["prediction.sql"]),
            TaskContract(key="execute", capability="quality", goal="Execute read-only", depends_on=["predict"],
                         outputs=["prediction.csv"]),
        ])
    for stage in ("predict", "execute"):
        row = store.claim(owner, workflow) if workflow else None
        if workflow and (row is None or row["logical_key"] != stage):
            raise RuntimeError(f"Scheduler did not authorize stage {stage}")
        async def keep_lease():
            while True:
                await asyncio.sleep(10)
                if not await asyncio.to_thread(store.heartbeat, row):
                    return
        watch = asyncio.create_task(keep_lease()) if row else None
        try:
            if stage == "predict":
                with serving_case(public, model, max_turns, image) as endpoint:
                    await generate(endpoint, model, prompt_for(case, database, features), output, max_turns,
                                   subagent="gen_sql" if features else None)
            else:
                guarded_query(database, (output / "prediction.sql").read_text(encoding="utf-8"),
                              output / "prediction.csv", enforce_contract="contract" in features)
        except Exception as error:
            if row:
                store.complete(row, "UNKNOWN" if isinstance(error, TimeoutError) else "FAILED", [],
                               error=type(error).__name__)
            raise
        finally:
            if watch:
                watch.cancel()
                await asyncio.gather(watch, return_exceptions=True)
        if row and not store.complete(row, "SUCCESS", []):
            raise RuntimeError("The scheduler lease no longer permits the result")
    trace = output / "trace.jsonl"
    tokens, counts = trace_usage(trace)
    return {
        "workflow_id": str(workflow) if workflow else None,
        "prediction_sha256": sha256(output / "prediction.csv"),
        "sql_sha256": sha256(output / "prediction.sql"),
        "trace_sha256": sha256(trace), "tokens": tokens, "tool_calls": counts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--group", choices=GROUPS, required=True)
    parser.add_argument("--task", nargs="+", type=int, required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 6), default=3)
    parser.add_argument("--model")
    parser.add_argument("--max-turns", type=int, choices=range(1, 13), default=12)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if any(task < 2 for task in args.task) or len(set(args.task)) != len(args.task):
        parser.error("Select distinct holdout task IDs. Tasks 0 and 1 are development cases.")
    if sha256(ARCHIVE) != ARCHIVE_SHA256:
        raise ValueError("BIRD archive differs from its pinned SHA256")
    model = require_free_model(args.model or earliest_free_chat(), "chat")
    features = GROUPS[args.group]
    image = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", IMAGE],
                                    text=True, timeout=10).strip()
    destination = ROOT / "workspaces/bird-predictions" / uuid4().hex
    destination.mkdir(parents=True)
    report = {"suite": "bird", "group": args.group, "model": model, "features": sorted(features),
              "data_sha256": ARCHIVE_SHA256, "image_id": image, "max_output_tokens": MAX_OUTPUT_TOKENS,
              "max_turns": args.max_turns, "rounds": args.rounds, "cases": []}
    with ZipFile(ARCHIVE) as archive, TemporaryDirectory(prefix="bird-", dir=destination) as temp:
        scratch = Path(temp)
        with archive.open("dev_20240627/dev_databases.zip") as source, (scratch / "dbs.zip").open("xb") as target:
            shutil.copyfileobj(source, target)
        isolation = evaluation_schema() if "scheduler" in features else nullcontext()
        with ZipFile(scratch / "dbs.zip") as databases, isolation as schema:
            report["scheduler_schema"] = schema
            for round_id in range(1, args.rounds + 1):
                for task in args.task:
                    public = scratch / f"case-{task}-{round_id}"
                    output = destination / f"round-{round_id}" / str(task)
                    output.mkdir(parents=True)
                    started = time.monotonic()
                    case = prepare_case(archive, databases, task, public)
                    row = {"task": task, "round": round_id, "status": "COMPLETED"}
                    try:
                        row.update(asyncio.run(execute_case(case, public, output, model, args.max_turns, features, image)))
                    except (ValueError, OSError, TimeoutError, httpx.HTTPError, sqlite3.Error, RuntimeError,
                            subprocess.SubprocessError) as error:
                        row.update(status="FAILED", exception_type=type(error).__name__, error_category=prediction_failure_category(
                            [output / "trace.jsonl"], error,
                        ))
                    row["elapsed_ms"] = int((time.monotonic() - started) * 1000)
                    report["cases"].append(row)
                    (destination / "predictions.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(destination)
    return int(all(row["status"] != "COMPLETED" for row in report["cases"]))


if __name__ == "__main__":
    raise SystemExit(main())
