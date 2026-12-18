"""Run approved capabilities in isolated attempt directories."""

import argparse
import asyncio
import json
import logging
import mimetypes
import shutil
import socket
import sqlite3
from subprocess import TimeoutExpired
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256 as digest
from pathlib import Path
from time import monotonic
from uuid import uuid4

import httpx
from psycopg import OperationalError

from platform_app import contract_runner, evaluation_queue, knowledge_review, quality_audit, store
from platform_app.store import ARTIFACT_ROOT, artifact_path
from platform_app.contracts import RETAIL_PREPARE_MODE, RETAIL_REPAIR_MODES, TaskContract
from platform_app.free_models import require_datus_free_target
from platform_app.lever import CORRECTIONS, DATA_CONTRACT, ROOT, SOURCE, SOURCE_HASH, SQL, build_warehouse, sha256, project_directory
from platform_app.lever_expansion import compile_pipeline
from platform_app.lever_release import FULL_LAYERS, RELEASE_MODES, verify_opportunity_approval
from platform_app.model_projection import LEVER_MODEL_COLUMNS, LEVER_SOURCE, validate_projection
from platform_app.runtime.agent_client import DatusClient, assistant_sql, observed_count
from platform_app.runtime.agent_registry import task_agent
from platform_app.runtime.sync_semantics import verified_model
from platform_app.retail import (
    RETAIL_SOURCE_SHA, WAREHOUSE_MODEL_COLUMNS, WAREHOUSE_SOURCE, dbt_gate_error,
    pinned_source, run_dbt, source_catalog, validate_warehouse_projection,
)

PROJECT_TABLES = {"lever": LEVER_SOURCE, "retail": WAREHOUSE_SOURCE}

def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def input_files(task_id):
    with store.connect() as db:
        rows = db.execute("""
            SELECT a.* FROM task_dependency d JOIN task_attempt ta ON ta.task_id=d.depends_on_id
            JOIN artifact a ON a.attempt_id=ta.id
            WHERE d.task_id=%s AND ta.status='SUCCESS' AND a.validation_status='PASSED'
        """, (task_id,)).fetchall()
    inputs = {}
    refs = []
    for row in rows:
        path = artifact_path(row["relative_path"])
        if not path.is_file() or sha256(path) != row["sha256"]:
            raise ValueError(f"Dependency artifact changed: {row['logical_name']}")
        name = row["logical_name"]
        if name in inputs:
            raise ValueError(f"Ambiguous dependency artifact: {name}")
        inputs[name] = path
        refs.append({"artifact_id": str(row["id"]), "producer_attempt": str(row["attempt_id"]),
                     "logical_name": name, "sha256": row["sha256"]})
    return inputs, sorted(refs, key=lambda ref: ref["logical_name"])


def continuation_trace(attempt_id):
    with store.connect() as db:
        record = db.execute("""
            SELECT id, relative_path, sha256 FROM artifact
            WHERE attempt_id=%s AND logical_name='trace.jsonl'
        """, (attempt_id,)).fetchone()
    if record is None or not store.artifact_matches(record):
        return None
    return record


def task_context(project, contract, refs, owner, *, use_knowledge=True):
    table = PROJECT_TABLES[project]
    subject = project_directory(project, root=ROOT) / "subject"
    versions = {path.relative_to(subject).as_posix(): sha256(path) for path in sorted(subject.rglob("*.yaml"))}
    native_agent = task_agent(contract.capability, contract.access)
    hints = []
    if use_knowledge and native_agent == "gen_sql":
        try:
            hints = contract_runner.approved_projection_guidance()
        except (OSError, sqlite3.Error):
            logging.getLogger(__name__).warning("Portable repair knowledge is temporarily unavailable")
    return {
        "datasource": project,
        "source_schema_version": SOURCE_HASH if project == "lever" else RETAIL_SOURCE_SHA,
        "semantic_version": digest(json.dumps(versions, sort_keys=True).encode()).hexdigest() if versions else None,
        "contract": contract.model_dump(),
        "table_paths": [table] if native_agent else [],
        "sql_paths": (knowledge_review.context_references(owner, project, goal=contract.goal)
                      if use_knowledge and native_agent == "gen_sql" else []),
        "repair_hints": hints,
        "input_artifacts": refs,
    }


def run_local(row, contract, output, inputs):
    capability = contract.capability
    if capability == "requirement":
        scopes = {
            "candidate": "Official requisition Quickstart",
            "validated": "Official requisition Quickstart release",
            "expanded": "Lever full-layer candidate with the proposed opportunity grain",
            "expanded_validated": "Lever full-layer release gate",
            "retail_time_candidate": "Reviewed Retail transaction time candidate rules",
            "retail_duplicate_candidate": "Retail staging exact business row replays",
            "retail_order_status_candidate": "Retail normalized order status with raw status provenance",
            "retail_integrated_candidate": "Retail full dbt with exact replays, order status and scoped key",
        }
        write_json(output / "requirement.json", {
            "request": contract.goal,
            "project": row["project_id"],
            "scope": scopes[row["mode"]] if row["project_id"] == "lever" or row["mode"] in RETAIL_REPAIR_MODES
                     else "Official retail dbt develop",
            "mode": row["mode"],
        })
    elif capability == "semantic":
        evidence = ROOT / "workspaces" / row["project_id"] / "dosi_source_verification.json"
        _, report = verified_model(row["project_id"], evidence, sha256(evidence))
        write_json(output / "semantic.json", report)
    elif capability == "build":
        full_release = row["mode"] == "expanded_validated"
        expanded = row["mode"] == "expanded" or full_release
        if expanded:
            compile_pipeline(output / "pipeline.sql", review_opportunity_grain=True)
        else:
            shutil.copyfile(SQL, output / "pipeline.sql")
        shutil.copyfile(DATA_CONTRACT, output / "data_contract.yaml")
        candidate = row["mode"] in {"candidate", "expanded"}
        db_path = output / ("candidate/lever.duckdb" if candidate else "lever.duckdb")
        configured_approval = store.setting("LEVER_CORRECTION_APPROVAL")
        approval = Path(configured_approval) if not candidate and configured_approval else None
        proposal = CORRECTIONS if candidate or approval else None
        opportunity_approval = None
        if full_release:
            path = store.setting("LEVER_OPPORTUNITY_APPROVAL")
            if not path or approval is None:
                write_json(output / "business_approval_requirements.json", {
                    "source_sha256": SOURCE_HASH,
                    "pipeline_sha256": sha256(output / "pipeline.sql"),
                    "requisition_proposal_sha256": sha256(CORRECTIONS),
                    "required_approvals": ["requisition_corrections", "opportunity_grain"],
                })
                return "FAILED", "LEVER_BUSINESS_APPROVAL_REQUIRED"
            opportunity_approval = json.loads(Path(path).read_text(encoding="utf-8-sig"))
            try:
                verify_opportunity_approval(opportunity_approval, sha256(output / "pipeline.sql"))
            except ValueError:
                return "FAILED", "LEVER_OPPORTUNITY_APPROVAL_MISMATCH"
        report = build_warehouse(
            db_path, output / "build_report.json", proposal=proposal, approval=approval,
            sql_path=output / "pipeline.sql", contract_path=output / "data_contract.yaml",
            verify_expansion=expanded,
        )
        if full_release:
            report["validation_profile"] = RELEASE_MODES[row["mode"]]
            report["opportunity_approval"] = opportunity_approval
            write_json(output / "build_report.json", report)
        if report["status"] != "PASSED":
            return "FAILED", "DATA_QUALITY"
    elif capability in {"quality", "lineage"}:
        report = json.loads(inputs["build_report.json"].read_text(encoding="utf-8"))
        write_json(output / f"{capability}.json", report[capability])
    elif capability == "retail_catalog":
        write_json(output / "retail_catalog.json", source_catalog())
    elif capability == "retail_dbt":
        cache = ROOT / "workspaces/retail/dbt-dependencies"
        candidate = inputs.get("model_candidate.sql") if row["mode"] == "candidate" else None
        if row["mode"] == "candidate" and candidate is None:
            return "FAILED", "MODEL_CANDIDATE_MISSING"
        source_corrections = None
        if row["mode"] == "validated":
            corrections = store.setting("RETAIL_SOURCE_CORRECTIONS")
            review = store.setting("RETAIL_SOURCE_REVIEW")
            if bool(corrections) != bool(review):
                return "FAILED", "RETAIL_SOURCE_REVIEW_INCOMPLETE"
            if corrections:
                source_corrections = (Path(corrections), Path(review))
        try:
            result = run_dbt(output, contract.timeout_seconds, project_gate=row["mode"] == "validated",
                             packages_from=cache if (cache / "package-lock.yml").is_file() else None,
                             transaction_time_candidate=row["mode"] == "retail_time_candidate",
                             duplicate_key_candidate=row["mode"] == "retail_duplicate_candidate",
                             normalize_order_status=row["mode"] == "retail_order_status_candidate",
                             integrated_candidate=row["mode"] == "retail_integrated_candidate",
                             model_sql=candidate.read_bytes().decode("utf-8") if candidate else None,
                             source_corrections=source_corrections, prepare_warehouse=row["mode"] == RETAIL_PREPARE_MODE)
        except TimeoutExpired:
            return "FAILED", "DBT_SUBPROCESS_TIMEOUT"
        if result is None:
            native_report = output / "dbt_quality.json"
            if native_report.is_file():
                statuses = json.loads(native_report.read_text(encoding="utf-8"))["statuses"]
                return "FAILED", dbt_gate_error(statuses) or "DBT_BUILD_FAILED"
            return "FAILED", "DBT_BUILD_FAILED"
        write_json(output / "dbt_report.json", result)
        if row["mode"] == "retail_duplicate_candidate":
            statuses = Counter(item["status"] for item in result["tests"].values())
            if error := dbt_gate_error(statuses):
                return "FAILED", error
        if row["mode"] in {"validated", "retail_integrated_candidate"} and result["release_gate_error"]:
            return "FAILED", result["release_gate_error"]
    return "SUCCESS", None


def checked_model_sql(project, draft):
    if project == "lever":
        return validate_projection(draft, LEVER_SOURCE, LEVER_MODEL_COLUMNS)
    return validate_warehouse_projection(draft)


def save_model_candidate(project, output, sql, *, provenance=None, repair=None):
    (output / "model_candidate.sql").write_text(sql, encoding="utf-8")
    report = {
        "source": PROJECT_TABLES[project],
        "grain": ["requisition_id" if project == "lever" else "warehouse_id"], "status": "VALIDATED",
        "execution": "PINNED_LEVER_SQL" if project == "lever" else "PINNED_DBT_MODEL",
    }
    if provenance:
        report.update(generation="REVIEWED_SQL_REUSE", reused_from=provenance, model_calls=0)
    if repair:
        report.update(generation="NATIVE_AGENT_WITH_LOCAL_REPAIR", local_repair=repair, repair_model_calls=0)
    write_json(output / "model_report.json", report)


def repair_known_projection(project, draft):
    if project == "lever":
        if sha256(SOURCE) != SOURCE_HASH:
            raise ValueError("Source snapshot changed")
        database, mapping, grain = SOURCE, LEVER_MODEL_COLUMNS, "requisition_id"
    else:
        database, mapping, grain = pinned_source(), WAREHOUSE_MODEL_COLUMNS, "warehouse_id"
    schema, table = PROJECT_TABLES[project].split(".", 1)
    contract = contract_runner.ProjectionContract(
        schema_name=schema, table=table, grain=[grain],
        fields={name: {"source": source, "trim": trim} for name, (source, trim) in mapping.items()},
    )
    return contract_runner.run(database, contract, draft, contract_runner.DEFAULT_KNOWLEDGE)


def approved_model_candidate(row, contract, context):
    if (row["mode"] == "benchmark" or row.get("continuation")
            or contract.capability not in {"lever_model", "retail_model"} or not context["semantic_version"]):
        return None
    project = row["project_id"]
    for draft, provenance in knowledge_review.reusable_models(
        row["owner"], project, row["mode"], contract, context["source_schema_version"], context["semantic_version"],
    ):
        try:
            return checked_model_sql(project, draft), provenance
        except ValueError:
            continue
    return None


async def run_datus_task(row, contract, output, context, previous_trace=None):
    if not store.setting("DASHSCOPE_API_KEY"):
        return "FAILED", "DASHSCOPE_KEY_MISSING", None
    project = row["project_id"]
    table_name = PROJECT_TABLES[project]
    endpoint = (
        store.setting("DATUS_RETAIL_URL", "http://127.0.0.1:8001")
        if project == "retail" else store.setting("DATUS_URL", "http://127.0.0.1:8000")
    )
    async with httpx.AsyncClient(
        base_url=endpoint,
        timeout=httpx.Timeout(90, connect=5),
    ) as client:
        await require_datus_free_target(client)
        exploring = contract.capability == "explore"
        if exploring:
            table = await client.get("/api/v1/table/detail", params={"table": table_name, "datasource": project})
            table.raise_for_status()
            data = table.json()
            if not data.get("success") or not data.get("data", {}).get("table", {}).get("columns"):
                return "FAILED", "CATALOG_INVALID", None
            write_json(output / "schema.json", data["data"])
        if exploring:
            message = f"请只读执行 SELECT COUNT(*) AS total_rows FROM {table_name}，返回真实结果。"
        elif project == "lever":
            message = (
                f"为 {table_name} 返回一个 DuckDB staging 字段映射草案。只返回一个 SQL 代码块。"
                "用一个直接 SELECT 将 TRIM(id) 命名为 requisition_id，将 TRIM(name) 命名为 requisition_name，"
                "将 TRIM(status) 命名为 status，将 TRIM(team) 命名为 team。请保留上述四列，不添加条件或其他运算。"
            )
        else:
            message = (
                f"为 {table_name} 生成一个 DuckDB 仓库 staging 模型候选。"
                "SQL 只包含一个直接 SELECT，粒度为一行一个 warehouse_id。"
                "输出三列 warehouse_id、warehouse_type、country_code，"
                "对后两列去掉首尾空格。无需执行 SQL，按原生响应结构返回 SQL。"
            )
        if not exploring and context.get("repair_hints"):
            message += "\n\nReviewed guidance for direct projections:\n" + "\n".join(
                hint["guidance"] for hint in context["repair_hints"]
            )
        trace = output / "trace.jsonl"
        continuation = row.get("continuation")
        if continuation is not None and previous_trace is None:
            return "UNKNOWN", "DATUS_RESUME_TRACE_INVALID", None
        result = await DatusClient(client).run(
            row["owner"], message, task_agent(contract.capability, contract.access), trace, datasource=project,
            table_paths=context["table_paths"],
            sql_paths=context["sql_paths"],
            continuation=continuation, previous_trace=previous_trace,
            checkpoint=lambda session_id: asyncio.to_thread(store.checkpoint_session, row, session_id),
        )
        write_json(output / f"{contract.capability}_tool_result.json", {
            "status": result.status,
            "data_ref": trace.name,
            "error_code": result.error_code,
            "retryable": result.retryable,
            "elapsed_ms": result.elapsed_ms,
            "trace_id": result.trace_id,
            "session_id": result.session_id,
            "event_cursor": result.event_cursor,
        })
        if result.status != "COMPLETED":
            return result.status, result.error_code, result
        if exploring:
            expected = {"lever": 200, "retail": 5}[project]
            count = observed_count(trace, table_name)
            write_json(output / "explore_report.json", {"asset": table_name, "rows": count, "expected": expected})
            if count != expected:
                return "FAILED", "SOURCE_COUNT_UNCONFIRMED", result
        else:
            draft = None
            repair = None
            try:
                draft = assistant_sql(trace)
                sql = checked_model_sql(project, draft)
            except ValueError:
                if not draft or row["mode"] == "benchmark" or continuation is not None:
                    return "FAILED", f"{project.upper()}_MODEL_CONTRACT", result
                try:
                    verified = await asyncio.to_thread(repair_known_projection, project, draft)
                except (OSError, ValueError, sqlite3.Error):
                    return "FAILED", f"{project.upper()}_MODEL_CONTRACT", result
                if verified["status"] != "PASSED":
                    write_json(output / "model_repair_check.json", verified)
                    return "FAILED", f"{project.upper()}_MODEL_CONTRACT", result
                sql, repair = verified["sql"], {**verified["repair"], "checks": verified["checks"]}
            save_model_candidate(project, output, sql, repair=repair)
        return "SUCCESS", None, result


def lease_file_records(output):
    records = []
    for path in sorted(output.rglob("*")):
        if path.is_symlink():
            raise ValueError("Symbolic link in artifact output")
        if path.is_file():
            records.append((path.relative_to(output).as_posix(), path.relative_to(ARTIFACT_ROOT).as_posix(),
                            sha256(path), mimetypes.guess_type(path)[0] or "application/octet-stream", path.stat().st_size))
    return records


async def execute(row):
    contract = TaskContract.model_validate(row["contract"])
    attempt_path = ARTIFACT_ROOT / str(row["workflow_id"]) / str(row["revision"]) / contract.key / str(row["attempt"])
    output = attempt_path / "output"
    output.mkdir(parents=True)
    write_json(attempt_path / "contract.json", row["contract"])
    result = None
    refs = []
    context = {}
    quality = None
    model_execution = None
    started = monotonic()

    async def keep_lease():
        while True:
            await asyncio.sleep(15)
            if not await asyncio.to_thread(store.heartbeat, row):
                return

    watch = asyncio.create_task(keep_lease())
    try:
        inputs, refs = await asyncio.to_thread(input_files, row["id"])
        previous_trace = None
        if row.get("continuation"):
            prior_id = row["continuation"]["waiting_attempt_id"]
            prior_trace = await asyncio.to_thread(continuation_trace, prior_id)
            if prior_trace is not None:
                previous_trace = artifact_path(prior_trace["relative_path"])
                refs.append({"artifact_id": str(prior_trace["id"]), "producer_attempt": str(prior_id),
                             "logical_name": "previous_attempt/trace.jsonl", "sha256": prior_trace["sha256"]})
        context = await asyncio.to_thread(
            task_context, row["project_id"], contract, refs, row["owner"], use_knowledge=row["mode"] != "benchmark",
        )
        if row.get("continuation"):
            context["resumes_attempt"] = str(row["continuation"]["waiting_attempt_id"])
        write_json(attempt_path / "context_refs.json", context)
        if task_agent(contract.capability, contract.access):
            async with asyncio.timeout(contract.timeout_seconds):
                approved = await asyncio.to_thread(approved_model_candidate, row, contract, context)
                if approved:
                    sql, provenance = approved
                    model_execution = {
                        "generation": "REVIEWED_SQL_REUSE", "model_calls": 0,
                        "source_artifact_id": provenance["artifact_id"], "knowledge_review_id": provenance["knowledge_review_id"],
                    }
                    save_model_candidate(row["project_id"], output, sql, provenance=provenance)
                    (output / "trace.jsonl").write_text(json.dumps({
                        "kind": "reviewed_sql_reuse", "payload": {"provenance": provenance, "model_calls": 0},
                    }) + "\n", encoding="utf-8")
                    refs.append(provenance)
                    write_json(attempt_path / "context_refs.json", context)
                    status, error = "SUCCESS", None
                else:
                    status, error, result = await run_datus_task(row, contract, output, context, previous_trace=previous_trace)
                    if status == "SUCCESS" and contract.capability in {"lever_model", "retail_model"}:
                        report = json.loads((output / "model_report.json").read_text(encoding="utf-8"))
                        model_execution = {"generation": report.get("generation", "NATIVE_AGENT")}
        else:
            status, error = await asyncio.to_thread(run_local, row, contract, output, inputs)
        if status == "SUCCESS" and not all((output / name).is_file() for name in contract.outputs):
            status, error = "FAILED", "OUTPUT_MISSING"
        quality = await asyncio.to_thread(quality_audit.collect, output, contract.capability, row["owner"])
    except TimeoutError:
        status, error = "UNKNOWN", "ATTEMPT_TIMEOUT"
    except Exception as exc:
        status, error = ("UNKNOWN" if row.get("continuation") else "FAILED"), type(exc).__name__
        write_json(output / "diagnostic.json", {"error_type": error})
    finally:
        watch.cancel()
        await asyncio.gather(watch, return_exceptions=True)
    if result is None:
        data_ref = next((name for name in contract.outputs if (output / name).is_file()), None)
        write_json(output / f"{contract.capability}_tool_result.json", {
            "status": status,
            "data_ref": data_ref,
            "error_code": error,
            "retryable": False,
            "elapsed_ms": int((monotonic() - started) * 1000),
            "trace_id": str(row["attempt"]),
        })
    files = await asyncio.to_thread(lease_file_records, output)
    artifact_ids = {file[0]: uuid4() for file in files}
    staged_manifest = attempt_path / "manifest.json.tmp"
    write_json(staged_manifest, {
        "producer_attempt": str(row["attempt"]), "status": status,
        "input_artifact_ids": [ref["artifact_id"] for ref in refs],
        "source_schema_version": context.get("source_schema_version"),
        "semantic_version": context.get("semantic_version"),
        "validated_at": datetime.now(timezone.utc).isoformat() if status == "SUCCESS" else None,
        **({"model_execution": model_execution} if status == "SUCCESS" and model_execution else {}),
        "files": [
            {"logical_name": name, "relative_path": path, "sha256": checksum,
             "media_type": media, "size": size, "artifact_id": str(artifact_ids[name])}
            for name, path, checksum, media, size in files
        ],
    })
    try:
        accepted = await asyncio.to_thread(
            store.complete, row, status, files, error=error, session=result.session_id if result else None,
            cursor=result.event_cursor if result else None, retryable=result.retryable if result else False,
            artifact_ids=artifact_ids, interaction=result.interaction if result else None, quality=quality,
            model_execution=model_execution,
        )
        if accepted:
            staged_manifest.replace(attempt_path / "manifest.json")
        return accepted
    finally:
        staged_manifest.unlink(missing_ok=True)


async def loop(worker, once=False):
    while True:
        try:
            claimed = await asyncio.to_thread(store.claim, worker)
            if claimed:
                await execute(claimed)
                continue
            if once:
                return
        except OperationalError as error:
            if once:
                raise
            logging.getLogger(__name__).warning("Worker database operation interrupted (%s). Retrying.", type(error).__name__)
            await asyncio.sleep(5)
            continue
        await asyncio.sleep(1)


async def migrate_until_ready(once=False):
    delay = 2
    while True:
        try:
            await asyncio.to_thread(store.migrate)
            return
        except OperationalError:
            if once:
                raise
            logging.getLogger(__name__).warning("Waiting for PostgreSQL before starting the worker.")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Drain ready tasks and stop")
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=2)
    args = parser.parse_args()
    await migrate_until_ready(args.once)
    workflows = [loop(f"{socket.gethostname()}-{uuid4().hex}", args.once) for _ in range(args.workers)]
    await asyncio.gather(*workflows, evaluation_queue.loop(args.once))


if __name__ == "__main__":
    asyncio.run(main())
