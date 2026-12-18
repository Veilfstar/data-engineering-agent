"""Index successful and failed formal runs without substituting missing scores."""

import csv
import json
import shutil
from datetime import datetime
from uuid import UUID

from psycopg.types.json import Jsonb

from platform_app import store
from platform_app.experiments import HARBOR_CONTINUATION_EVENT
from platform_app.harbor_contract import harbor_attribution
from platform_app.lever import ROOT, sha256


def record(output, metadata, cases=()):
    run_id = UUID(output.name)
    revision = metadata["evaluator_revision"]
    directory = output.relative_to(ROOT).as_posix()
    store.migrate()
    with store.connect() as db:
        db.execute("INSERT INTO evaluation_suite VALUES (%s,%s) ON CONFLICT DO NOTHING",
                   (metadata["suite"], revision))
        db.execute("""
            INSERT INTO evaluation_run(
                id,suite_id,suite_revision,experiment_group,agent_revision,data_sha256,model,budget,status,summary_ref
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (id) DO NOTHING
        """, (
            run_id, metadata["suite"], revision, metadata.get("experiment_group"), metadata.get("agent_revision"),
            metadata.get("data_sha256"), metadata.get("model") or metadata.get("judge_model"),
            Jsonb(metadata.get("budget", {})), "COMPLETED" if metadata["returncode"] == 0 else "FAILED",
            f"{directory}/run.json",
        ))
        for case in cases:
            score = case.get("native_score")
            db.execute("""
                INSERT INTO evaluation_case_result VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (run_id,task_id,round) DO NOTHING
            """, (
                run_id, case["task_id"], case["round"], case["status"], Jsonb(score) if score is not None else None,
                case.get("passed"), case.get("elapsed_ms"), case.get("tokens"), case.get("tool_calls"),
                case.get("error_category"), case.get("native_report_ref"), case.get("trace_ref"),
            ))


def record_prediction_failure(prediction, suite, task, group, model, attempt):
    from platform_app.lever import sha256

    evidence = json.loads((prediction / "failure.json").read_text(encoding="utf-8"))
    if (evidence["task"], evidence["experiment_group"], evidence["model"]) != (task, group, model):
        raise ValueError("Prediction failure does not match the requested experiment")
    output = ROOT / "workspaces/evaluations" / prediction.name
    output.mkdir(parents=True, exist_ok=True)
    trace = prediction / "prediction-trace.jsonl"
    trace_ref = None
    if evidence.get("trace_sha256"):
        if trace.is_symlink() or not trace.is_file() or sha256(trace) != evidence["trace_sha256"]:
            raise ValueError("Prediction failure trace changed")
        shutil.copyfile(trace, output / trace.name)
        trace_ref = trace.name
    metadata = {
        "suite": suite, "task": task, "round": attempt, "experiment_group": group, "model": model,
        "evaluator_revision": "027ccaf20f0d3743d9291fd575d9bc785a5fe3db", "data_sha256": evidence["source_sha256"],
        "returncode": 1, "budget": evidence["budget"], "native_report": None,
        "prediction_failure": evidence["error_category"],
    }
    case = {
        "task_id": task, "round": attempt, "status": "FAILED", "native_score": None,
        "error_category": evidence["error_category"], "trace_ref": trace_ref,
        **{key: evidence.get(key) for key in ("elapsed_ms", "tokens", "tool_calls")},
    }
    (output / "run.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    record(output, metadata, [case])
    return UUID(output.name)


def dacomp_case(output, metadata):
    native = output / "native_report.json"
    result = json.loads(native.read_text(encoding="utf-8")) if native.is_file() else {}
    score = None
    if metadata["returncode"] == 0:
        if metadata["suite"] == "dacomp-de-arch" and {"actual_score", "max_score"} <= result.keys():
            score = {"value": result["actual_score"], "maximum": result["max_score"]}
        elif metadata["suite"] in {"dacomp-de-impl", "dacomp-de-evol"} and "final_score" in result:
            score = {"value": result["final_score"], "evaluation_level": result.get("evaluation_level")}
        elif metadata["suite"] == "dacomp-da":
            for name in result.get("reports", []):
                path = (output / name).resolve()
                if not path.is_relative_to(output.resolve()):
                    raise ValueError("Native DAComp report is outside its evaluation run")
                with path.open(encoding="utf-8-sig", newline="") as stream:
                    row = next((row for row in csv.DictReader(stream) if row["instance_id"] == metadata["task"]), None)
                if row is not None:
                    score = {
                        name: row[name] for name in ("rubrics_total_score", "gsb_total_score") if row.get(name)
                    }
                    if score:
                        break
    completed = bool(score)
    case = {
        "task_id": metadata["task"], "round": metadata.get("round", 1),
        "status": "COMPLETED" if completed else "FAILED",
        "error_category": None if completed else (metadata.get("error_category") or "NATIVE_SCORE_MISSING"),
        "native_report_ref": native.name if native.is_file() else None,
        "native_score": score or None,
    }
    return [case]


def bird_cases(output, tasks, rounds):
    cases = []
    for index in range(rounds):
        directory = output / "agent-home/integration" / f"chat_agentic_{index}"
        files = sorted(directory.glob("evaluation_round_*.json"))
        native = files[0] if len(files) == 1 else None
        report = json.loads(native.read_text(encoding="utf-8")) if native else {}
        ids = report.get("task_ids", {})
        categories = {}
        for key in ("matched_task_ids", "empty_result_task_ids", "mismatched_task_ids", "failed_task_ids"):
            values = ids.get(key) or ""
            if isinstance(values, str):
                values = values.split(",")
            for task in values:
                categories.setdefault(str(task).strip(), set()).add(key)
        for task in tasks:
            labels = categories.get(task, set())
            category = next(iter(labels)) if len(labels) == 1 else None
            observed = category in ("matched_task_ids", "empty_result_task_ids", "mismatched_task_ids")
            cases.append({
                "task_id": task, "round": index + 1, "status": "COMPLETED" if observed else "FAILED",
                "passed": category == "matched_task_ids" if observed else None,
                "error_category": None if observed else (category or ("NATIVE_RESULT_AMBIGUOUS" if labels else "NATIVE_RESULT_MISSING")),
                "native_report_ref": native.relative_to(output).as_posix() if native else None,
            })
    return cases


def pass_statistics(cases):
    tasks = {}
    for case in cases:
        tasks.setdefault(case["task_id"], []).append(case)
    result = {"tasks": len(tasks), "attempts": len(cases), "unscored_attempts": sum(row["passed"] is None for row in cases)}
    if not any(case["passed"] is not None for case in cases):
        return result

    def proportion(tally):
        known = [value for value in tally if value is not None]
        return {"passed": sum(known), "denominator": len(known), "unknown": len(tally) - len(known)}

    first, at_least_one, all_rounds = [], [], []
    for rounds in tasks.values():
        first.append(next((row["passed"] for row in rounds if row["round"] == 1), None))
        values = [row["passed"] for row in rounds]
        at_least_one.append(True if True in values else None if None in values else False)
        all_rounds.append(False if False in values else None if None in values else True)
    result.update(pass_at_1=proportion(first), any_round=proportion(at_least_one), all_rounds=proportion(all_rounds))
    return result


def harbor_evidence_sha256(output, cases):
    evidence = {}
    for case in cases:
        for field in ("native_report_ref", "trace_ref"):
            name = case.get(field)
            if name and name not in evidence:
                path = output / name
                if not path.resolve().is_relative_to(output.resolve()):
                    raise ValueError("Harbor evidence is outside its evaluation run")
                evidence[name] = sha256(path)
    return evidence


def harbor_cases(output, task, rounds, expected_group=None):
    trials = []
    for path in (output / "harbor").rglob("result.json"):
        value = json.loads(path.read_text(encoding="utf-8"))
        if value.get("task_name") in {task, f"snowflake-labs/{task}"} and "trial_name" in value:
            trials.append((value, path))
    trials.sort(key=lambda item: (item[0].get("started_at") or "", item[0]["trial_name"]))
    cases = []
    for index in range(rounds):
        result, native = trials[index] if index < len(trials) else ({}, None)
        error = (result.get("exception_info") or {}).get("exception_type")
        rewards = (result.get("verifier_result") or {}).get("rewards") or {}
        reward = rewards.get("reward")
        valid_reward = type(reward) in (int, float) and 0 <= reward <= 1
        elapsed_ms = None
        if result.get("started_at") and result.get("finished_at"):
            start = datetime.fromisoformat(result["started_at"])
            end = datetime.fromisoformat(result["finished_at"])
            elapsed_ms = int((end - start).total_seconds() * 1000)
        agent = result.get("agent_result") or {}
        agent_metadata = agent.get("metadata") or {}
        error = agent_metadata.get("dbt_infrastructure_issue") or error
        if (expected_group is not None and (agent or valid_reward)
                and agent_metadata.get("experiment_group") != expected_group):
            error = error or "HARNESS_GROUP_MISMATCH"
        input_tokens, output_tokens = agent.get("n_input_tokens"), agent.get("n_output_tokens")
        trace = native.parent / "agent/datus-trace.jsonl" if native else None
        tokens = input_tokens + output_tokens if type(input_tokens) is int and type(output_tokens) is int else None
        output_truncated = False
        if trace and trace.is_file():
            totals = []
            segment = []
            with trace.open(encoding="utf-8-sig", errors="replace") as stream:
                for line in stream:
                    try:
                        message = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(message, dict):
                        continue
                    if message.get("kind") == HARBOR_CONTINUATION_EVENT:
                        totals.append(max(segment, default=None))
                        segment.clear()
                        output_truncated = False
                        continue
                    for item in message.get("content") or []:
                        payload = item.get("payload") or {}
                        if item.get("type") == "usage":
                            value = payload.get("total_tokens")
                            if type(value) is int:
                                segment.append(value)
                        content = str(payload.get("content", "")).casefold()
                        if "free quota exhausted" in content and (
                            item.get("type") == "error" or "chat interaction failed" in content
                        ):
                            error = "FREE_QUOTA_EXHAUSTED"
                        if ("truncated at the output token limit" in content
                                and (item.get("type") == "error" or "chat interaction failed" in content)):
                            output_truncated = True
            if tokens is None:
                totals.append(max(segment, default=None))
                observed_totals = [total for total in totals if total is not None]
                tokens = sum(observed_totals) if observed_totals else None
        observed = valid_reward and error is None
        passed = reward == 1 if observed else None
        cases.append({
            "task_id": task, "round": index + 1,
            "status": "COMPLETED" if observed else "TIMEOUT" if error and "Timeout" in error else "FAILED",
            "native_score": rewards if observed else None, "passed": passed,
            "elapsed_ms": elapsed_ms,
            "tokens": tokens,
            "validation_recorded": "dbt_parse_exit_code" in agent_metadata,
            "validation_repair_attempted": "dbt_build_continuation" in agent_metadata,
            "validation_repair_outcome": (agent_metadata.get("dbt_build_continuation") or {}).get("outcome"),
            "local_sql_repair_rounds": len(agent_metadata.get("local_binding_repairs") or []),
            "local_output_contract_repaired": bool(agent_metadata.get("local_contract_repairs")
                                                   or agent_metadata.get("local_receivables_count_repair")),
            "attribution": harbor_attribution(agent_metadata, passed),
            "truncated_output_validated_first": "truncated_output_validate_first" in agent_metadata,
            "error_category": error or (
                "AGENT_OUTPUT_TOKEN_LIMIT" if output_truncated and (not observed or reward < 1)
                else None if observed else "NATIVE_RESULT_MISSING"
            ),
            "native_report_ref": native.relative_to(output).as_posix() if native else None,
            "trace_ref": trace.relative_to(output).as_posix() if trace and trace.is_file() else None,
        })
    return cases
