"""Run the fixed primary benchmark for both groups and capture official results."""
import argparse
import json
import time
from collections import Counter
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from psycopg import OperationalError

from platform_app import store
from platform_app.evaluation_queue import (
    EvaluationRequest, acceptance_snapshot, primary_suite, submit_one, validate_request,
)
from platform_app.evaluation_records import harbor_cases, harbor_evidence_sha256, pass_statistics
from platform_app.lever import ROOT, sha256


def summarize(requests, expected_harness=None):
    cases = []
    for request in requests:
        spec = request["spec"]
        outcome = {"task": spec["task"], "group": spec["group"], "request_status": request["status"]}
        if request["result_ids"]:
            result_id = request["result_ids"][0]
            outcome["result_id"] = result_id
            output = ROOT / "workspaces/evaluations" / result_id.hex
            try:
                recorded = json.loads((output / "run.json").read_text(encoding="utf-8")) if expected_harness else None
                if expected_harness and recorded["budget"].get("harness_sha256") != expected_harness:
                    outcome["error_category"] = "HARNESS_REVISION_MISMATCH"
                elif recorded and recorded.get("integrity_error"):
                    outcome["error_category"] = recorded["integrity_error"]
                else:
                    batch = harbor_cases(output, spec["task"], spec["rounds"], expected_group=spec["group"])
                    if expected_harness and (
                        (recorded["tasks"], recorded["experiment_group"], recorded["rounds"], recorded["model"])
                        != ([spec["task"]], spec["group"], spec["rounds"], spec["model"])
                        or recorded["evidence_sha256"] != harbor_evidence_sha256(output, batch)
                    ):
                        outcome["error_category"] = "RUN_EVIDENCE_MISMATCH"
                    else:
                        cases.extend({**outcome, **case} for case in batch)
                        continue
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                outcome["error_category"] = "RUN_EVIDENCE_UNAVAILABLE"
        elif request.get("error_category"):
            outcome["error_category"] = request["error_category"]
        cases.extend({**outcome, "task_id": spec["task"], "round": number, "passed": None, "native_score": None}
                     for number in range(1, spec["rounds"] + 1))
    groups = {}
    for group in sorted({case["group"] for case in cases}):
        members = [case for case in cases if case["group"] == group]
        passed = sum(case.get("passed") is True for case in members)
        graded = sum(type(case.get("passed")) is bool for case in members)
        usage = [case["tokens"] for case in members if case.get("tokens") is not None]
        timed = [case["elapsed_ms"] for case in members if case.get("elapsed_ms") is not None]
        repairs = [case for case in members if case.get("validation_repair_attempted")]
        causes = Counter(category for case in members
                         for category in {category for item in case.get("attribution", [])
                                          for category in (item["category"], *item.get("file_categories", {}).values())})
        groups[group] = {
            "passed": passed, "graded": graded, "scheduled": len(members),
            "pass_rate": passed / graded if graded == len(members) else None,
            "tokens_recorded": sum(usage) if usage else None, "cases_with_tokens": len(usage),
            "mean_tokens": round(sum(usage) / len(usage)) if usage else None,
            "mean_elapsed_ms": round(sum(timed) / len(timed)) if timed else None,
            "cases_with_validation": sum(bool(case.get("validation_recorded")) for case in members),
            "validation_repairs_attempted": len(repairs),
            "passed_after_validation_repair": sum(case.get("passed") is True for case in repairs),
            "validation_repair_outcomes": dict(sorted(Counter(
                case["validation_repair_outcome"] for case in repairs if case.get("validation_repair_outcome")
            ).items())),
            "cases_with_local_sql_repairs": sum(
                bool(case.get("local_sql_repair_rounds") or case.get("local_output_contract_repaired")) for case in members
            ),
            "truncated_outputs_validated_first": sum(bool(case.get("truncated_output_validated_first")) for case in members),
            "attribution_case_counts": dict(sorted(causes.items())),
            "round_statistics": pass_statistics(members),
        }
    return {"groups": groups, "cases": cases}


def run(model, label, reuse):
    config = primary_suite()
    plan_sha256 = sha256(ROOT / "evaluation/plan.yaml")
    _, acceptance = acceptance_snapshot()
    identity = validate_request(EvaluationRequest(suite=config["suite"], task=config["tasks"][0],
                                                  model=model, rounds=config["rounds"])).harness_sha256
    ids = []
    with store.connect() as db:
        previous = db.execute("SELECT id,spec,status,result_ids,acceptance_sha256 FROM evaluation_request WHERE id=%s",
                              (reuse,)).fetchone() if reuse else None
    if reuse:
        if previous is None or previous["status"] != "COMPLETED" or len(previous["result_ids"]) != 1:
            raise ValueError("The supplied pilot request has no completed result")
        spec = previous["spec"]
        if (spec["suite"] != config["suite"] or spec["task"] not in config["tasks"] or
                spec["group"] not in config["groups"] or spec["model"] != model or spec["rounds"] != config["rounds"]
                or spec.get("harness_sha256") != identity or previous["acceptance_sha256"] != acceptance):
            raise ValueError("Pilot parameters differ from the selected experiment")
        if any(case.get("passed") is None for case in summarize([previous], expected_harness=identity)["cases"]):
            raise ValueError("The pilot has no usable score for the current harness")
    pending = []
    for task in config["tasks"]:
        for group in config["groups"]:
            item = validate_request(EvaluationRequest(suite=config["suite"], task=task, group=group,
                                                      model=model, rounds=config["rounds"], harness_sha256=identity))
            spec = item.model_dump(mode="json", exclude_none=True)
            if previous and previous["spec"] == spec:
                pending.append((item, None))
                continue
            key = uuid5(NAMESPACE_URL, f"data-agent/{label}/{acceptance}/{identity}/{model}/{task}/{group}")
            pending.append((item, key))
    with store.connect() as db:
        for item, key in pending:
            row = submit_one(db, "local-operator", key, item, acceptance) if key is not None else previous
            ids.append(row["id"])
    for (item, _), request_id in zip(pending, ids, strict=True):
        print(item.task, item.group, request_id, flush=True)
    report_id = uuid5(NAMESPACE_URL, f"data-agent/report/{label}/{acceptance}/{identity}/{model}/{reuse}")
    path = ROOT / "workspaces/workbench-runtime" / f"{label}-{report_id.hex}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    print(path, flush=True)
    last = None
    while True:
        try:
            with store.connect() as db:
                rows = db.execute("SELECT id,spec,status,error_category,result_ids FROM evaluation_request WHERE id=ANY(%s)",
                                  (ids,)).fetchall()
        except OperationalError:
            time.sleep(15)
            continue
        by_id = {row["id"]: row for row in rows}
        ordered = [by_id[item] for item in ids]
        if ordered != last:
            result = summarize(ordered, expected_harness=identity)
            report = {"model": model, "plan_sha256": plan_sha256,
                      "acceptance_sha256": acceptance, "harness_sha256": identity, "requests": ordered, **result}
            temporary = path.with_suffix(f".{uuid4().hex}.tmp")
            temporary.write_text(json.dumps(report, default=str, indent=2) + "\n", encoding="utf-8")
            temporary.replace(path)
            print(json.dumps(result["groups"]), flush=True)
            last = ordered
        if all(row["status"] not in {"RUNNING", "QUEUED"} for row in ordered):
            break
        time.sleep(15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True)
    parser.add_argument("--label", default="data-eng-bench-retail-4-matched")
    parser.add_argument("--reuse", type=UUID)
    arguments = parser.parse_args()
    if not arguments.label.replace("-", "").isalnum():
        parser.error("Use a letters, digits, and hyphens in the label")
    run(arguments.model, arguments.label, arguments.reuse)
