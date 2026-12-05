"""Run the authorized full-platform Harbor cases without replaying passed slots."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from uuid import UUID, uuid4

from evaluation.run_primary import summarize
from platform_app.evaluation_queue import acceptance_snapshot, primary_suite
from platform_app.harbor_contract import harness_sha256, local_task_sha256
from platform_app.lever import ROOT, sha256


def verified_passes(previous, allowed_specs):
    """Keep evidence references for previously passed slots without merging their scores."""
    passes = []
    seen = set()
    rows = [
        *previous.get("skipped_passed", []),
        *({**row, "harness_sha256": previous["harness_sha256"]} for row in previous["requests"]),
    ]
    for row in rows:
        spec = row["spec"]
        slot = spec["task"], spec["group"]
        if allowed_specs.get(slot) != spec or slot in seen or not row["result_ids"]:
            continue
        checked = {**row, "result_ids": [UUID(value) for value in row["result_ids"]]}
        cases = summarize([checked], row["harness_sha256"])["cases"]
        if cases and all(case["passed"] is True for case in cases):
            passes.append(checked)
            seen.add(slot)
    return passes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--fresh", action="store_true", help="Run every planned case with a new score")
    source.add_argument("--reuse", type=UUID, help="Graded DeepSeek pilot run ID")
    source.add_argument("--resume", type=Path, help="Incomplete report from the same evaluation harness")
    source.add_argument("--remaining-from", type=Path, help="Only run slots without a verified pass in this report")
    parser.add_argument("--list-only", action="store_true", help="Print the planned slots without launching Harbor")
    parser.add_argument("--finish-batch", action="store_true", help="Continue after an official score of zero")
    parser.add_argument("--sample", type=Path, help="Use a frozen Data-Eng-Bench sampling manifest")
    args = parser.parse_args()
    plan = primary_suite()
    acceptance, acceptance_digest = acceptance_snapshot()
    identity = harness_sha256(ROOT)
    output_root = ROOT / "workspaces/evaluations"
    model = "deepseek-flash"
    plan_digest = sha256(ROOT / "evaluation/plan.yaml")
    sample_digest = None
    sample_tasks = {}
    if args.sample:
        sample_path = args.sample.resolve()
        sample = json.loads(sample_path.read_text(encoding="utf-8"))
        dataset = ROOT / "vendor/data-eng-bench"
        if (sample["dataset_sha256"] != sha256(dataset / "dataset.toml")
                or sample["experiment_group"] != "full_platform" or sample["rounds_for_new_cases"] != 1):
            parser.error("The sample does not match the pinned dataset and full-platform protocol")
        sample_tasks = {case["task"]: case for case in sample["cases"]}
        if len(sample_tasks) != sample["sample_size"] or len(sample["cases"]) != len(sample_tasks):
            parser.error("The sample has an inconsistent task count")
        for task, case in sample_tasks.items():
            if (not task.isascii() or not task.replace("-", "").isalnum()
                    or local_task_sha256(dataset / "tasks" / task) != case["task_sha256"]):
                parser.error(f"The sampled task changed after selection: {task}")
        sample_digest = sha256(sample_path)
        plan = {**plan, "tasks": list(sample_tasks), "rounds": 1}
    requests = []
    for task in plan["tasks"]:
        requests.append({
            "spec": {"task": task, "group": "full_platform", "rounds": plan["rounds"], "model": model},
            "status": "QUEUED", "result_ids": [],
        })
    report_root = ROOT / "workspaces/workbench-runtime"
    path = report_root / f"deepseek-harbor-{uuid4().hex}.json"
    skipped_passed = []
    if args.reuse:
        pilot = json.loads((output_root / args.reuse.hex / "run.json").read_text(encoding="utf-8"))
        matches = [request for request in requests
                   if pilot["tasks"] == [request["spec"]["task"]]
                   and pilot["experiment_group"] == request["spec"]["group"]]
        if len(matches) != 1 or pilot["budget"].get("provider") != "deepseek":
            parser.error("The pilot must belong to the authorized DeepSeek matrix")
        matches[0].update(status="COMPLETED", result_ids=[args.reuse])
        if any(case["passed"] is not True for case in summarize(matches, identity)["cases"]):
            parser.error("The pilot must pass the official verifier for this harness")
    elif args.resume or args.remaining_from:
        previous_path = (args.resume or args.remaining_from).resolve()
        if previous_path.parent != report_root:
            parser.error("Resume requires a report in the workbench runtime directory")
        previous = json.loads(previous_path.read_text(encoding="utf-8"))
        if ((previous["provider"], previous["model"], previous["plan_sha256"], previous["acceptance_sha256"])
                != ("deepseek", model, plan_digest, acceptance_digest)):
            parser.error("The previous report belongs to a different experiment")
        if previous.get("sample_sha256") and previous["sample_sha256"] != sample_digest:
            parser.error("Use the original frozen sample when resuming its report")
        if any(row["status"] == "RUNNING" for row in previous["requests"]):
            parser.error("Resolve the running request before resuming")
        allowed = {(row["spec"]["task"], row["spec"]["group"]): row["spec"] for row in requests}
        skipped_passed = verified_passes(previous, allowed)
        passed_slots = {(row["spec"]["task"], row["spec"]["group"]): row for row in skipped_passed}
        if args.remaining_from:
            requests = [row for slot, row in zip(allowed, requests, strict=True) if slot not in passed_slots]
        else:
            if (previous["harness_sha256"] != identity or previous.get("skipped_passed")
                    or [row["spec"] for row in previous["requests"]] != list(allowed.values())):
                parser.error("Resume requires a complete matrix from the same harness. Use --remaining-from for a subset.")
            for slot, row in zip(allowed, requests, strict=True):
                if slot in passed_slots:
                    prior = passed_slots[slot]
                    row.update(status=prior["status"], result_ids=prior["result_ids"])
    if sample_tasks:
        carried = {task for task, case in sample_tasks.items() if case["status"] == "carried"}
        if carried - {row["spec"]["task"] for row in skipped_passed}:
            parser.error("The sampled carried cases require their verified previous scores")
    if args.list_only:
        upcoming = [row["spec"] for row in requests if not row["result_ids"]]
        print(json.dumps({"skipped_passed": [row["spec"] for row in skipped_passed],
                          "will_run": upcoming[:1] if sample_tasks else upcoming,
                          "remaining_count": len(upcoming)}, indent=2))
        return 0
    print(path, flush=True)

    def snapshot():
        result = summarize(requests, identity)
        data = {"provider": "deepseek", "model": model, "harness_sha256": identity,
                "plan_sha256": plan_digest,
                "acceptance_sha256": acceptance_digest, "continue_on_scored_failure": args.finish_batch,
                "experiment_group": "full_platform",
                "requests": requests, **result}
        if args.remaining_from:
            data.update(scope="remaining-only", previous_report=previous_path.name, skipped_passed=skipped_passed)
        if sample_digest:
            data.update(sample_sha256=sample_digest, sample_file=str(sample_path),
                        categories={task: case["category"] for task, case in sample_tasks.items()})
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(data, default=str, indent=2) + "\n", encoding="utf-8")
        temp.replace(path)
        return result

    snapshot()
    official_failures = False
    env = {**os.environ, "PYTHONUTF8": "1", "LITELLM_LOCAL_MODEL_COST_MAP": "True"}
    for request in requests:
        if request["result_ids"]:
            continue
        spec = request["spec"]
        if sample_digest and local_task_sha256(dataset / "tasks" / spec["task"]) != sample_tasks[spec["task"]]["task_sha256"]:
            raise ValueError(f"The sampled task changed during the batch: {spec['task']}")
        print(spec["task"], spec["group"], flush=True)
        request["status"] = "RUNNING"
        snapshot()
        child = subprocess.run([
            sys.executable, "-m", "platform_app.measure", "harbor", "--deepseek",
            "--acceptance", str(acceptance), "--executable", str(Path(sys.executable).with_name("harbor.exe")),
            "--task", spec["task"], "--group", spec["group"], "--rounds", str(spec["rounds"]),
            "--harness-sha256", identity,
        ], cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if child.stderr:
            print(child.stderr, file=sys.stderr, flush=True)
        for line in reversed(child.stdout.splitlines()):
            output = Path(line).resolve()
            if output.parent == output_root and (output / "run.json").is_file():
                request["result_ids"] = [UUID(output.name)]
                break
        request["status"] = "COMPLETED" if child.returncode == 0 else "FAILED"
        if not request["result_ids"]:
            request["error_category"] = "RUN_EVIDENCE_UNAVAILABLE"
        snapshot()
        cases = summarize([request], identity)["cases"]
        print(json.dumps(cases, default=str), flush=True)
        if child.returncode != 0 or any(case["passed"] is None for case in cases):
            print("Stopped after the first failed run or official judgment. Review the saved evidence before resuming.",
                  flush=True)
            return 1
        if any(case["passed"] is False for case in cases):
            official_failures = True
            if not args.finish_batch:
                print("Stopped after the first unsuccessful official judgment.", flush=True)
                return 1
        if sample_tasks:
            break
    return int(official_failures)


if __name__ == "__main__":
    raise SystemExit(main())
