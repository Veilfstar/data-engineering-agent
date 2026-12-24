"""Preflight the pinned Harbor verifier using reference solutions."""

import argparse
import json
import os
import re
import shlex
import subprocess
from collections import Counter
from pathlib import Path
from uuid import uuid4
import yaml

from platform_app.evaluation_queue import primary_suite
from platform_app.evaluation_records import harbor_cases, harbor_evidence_sha256
from platform_app.harbor_contract import LOCAL_DBT_DEPENDENCY, dbt_infrastructure_issue, local_task_sha256
from platform_app.lever import ROOT, sha256
from platform_app.measure import HARBOR_DATUS_IMAGE, harbor_base_image, prepare_harbor_task


def adapt_reference(task):
    if task.name != "dbt-fix-division-by-zero":
        return None
    script = task / "solution/solve.sh"
    before = sha256(script)
    source = script.read_text(encoding="utf-8")
    old = "    group by customer_id\n"
    new = "    group by customer_id, ref.ref_date\n"
    if source.count(old) != 1 or "cross join ref_date ref" not in source:
        raise ValueError("The upstream reference changed. Review its group-by compatibility first.")
    with script.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write(source.replace(old, new, 1))
    return {"file": "solution/solve.sh", "before": before, "after": sha256(script)}


def verifier_snapshot(task):
    return {path.relative_to(task).as_posix(): sha256(path) for path in sorted((task / "tests").rglob("*"))
            if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc"}


def verifier_check_counts(log):
    if not log.is_file():
        return None
    with log.open("rb") as stream:
        stream.seek(max(0, log.stat().st_size - 65536))
        tail = stream.read().decode("utf-8", errors="replace")
    matches = re.findall(r"(?m)^Test results: (\d+) passed, (\d+) skipped, (\d+) failed\s*$", tail)
    if len(matches) == 1:
        return dict(zip(("passed", "skipped", "failed"), map(int, matches[0]), strict=True))
    return None


def verified_check_counts(report_path, report, case):
    native_ref = case.get("native_report_ref")
    if not native_ref:
        return None
    directory = report_path.parent.resolve()
    relative = Path(native_ref).parent / "verifier/test-stdout.txt"
    log = (directory / relative).resolve()
    digest = report["evidence_sha256"].get(relative.as_posix())
    if log.is_relative_to(directory) and digest and log.is_file() and sha256(log) == digest:
        return verifier_check_counts(log)
    return None


def pin_reference_dependencies(task):
    script = task / "solution/solve.sh"
    if not script.is_file():
        return None
    original = script.read_text(encoding="utf-8")
    matches = list(re.finditer(r"(?m)^[ \t]*dbt deps[ \t]*$", original))
    if len(matches) != 1 or 'cd "$DBT_PROJECT_DIR"' not in original[:matches[0].start()]:
        return None
    before = sha256(script)
    line = matches[0]
    prepare = shlex.join(["python", "-c", LOCAL_DBT_DEPENDENCY]) + ' "$DBT_PROJECT_DIR"'
    script.write_text(original[:line.start()] + prepare + "\n" + original[line.start():],
                      encoding="utf-8", newline="\n")
    return {"file": "solution/solve.sh", "before": before, "after": sha256(script)}


def verified_preflight_case(report_path, report, case, expected_verifier):
    task = case["task_id"]
    if report.get("verifier_locks", {}).get(task) != expected_verifier or not expected_verifier:
        return "evidence_unavailable"
    native_ref = case.get("native_report_ref")
    if not native_ref:
        return "environment_blocked" if report.get("returncode") == 124 else "evidence_unavailable"
    expected = report.get("evidence_sha256", {}).get(native_ref)
    directory = report_path.parent.resolve()
    native = (directory / native_ref).resolve()
    if not native.is_relative_to(directory) or not expected or not native.is_file() or sha256(native) != expected:
        return "evidence_unavailable"
    seen = harbor_cases(directory, task, 1)[0]
    if seen.get("native_report_ref") != native_ref:
        return "evidence_unavailable"
    log = native.parent / "agent/oracle.txt"
    for evidence in (log, native.parent / "verifier/test-stdout.txt"):
        digest = report["evidence_sha256"].get(evidence.relative_to(directory).as_posix())
        if digest and (not evidence.resolve().is_relative_to(directory)
                       or not evidence.is_file() or sha256(evidence) != digest):
            return "evidence_unavailable"
    if log.is_file() and dbt_infrastructure_issue(log.read_text(encoding="utf-8", errors="replace")):
        return "environment_blocked"
    if case.get("passed") is True and seen.get("passed") is True:
        return "reference_passed"
    if case.get("passed") is False and seen.get("passed") is False:
        return "reference_failed"
    return "evidence_unavailable"


def coverage(sample, sample_digest, tasks, output_root):
    """Summarize verifiable reference attempts without executing a trial."""
    ledger = {case["task"]: {"task": case["task"], "category": case["category"], "status": "not_run", "attempts": 0}
              for case in sample["cases"]}
    locks = {}
    statuses = {}
    reports = sorted(output_root.glob("*/preflight.json"), key=lambda path: (path.stat().st_mtime_ns, path.parent.name))
    for path in reports:
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
            if (report.get("kind") != "offline-oracle-preflight" or report.get("model_calls") != 0
                    or report.get("sample_sha256") != sample_digest):
                continue
            for case in report["cases"]:
                task = case["task_id"]
                if task not in ledger:
                    continue
                if task not in locks:
                    locks[task] = verifier_snapshot(tasks / task)
                try:
                    status = verified_preflight_case(path, report, case, locks[task])
                except (OSError, ValueError, TypeError, KeyError):
                    status = "evidence_unavailable"
                ledger[task].update(status=status, report=path.parent.name)
                ledger[task].pop("verifier_checks", None)
                if status in {"reference_passed", "reference_failed"}:
                    if counts := verified_check_counts(path, report, case):
                        ledger[task]["verifier_checks"] = counts
                ledger[task]["attempts"] += 1
                statuses.setdefault(task, set()).add(status)
        except (OSError, ValueError, TypeError, KeyError):
            continue
    categories = {}
    for row in ledger.values():
        row["had_verified_reference_pass"] = "reference_passed" in statuses.get(row["task"], set())
        categories.setdefault(row["category"], Counter())[row["status"]] += 1
    counts = Counter()
    for row in ledger.values():
        counts.update(row.get("verifier_checks", {}))
    return {"kind": "offline-reference-coverage", "sample_sha256": sample_digest,
            "scheduled": len(ledger), "latest_status_counts": dict(Counter(row["status"] for row in ledger.values())),
            "verified_check_totals": dict(counts), "tasks_with_check_counts": sum("verifier_checks" in row for row in ledger.values()),
            "categories": categories, "tasks": list(ledger.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    config = primary_suite()
    parser.add_argument("--task", action="append", help="Limit preflight to these task IDs")
    parser.add_argument("--sample", type=Path, help="Validate the pinned sample with the reference solver")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--pending-only", action="store_true", help="Skip tasks with a currently verified reference pass")
    selection.add_argument("--next", action="store_true", help="Run at most one pending task, in frozen sample order")
    presentation = parser.add_mutually_exclusive_group()
    presentation.add_argument("--list-only", action="store_true")
    presentation.add_argument("--coverage", action="store_true", help="Summarize existing reports for the entire sample")
    args = parser.parse_args()
    tasks = ROOT / "vendor/data-eng-bench/tasks"
    sample_digest = None
    known = config["tasks"]
    if args.sample:
        sample = json.loads(args.sample.read_text(encoding="utf-8"))
        if sample["dataset_sha256"] != sha256(tasks.parent / "dataset.toml") or sample.get("backend") != "duckdb":
            parser.error("The sample does not match the locked DuckDB dataset")
        known = [case["task"] for case in sample["cases"]]
        if len(set(known)) != sample["sample_size"] or len(known) != sample["sample_size"]:
            parser.error("Invalid sample size or duplicate task")
        for case in sample["cases"]:
            name = case["task"]
            if (not name.isascii() or not name.replace("-", "").isalnum()
                    or not (tasks / name / "task.toml").is_file()
                    or local_task_sha256(tasks / name) != case["task_sha256"]):
                parser.error(f"Task lock mismatch: {name}")
        sample_digest = sha256(args.sample)
    selected = list(dict.fromkeys(args.task or known))
    if not selected or set(selected) - set(known):
        parser.error("Select tasks in the primary suite or provided sample")
    if (args.pending_only or args.next) and (not args.sample or args.coverage):
        parser.error("--pending-only and --next require a sample and are used for selection")
    if args.next and args.task:
        parser.error("--next selects a task from the full sample")
    output_root = ROOT / "workspaces/harbor-preflight"
    skipped = []
    if args.pending_only or args.next:
        passed = {row["task"] for row in coverage(sample, sample_digest, tasks, output_root)["tasks"]
                  if row["status"] == "reference_passed"}
        skipped = [task for task in selected if task in passed]
        selected = [task for task in selected if task not in passed]
        if args.next:
            selected = selected[:1]
    if args.coverage:
        if not args.sample or args.task:
            parser.error("--coverage requires --sample and reports the entire sample")
        print(json.dumps(coverage(sample, sample_digest, tasks, output_root), indent=2))
        return 0
    if args.list_only or not selected:
        print(json.dumps({"kind": "reference_preflight", "selected": selected,
                          "skipped_verified": skipped, "sample_sha256": sample_digest}, indent=2))
        return 0
    harness = ROOT / ".venv-eval/Scripts/harbor.exe"
    output = output_root / uuid4().hex
    try:
        base_image = harbor_base_image()
        runtime = subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", HARBOR_DATUS_IMAGE],
            encoding="utf-8", timeout=15,
        ).strip()
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        parser.exit(2, f"Reference preflight could not inspect the locked local Docker images: {exc}\n")
    output.mkdir(parents=True)
    prepared = [
        prepare_harbor_task(tasks / name, output, datus_image=HARBOR_DATUS_IMAGE) for name in selected
    ]
    if any(path.parent != output / "task" for path in prepared):
        raise ValueError("All preflight tasks must use isolated copies of the published task files")
    verifier_locks = {}
    for task in prepared:
        upstream = verifier_snapshot(tasks / task.name)
        if not upstream or verifier_snapshot(task) != upstream:
            raise ValueError(f"Verifier copy does not match the locked files: {task.name}")
        verifier_locks[task.name] = upstream
        compose = task / "environment/docker-compose.yaml"
        definition = yaml.safe_load(compose.read_text(encoding="utf-8"))
        for service in definition["services"].values():
            service["network_mode"] = "none"
        compose.write_text(yaml.safe_dump(definition, sort_keys=False), encoding="utf-8")
    adaptations = {path.name: result for path in prepared if (result := adapt_reference(path))}
    dependency_adaptations = {path.name: result for path in prepared if (result := pin_reference_dependencies(path))}
    env = {name: value for name, value in os.environ.items()
           if not name.endswith(("_API_KEY", "_AUTH_TOKEN", "_PROJECT_KEY"))}
    env.update(DB_TYPE="duckdb", TEST_DIR="/tests", DO_NOT_TRACK="1", PYTHONUTF8="1",
               LITELLM_LOCAL_MODEL_COST_MAP="True")
    command = [
        str(harness), "run", "--path", str(output / "task"), "--agent", "oracle",
        "--n-attempts", "1", "--n-concurrent", "1", "--jobs-dir", str(output / "harbor"),
        "--ae", "DB_TYPE=duckdb",
    ]
    print(output, flush=True)
    with (output / "native.log").open("wb") as log:
        try:
            run = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                                 check=False, timeout=2400)
            returncode = run.returncode
        except subprocess.TimeoutExpired:
            returncode = 124
    cases = [harbor_cases(output, name, 1)[0] for name in selected]
    for case, task in zip(cases, prepared, strict=True):
        if verifier_snapshot(task) != verifier_locks[task.name]:
            case.update(passed=None, native_score=None, status="FAILED", error_category="VERIFIER_CHANGED")
            returncode = returncode or 1
        elif case.get("native_report_ref"):
            log = (output / case["native_report_ref"]).parent / "agent/oracle.txt"
            if log.is_file() and (reason := dbt_infrastructure_issue(log.read_text(encoding="utf-8", errors="replace"))):
                case.update(passed=None, native_score=None, status="FAILED", error_category=reason)
                returncode = returncode or 1
    evidence_hashes = harbor_evidence_sha256(output, cases)
    for case in cases:
        if case.get("native_report_ref"):
            trial = (output / case["native_report_ref"]).parent
            for evidence in (trial / "agent/oracle.txt", trial / "verifier/test-stdout.txt"):
                if evidence.resolve().is_relative_to(output.resolve()) and evidence.is_file():
                    evidence_hashes[evidence.relative_to(output).as_posix()] = sha256(evidence)
            if case.get("passed") is not None:
                case["verifier_checks"] = verifier_check_counts(trial / "verifier/test-stdout.txt")
    summary = {
        "kind": "offline-oracle-preflight",
        "model_calls": 0,
        "returncode": returncode,
        "base_image": base_image,
        "datus_image_id": runtime,
        "plan_sha256": sha256(ROOT / "evaluation/plan.yaml"),
        "sample_sha256": sample_digest,
        "skipped_verified": skipped,
        "evidence_sha256": evidence_hashes,
        "verifier_locks": verifier_locks,
        "reference_adaptations": adaptations,
        "dependency_adaptations": dependency_adaptations,
        "cases": cases,
    }
    receipt = output / "preflight.json"
    staged = receipt.with_suffix(".tmp")
    staged.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    staged.replace(receipt)
    print(json.dumps(summary), flush=True)
    return returncode or (0 if all(case["passed"] is True for case in cases) else 1)


if __name__ == "__main__":
    raise SystemExit(main())
