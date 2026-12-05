"""Score previously frozen BIRD predictions with the pinned offline Datus comparator."""

import argparse
import json
import re
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZipFile

from platform_app.bird_prediction import GROUPS, IMAGE, guarded_query, prepare_case
from platform_app.evaluation_records import record
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.verify_bird_interface import ARCHIVE, ARCHIVE_SHA256


def compare(bundle, image=IMAGE):
    script = ROOT / "platform_app/runtime/bird_compare.py"
    result = subprocess.run([
        "docker", "run", "--rm", "--pull", "never", "--network", "none", "--read-only", "--tmpfs", "/tmp",
        "--mount", f"type=bind,source={bundle},target=/scoring,readonly",
        "--mount", f"type=bind,source={script},target=/judge.py,readonly",
        "--entrypoint", "python", image, "/judge.py",
    ], stdout=subprocess.PIPE, check=True, encoding="utf-8", timeout=300)
    return json.loads(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    origin = args.predictions.resolve()
    report = json.loads((origin / "predictions.json").read_text(encoding="utf-8"))
    if (report["suite"] != "bird" or report["group"] not in GROUPS
            or report["features"] != sorted(GROUPS[report["group"]])
            or report["data_sha256"] != ARCHIVE_SHA256 or sha256(ARCHIVE) != ARCHIVE_SHA256):
        raise ValueError("Predictions do not match the authorized BIRD experiment")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", report.get("image_id", "")):
        raise ValueError("Missing immutable native Datus image ID")
    pairs = {(row["task"], row["round"]) for row in report["cases"]}
    tasks = {task for task, _ in pairs}
    if (not tasks or min(tasks) < 2 or len(pairs) != len(report["cases"])
            or pairs != {(task, number) for task in tasks for number in range(1, report["rounds"] + 1)}):
        raise ValueError("Predictions lack the declared held-out cases or rounds")

    runs = ROOT / "workspaces/evaluations"
    runs.mkdir(parents=True, exist_ok=True)
    output = runs / uuid4().hex
    output.mkdir()
    cases, compared = [], []
    with TemporaryDirectory(prefix="bird-score-", dir=runs) as temp, ZipFile(ARCHIVE) as archive:
        bundle = Path(temp)
        payload = bundle / "dbs.zip"
        with archive.open("dev_20240627/dev_databases.zip") as source, payload.open("xb") as target:
            shutil.copyfileobj(source, target)
        question_rows = json.loads(archive.read("dev_20240627/dev.json"))
        gold = {row["question_id"]: row["SQL"] for row in question_rows if row["question_id"] in tasks}
        scoring = bundle / "scoring"
        scoring.mkdir()
        with ZipFile(payload) as databases:
            for task in sorted(tasks):
                public = bundle / str(task)
                prepare_case(archive, databases, task, public)
                guarded_query(public / "case.sqlite", gold[task], scoring / f"{task}.csv", enforce_contract=False)
        for row in report["cases"]:
            task, number = row["task"], row["round"]
            key = f"{task}-{number}"
            folder = (origin / f"round-{number}" / str(task)).resolve()
            if not folder.is_relative_to(origin):
                raise ValueError("Prediction escaped its experiment folder")
            prediction = folder / "prediction.csv"
            trace_ref = None
            trace = folder / "trace.jsonl"
            if (trace.is_file() and trace.resolve().is_relative_to(origin)
                    and (row["status"] != "COMPLETED" or sha256(trace) == row.get("trace_sha256"))):
                trace_ref = f"{key}.jsonl"
                shutil.copyfile(trace, output / trace_ref)
            case = {"task_id": str(task), "round": number, "status": "FAILED", "elapsed_ms": row["elapsed_ms"],
                    "tokens": row.get("tokens"), "tool_calls": row.get("tool_calls"),
                    "error_category": row.get("error_category") or "PREDICTION_MISSING", "trace_ref": trace_ref}
            if (row["status"] == "COMPLETED" and prediction.is_file() and prediction.resolve().is_relative_to(origin)
                    and sha256(prediction) == row.get("prediction_sha256")):
                shutil.copyfile(prediction, scoring / f"{key}.prediction.csv")
                shutil.copyfile(scoring / f"{task}.csv", scoring / f"{key}.gold.csv")
                compared.append(key)
            cases.append(case)
        (scoring / "cases.json").write_text(json.dumps(compared), encoding="utf-8")
        scores = compare(scoring, report["image_id"]) if compared else {}

    for case in cases:
        score = scores.get(f"{case['task_id']}-{case['round']}")
        if score is not None:
            case.update(status="COMPLETED", error_category=None, native_score=score,
                        passed=score["match_rate"] == 1.0, native_report_ref="native_report.json")
    revision = next(line.split()[1] for line in (ROOT / "locks/upstream-commits.txt").read_text().splitlines()
                    if line.startswith("Datus-agent "))
    metadata = {
        "suite": "bird", "experiment_group": report["group"], "model": report["model"],
        "data_sha256": ARCHIVE_SHA256, "evaluator_revision": revision, "agent_revision": revision,
        "budget": {"rounds": report["rounds"], "max_turns": report["max_turns"],
                   "max_output_tokens": report["max_output_tokens"], "image_id": report["image_id"]},
        "returncode": int(not scores), "native_report": "native_report.json",
    }
    (output / "native_report.json").write_text(json.dumps(scores, indent=2), encoding="utf-8")
    (output / "run.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    record(output, metadata, cases)
    print(output)
    return metadata["returncode"]


if __name__ == "__main__":
    raise SystemExit(main())
