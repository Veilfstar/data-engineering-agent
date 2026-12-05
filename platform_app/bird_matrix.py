"""Compare paired BIRD or Harbor baseline and ablation runs."""

import argparse
import json
from collections import Counter
from pathlib import Path
from statistics import mean, median
from uuid import UUID

from platform_app import store
from platform_app.bird_prediction import GROUPS
from platform_app.evaluation_records import pass_statistics
from platform_app.runtime.acceptance import require_integration_acceptance


def summary(cases):
    result = pass_statistics(cases)
    result["statuses"] = dict(Counter(row["status"] for row in cases))
    result["errors"] = dict(Counter(row["error_category"] for row in cases if row["error_category"]))
    for key in ("elapsed_ms", "tokens", "tool_calls"):
        values = [row[key] for row in cases if row[key] is not None]
        result[key] = {"observed": len(values), "mean": mean(values) if values else None,
                       "median": median(values) if values else None}
    return result


def paired_groups(runs, *, suite="bird"):
    output = {}
    experiment = None
    pairs = None
    for run, cases in runs:
        group = run["experiment_group"]
        if run["suite_id"] != suite or group not in GROUPS or group in output:
            raise ValueError("Select one run from the same suite per experiment group")
        fingerprint = {key: run[key] for key in ("suite_revision", "agent_revision", "model", "data_sha256", "budget")}
        case_keys = {(case["task_id"], case["round"]) for case in cases}
        image = "image_id" if suite == "bird" else "base_image"
        if not case_keys or image not in run["budget"]:
            raise ValueError("Run does not carry a frozen image and case grid")
        if experiment is None:
            experiment, pairs = fingerprint, case_keys
        elif fingerprint != experiment or case_keys != pairs:
            raise ValueError("Experiment groups must share the model, snapshot, budget, image and case grid")
        output[group] = {"run_id": str(run["id"]), **summary(cases)}
    if output.keys() != GROUPS.keys():
        raise ValueError("Select the native baseline, full platform and four ablations")
    return {"suite": suite, "experiment": experiment, "groups": output}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--suite", choices=("bird", "harbor"), default="bird")
    parser.add_argument("--run", type=UUID, nargs=6, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    with store.connect() as db:
        bundles = []
        for run_id in args.run:
            run = db.execute("SELECT * FROM evaluation_run WHERE id=%s", (run_id,)).fetchone()
            if run is None:
                parser.error(f"Unknown evaluation run {run_id}")
            cases = db.execute("SELECT * FROM evaluation_case_result WHERE run_id=%s", (run_id,)).fetchall()
            bundles.append((run, cases))
    report = paired_groups(bundles, suite=args.suite)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
    print(args.output)


if __name__ == "__main__":
    main()
