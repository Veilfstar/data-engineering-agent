"""Compare two frozen first-pass reports using locally verified evidence."""

import argparse
import json
from pathlib import Path
from uuid import UUID

from evaluation.run_primary import summarize
from platform_app.lever import ROOT


def slots(report):
    if (report.get("first_pass") is not True or report.get("scope") != "frozen-first-attempt"
            or report.get("skipped_passed") or not report.get("sample_sha256")):
        raise ValueError("A frozen first-pass sample report is required")
    requests = report["requests"]
    keys = [(row["spec"]["task"], row["spec"]["group"]) for row in requests]
    if not keys or len(set(keys)) != len(keys) or any(
        row["spec"]["rounds"] != 1 or len(row["result_ids"]) > 1 or row["spec"]["model"] != report["model"]
        for row in requests
    ):
        raise ValueError("Expected unique slots with one attempt each")
    return tuple(keys)


def verified_cases(report):
    requests = [{**row, "result_ids": [UUID(str(value)) for value in row["result_ids"]]}
                for row in report["requests"]]
    cases = summarize(requests, report["harness_sha256"])["cases"]
    for case in cases:
        if type(case.get("passed")) is not bool:
            continue
        path = ROOT / "workspaces/evaluations" / case["result_id"].hex / "run.json"
        budget = json.loads(path.read_text(encoding="utf-8"))["budget"]
        case["runtime"] = (budget["base_image"], budget["datus_image_id"])
    return {(case["task_id"], case["group"]): case for case in cases}


def compare(baseline, candidate, *, read_cases=verified_cases):
    expected = slots(baseline)
    identity = ("sample_sha256", "model", "provider", "plan_sha256", "acceptance_sha256")
    if slots(candidate) != expected or any(baseline[key] != candidate[key] for key in identity):
        raise ValueError("Use the same task slots, frozen sample, model, provider and acceptance plan")
    first, second = read_cases(baseline), read_cases(candidate)
    graded = []
    token_pairs = []
    repair_pairs = []
    unpaired = []
    for slot in expected:
        before, after = first.get(slot, {}), second.get(slot, {})
        if before.get("runtime") != after.get("runtime") and before.get("runtime") and after.get("runtime"):
            unpaired.append({"task": slot[0], "group": slot[1], "reason": "RUNTIME_IMAGE_MISMATCH"})
            continue
        if type(before.get("passed")) is not bool or type(after.get("passed")) is not bool:
            unpaired.append({"task": slot[0], "group": slot[1], "baseline": before.get("error_category"),
                             "candidate": after.get("error_category")})
            continue
        graded.append((before["passed"], after["passed"]))
        if all(type(case.get("tokens")) is int for case in (before, after)):
            token_pairs.append((before["tokens"], after["tokens"]))
        if all(type(case.get("validation_repair_attempted")) is bool for case in (before, after)):
            repair_pairs.append((before["validation_repair_attempted"], after["validation_repair_attempted"]))

    def totals(pairs):
        return {"pairs": len(pairs), "baseline": sum(a for a, _ in pairs) if pairs else None,
                "candidate": sum(b for _, b in pairs) if pairs else None,
                "delta_candidate_minus_baseline": sum(b - a for a, b in pairs) if pairs else None}

    return {"kind": "paired_first_pass_comparison", "sample_sha256": baseline["sample_sha256"],
            "baseline_harness": baseline["harness_sha256"], "candidate_harness": candidate["harness_sha256"],
            "scheduled": len(expected), "full_sample_graded": len(graded) == len(expected),
            "first_pass": totals(graded), "tokens_in_paired_graded_slots": totals(token_pairs),
            "validation_continuations_in_paired_graded_slots": totals(repair_pairs), "unpaired": unpaired}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    try:
        reports = [json.loads(path.read_text(encoding="utf-8")) for path in (args.baseline, args.candidate)]
        print(json.dumps(compare(*reports), indent=2))
    except (OSError, ValueError, TypeError, KeyError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
