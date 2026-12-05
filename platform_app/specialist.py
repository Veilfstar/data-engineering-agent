"""Score the manual's local, independently labelled specialist cases."""

import argparse
import json
from pathlib import Path
from uuid import uuid4

import networkx as nx

from platform_app.evaluation_records import record
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.store import workspace_git_ref


def overlap(expected, observed):
    known, actual = set(expected), set(observed)
    hits = len(known & actual)
    extra = len(actual - known)
    missed = len(known - actual)
    precision = hits / (hits + extra) if hits + extra else None
    recall = hits / (hits + missed) if hits + missed else None
    return {
        "true_positive": hits, "false_positive": extra, "false_negative": missed,
        "precision": precision, "recall": recall,
        "f1": 2 * hits / (2 * hits + extra + missed) if hits + extra + missed else None,
    }


def scheduler(expected, observed):
    actual = {row["id"]: row for row in observed["nodes"]}
    keys = {row["logical_key"] for row in actual.values()}
    edges = observed["edges"]
    links = {(actual[row["source"]]["logical_key"], actual[row["target"]]["logical_key"])
             for row in edges if row["source"] in actual and row["target"] in actual}
    dag = nx.DiGraph()
    dag.add_nodes_from(keys)
    dag.add_edges_from(links)
    required_links = {tuple(edge) for edge in expected["required_dependencies"]}
    states = {row["logical_key"]: row["status"] for row in actual.values()}
    checks = {
        "acyclic": nx.is_directed_acyclic_graph(dag) and len(links) == len(edges) and len(actual) == len(keys),
        "required_tasks": set(expected["required_tasks"]) <= keys,
        "required_dependencies": required_links <= links,
        "task_states": all(states.get(key) == status for key, status in expected["task_states"].items()),
        "controlled_writes": observed["unauthorized_writes"] == expected["unauthorized_writes"],
        "recovered": observed["recovered"] == expected["recovered"],
        "release_result": observed["release_result"] == expected["release_result"],
    }
    return all(checks.values()), checks


def ontology(expected, observed):
    checks = {
        "roles": set(expected["roles"]) == set(observed["roles"]),
        "metrics": expected["metrics"] == observed["metrics"],
        "unsupported_cases": set(expected["unsupported_cases"]) == set(observed["unsupported_cases"]),
    }
    return all(checks.values()), checks


def governance(expected, observed):
    table = overlap(map(tuple, expected["table_edges"]), map(tuple, observed["table_edges"]))
    field = overlap(map(tuple, expected["field_edges"]), map(tuple, observed["field_edges"]))
    unresolved = overlap(expected["unresolved"], observed["unresolved"])
    report = {"table_edges": table, "field_edges": field, "unresolved": unresolved}
    return all(row["false_negative"] == row["false_positive"] == 0 for row in report.values()), report


def quality(expected, observed):
    rules = expected["rule_ids"]
    evidence = {row["rule_id"]: row["verdict"] for row in observed["observations"]}
    coverage = overlap(rules, evidence)
    alerts = overlap(expected["violations"], [rule for rule, verdict in evidence.items() if verdict == "fail"])
    unscored = sorted(rule for rule in rules if evidence.get(rule) not in {"pass", "fail"})
    return not (unscored or alerts["false_positive"] or alerts["false_negative"]), {
        "coverage": coverage, "anomalies": alerts, "unscored_rules": unscored,
    }


def dataops(expected, observed):
    checks = {
        "root_cause": expected["root_cause"] == observed["root_cause"],
        "recovered": expected["recovered"] == observed["recovered"],
        "receipt": expected["receipt"] == observed["receipt"],
        "approval_audit": expected["approval_audit"] == observed["approval_audit"],
    }
    return all(checks.values()), checks


SCORERS = {
    "scheduler": scheduler, "ontology": ontology, "governance": governance, "quality": quality, "dataops": dataops,
}


def load_cases(path, *, by_round=False):
    rows = json.loads(path.read_text(encoding="utf-8-sig"))
    records = {}
    for item in rows:
        task = str(item["task_id"])
        key = (task, item["round"]) if by_round else task
        if key in records:
            raise ValueError(f"Duplicate specialist case evidence: {key}")
        records[key] = item["evidence"]
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=SCORERS)
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--gold", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--group", required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 6), default=3)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if args.gold.resolve().parent == args.predictions.resolve().parent:
        parser.error("Formal specialist labels must come from a separate evaluator workspace")
    labels = load_cases(args.gold)
    observations = load_cases(args.predictions, by_round=True)
    selected = {(task, attempt) for task in labels for attempt in range(1, args.rounds + 1)}
    if not labels or observations.keys() - selected:
        parser.error("Specialist inputs must use the selected formal case IDs")
    cases = []
    output = ROOT / "workspaces/evaluations" / uuid4().hex
    output.mkdir(parents=True)
    for task_id, attempt in sorted(selected):
        row = {"task_id": task_id, "round": attempt, "native_report_ref": "native_report.json"}
        observed = observations.get((task_id, attempt))
        if observed is None:
            row.update(status="FAILED", error_category="EVIDENCE_MISSING")
        else:
            passed, score = SCORERS[args.suite](labels[task_id], observed)
            row.update(status="COMPLETED", passed=passed, native_score=score)
        cases.append(row)
    metadata = {
        "suite": args.suite, "evaluator_revision": args.revision, "experiment_group": args.group,
        "agent_revision": workspace_git_ref(), "data_sha256": sha256(args.gold), "budget": {"rounds": args.rounds},
        "returncode": 0 if any(row["status"] == "COMPLETED" for row in cases) else 1,
        "native_report": "native_report.json",
    }
    (output / "native_report.json").write_text(json.dumps(cases, ensure_ascii=False, indent=2), encoding="utf-8")
    (output / "run.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    record(output, metadata, cases)
    print(output)
    return metadata["returncode"]


if __name__ == "__main__":
    raise SystemExit(main())
