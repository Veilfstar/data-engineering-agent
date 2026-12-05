"""Exercise Dosi against the validated candidate marts without publishing them."""

import json
from pathlib import Path

import dosi_engine


project = Path(__file__).resolve().parent
engine = dosi_engine.Engine(
    model_path=str(project / "candidate_semantics/requisitions.yaml"),
    connections={"candidate": {
        "type": "duckdb", "uri": "duckdb:////candidate/lever_workbench.duckdb",
        "read_only": True, "default": True,
    }},
)
metrics = ["requisition_count", "requisition_posting_links", "requisition_offer_links"]
cases = {}
for case, dimensions in (("overall", []), ("by_status", ["status"])):
    cases[case] = engine.execute({
        "metrics": metrics,
        "group_by": [{"field": f"requisition_summary.{name}"} for name in dimensions],
    }, connection="candidate")
if cases["overall"]["rows"][0]["requisition_count"] != 146:
    raise RuntimeError("Candidate Dosi did not return the validated requisition count")
print(json.dumps({"cases": cases}, ensure_ascii=False))
