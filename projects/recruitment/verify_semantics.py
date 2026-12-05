"""Run Dosi model and ontology checks inside the Datus container."""

import json
from hashlib import file_digest, sha256
from pathlib import Path

import dosi_engine

SUBJECT = Path(__file__).resolve().parent / "subject"
engine = dosi_engine.Engine(
    model_path=str(SUBJECT / "semantic_models/lever/requisition.yaml"),
    ontology_path=str(SUBJECT / "ontology/lever.ontology.yaml"),
    mapping_path=str(SUBJECT / "ontology/lever.mapping.yaml"),
    connections={"lever": {
        "type": "duckdb",
        "uri": "duckdb:////warehouse/lever_agent.duckdb",
        "read_only": True,
        "default": True,
    }},
)

paths = engine.paths("Requisition", "RecruitingUser")
roles = {role for path in paths["paths"] for role in path["roles"]}
if roles != {"creator", "owner", "hiring_manager"}:
    raise RuntimeError(f"Unexpected ontology roles: {roles}")

cases = {}
for case, group_by in (("total", []), ("by_status", [{"field": "requisitions.status"}])):
    cases[case] = engine.execute(
        {"metrics": ["source_requisition_count"], "group_by": group_by},
        connection="lever",
    )
if cases["total"]["rows"] != [{"source_requisition_count": 200}]:
    raise RuntimeError("Dosi did not return the pinned source snapshot count")
versions = {path.relative_to(SUBJECT).as_posix(): sha256(path.read_bytes()).hexdigest()
            for path in sorted(SUBJECT.rglob("*.yaml"))}
with Path("/warehouse/lever_agent.duckdb").open("rb") as source:
    source_sha256 = file_digest(source, "sha256").hexdigest()
print(json.dumps({"datasource": "lever", "subject_sha256": versions, "source_sha256": source_sha256,
                  "paths": paths, "cases": cases}, ensure_ascii=False))
