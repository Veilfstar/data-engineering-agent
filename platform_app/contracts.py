from typing import Literal

import networkx as nx
from pydantic import BaseModel, Field

RETAIL_REPAIR_MODES = {
    "retail_time_candidate", "retail_duplicate_candidate", "retail_order_status_candidate",
    "retail_integrated_candidate",
}
RETAIL_PREPARE_MODE = "retail_prepare"


class TaskContract(BaseModel):
    key: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    capability: Literal[
        "requirement", "explore", "semantic", "build", "quality", "lineage",
        "lever_model", "retail_catalog", "retail_model", "retail_dbt",
    ]
    goal: str = Field(min_length=1, max_length=4000)
    depends_on: list[str] = Field(default_factory=list)
    outputs: list[str]
    access: Literal["READ", "WORKSPACE_WRITE"] = "READ"
    timeout_seconds: int = Field(default=240, ge=5, le=1800)
    max_retries: int = Field(default=0, ge=0, le=3)


def validate_plan(contracts):
    keys = {contract.key for contract in contracts}
    if len(keys) != len(contracts):
        raise ValueError("Duplicate task keys")
    graph = nx.DiGraph()
    graph.add_nodes_from(keys)
    for contract in contracts:
        for dependency in contract.depends_on:
            if dependency not in keys:
                raise ValueError(f"Unknown dependency {dependency}")
            graph.add_edge(dependency, contract.key)
    if not nx.is_directed_acyclic_graph(graph):
        raise ValueError("Workflow dependencies contain a cycle")
    return graph


def plan(project_id, goal, mode=None):
    requirement = TaskContract(key="requirement", capability="requirement", goal=goal, outputs=["requirement.json"])
    if project_id == "retail" and (mode in RETAIL_REPAIR_MODES or mode == RETAIL_PREPARE_MODE):
        outputs = ["dbt_report.json"]
        if mode == RETAIL_PREPARE_MODE:
            outputs.extend(["retail.duckdb", "dbt_assets.json"])
        return [
            requirement,
            TaskContract(key="catalog", capability="retail_catalog", goal=goal, outputs=["retail_catalog.json"]),
            TaskContract(key="dbt", capability="retail_dbt", goal=goal, depends_on=["requirement", "catalog"],
                         access="WORKSPACE_WRITE", outputs=outputs,
                         timeout_seconds=1800 if mode in {RETAIL_PREPARE_MODE, "retail_integrated_candidate"} else 900),
        ]
    if project_id == "retail":
        return [
            requirement,
            TaskContract(key="catalog", capability="retail_catalog", goal=goal, outputs=["retail_catalog.json"]),
            TaskContract(key="explore", capability="explore", goal=goal, depends_on=["catalog"],
                         outputs=["schema.json", "trace.jsonl", "explore_report.json"]),
            TaskContract(key="semantic", capability="semantic", goal=goal, depends_on=["explore"],
                         outputs=["semantic.json"]),
            TaskContract(key="model", capability="retail_model", goal=goal, depends_on=["requirement", "semantic"],
                         outputs=["model_candidate.sql", "model_report.json", "trace.jsonl"]),
            TaskContract(key="dbt", capability="retail_dbt", goal=goal, depends_on=["requirement", "model"],
                         access="WORKSPACE_WRITE", outputs=["dbt_report.json"],
                         timeout_seconds=1800 if mode == "validated" else 900),
        ]
    design = []
    prerequisites = ["requirement", "explore", "semantic"]
    if mode in {"candidate", "expanded"}:
        design.append(TaskContract(
            key="design", capability="lever_model", goal=goal, depends_on=prerequisites.copy(),
            access="WORKSPACE_WRITE", outputs=["model_candidate.sql", "model_report.json", "trace.jsonl"],
        ))
        prerequisites = ["design"]
    return [
        requirement,
        TaskContract(key="explore", capability="explore", goal=goal,
                     outputs=["schema.json", "trace.jsonl", "explore_report.json"]),
        TaskContract(key="semantic", capability="semantic", goal=goal, depends_on=["explore"], outputs=["semantic.json"]),
        *design,
        TaskContract(key="model", capability="build", goal=goal, depends_on=prerequisites,
                     access="WORKSPACE_WRITE", outputs=["pipeline.sql", "build_report.json"]),
        TaskContract(key="quality", capability="quality", goal=goal, depends_on=["model"], outputs=["quality.json"]),
        TaskContract(key="lineage", capability="lineage", goal=goal, depends_on=["model"], outputs=["lineage.json"]),
    ]
