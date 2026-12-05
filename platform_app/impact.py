"""Find semantic model and job dependencies of verified lineage results."""

import yaml
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

from platform_app.lever import MART, ROOT, project_directory
from platform_app.lever_release import DAILY_DAG_ID


def metric_dependencies(path):
    for model in yaml.safe_load(path.read_text(encoding="utf-8"))["semantic_model"]:
        datasets = {d["name"]: d for d in model.get("datasets", [])}
        for metric in model.get("metrics", []):
            refs = set()
            for dialect in metric["expression"]["dialects"]:
                try:
                    expression = parse_one(dialect["expression"], read="duckdb")
                except SqlglotError:
                    continue
                for column in expression.find_all(exp.Column):
                    dataset = datasets.get(column.table)
                    if dataset is None:
                        continue
                    field = next((f for f in dataset["fields"] if f["name"] == column.name), None)
                    if field is None:
                        continue
                    for rule in field.get("expression", {}).get("dialects", []):
                        try:
                            parsed = parse_one(rule["expression"], read="duckdb")
                        except SqlglotError:
                            continue
                        refs.update((dataset["source"].casefold(), leaf.name.casefold()) for leaf in parsed.find_all(exp.Column))
            if refs:
                yield model["name"], metric["name"], refs


def related(project, asset, column, downstream, *, relations=None):
    field_results = column is not None
    impacted = {(asset.casefold(), column.casefold() if field_results else None)}
    for node in downstream:
        name, field = node.rsplit(".", 1) if field_results else (node, None)
        relation = relations.get(name) if relations is not None else name
        if relation:
            impacted.add((relation.casefold(), field.casefold() if field else None))
    subject = project_directory(project, root=ROOT)
    files = sorted((subject / "subject/semantic_models" / project).glob("*.yaml"))
    if project == "lever":
        files.extend(sorted((subject / "candidate_semantics").glob("*.yaml")))
    metrics = [
        {"model": model, "metric": metric, "inputs": sorted(f"{table}.{field}" for table, field in refs)}
        for path in files for model, metric, refs in metric_dependencies(path)
        if any((table, field if field_results else None) in impacted for table, field in refs)
    ]
    tables = {name for name, _ in impacted}
    jobs = []
    if project == "lever" and tables & {MART, "raw.requisition"}:
        jobs = ["lever_candidate_validation", DAILY_DAG_ID]
    if project == "retail" and tables & {"raw_wms.warehouses", "main.stg_wms__warehouses",
                                        "main.platform_warehouse_projection"}:
        jobs = ["retail_candidate_validation"]
    actions = []
    if downstream:
        actions.append("在隔离副本重建受影响模型并复跑对应规则。")
    if metrics:
        actions.append("复核受影响指标的计算字段，并与当前语义版本的结果对账。")
    if jobs:
        actions.append("在候选调度中复跑关联作业，保留新旧版本的执行证据。")
    return {"impacted_metrics": metrics, "related_jobs": jobs, "repair_steps": actions}
