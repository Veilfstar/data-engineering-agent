"""Normalize evidence from the existing Lever and dbt quality runners."""

import json
from hashlib import sha256

from psycopg.types.json import Jsonb

from platform_app.lever import MART


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def collect(output, capability, owner):
    if capability == "build":
        report_name = "build_report.json"
        path = output / report_name
        if not path.is_file():
            return None
        report = read_json(path)
        assets = {name.rsplit(".", 1)[-1]: name for name in report["assets"]}
        records = []
        for item in report["quality"]:
            key = item["id"]
            default_asset = "staging.stg_lever__requisition" if key == "requisition_timestamp_parse" else MART
            asset = key.removesuffix(".required_model") if key.endswith(".required_model") else (
                assets.get(key.split(".", 1)[0], default_asset)
            )
            rule = {"asset_id": asset, "owner": owner, "severity": "error",
                    "assertion_sql": item["sql"], "expected": {"violations": 0}, "enabled": True,
                    "source_contract": report["contract_sha256"]}
            records.append((key, rule, "fail" if item["violations"] else "pass", item["violations"], None))
        return report_name, records
    if capability != "retail_dbt" or not (output / "dbt_quality.json").is_file():
        return None
    manifest = read_json(output / "manifest.json")
    results = read_json(output / "run_results.json")
    records = []
    for item in results["results"]:
        key = item["unique_id"]
        node = manifest["nodes"].get(key, {})
        if node.get("resource_type") != "test":
            continue
        config = node.get("config", {})
        meta = config.get("meta") or {}
        model_dependencies = [name for name in node.get("depends_on", {}).get("nodes", []) if name.startswith("model.")]
        source_dependencies = [name for name in node.get("depends_on", {}).get("nodes", [])
                               if name.startswith("source.")]
        # Use the authored definition for versioning. Compiled SQL may contain this run's workspace.
        rule = {
            "asset_id": node.get("attached_node") or (model_dependencies[0] if len(model_dependencies) == 1 else None),
            "type": (node.get("test_metadata") or {}).get("name") or meta.get("platform_rule"),
            "owner": (config.get("meta") or {}).get("owner") or owner,
            "severity": config.get("severity"), "enabled": config.get("enabled", True),
            "source_contract": node.get("original_file_path"),
            "column": node.get("column_name") or meta.get("platform_column"),
            "assertion_sql": node.get("raw_code"),
            "expected": {name: config[name] for name in ("warn_if", "error_if") if name in config},
        }
        if config.get("where"):
            rule["where"] = config["where"]
        if source_dependencies:
            rule["source_dependencies"] = sorted(source_dependencies)
        records.append((key, rule, item["status"], item.get("failures"), item.get("execution_time")))
    return "dbt_quality.json", records


def register(db, row, quality, artifact_id, status, error):
    _, observations = quality
    project, run = row["project_id"], row["attempt"]
    db.execute("""
        INSERT INTO quality_run (id,project_id,report_artifact_id,status,error_code)
        VALUES (%s,%s,%s,%s,%s)
    """, (run, project, artifact_id, status, error))
    definitions, readings = [], []
    for key, definition, verdict, observed, elapsed in sorted(observations, key=lambda item: item[0]):
        version = sha256(json.dumps(definition, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        definitions.append((project, key, version, Jsonb(definition)))
        readings.append((run, project, key, version, verdict, observed, elapsed))
    with db.cursor() as cursor:
        cursor.executemany("""
            INSERT INTO quality_rule VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """, definitions)
        cursor.executemany("""
            INSERT INTO quality_observation VALUES (%s,%s,%s,%s,%s,%s,%s)
        """, readings)
