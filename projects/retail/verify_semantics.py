"""Verify the Retail semantic model using native Dosi and the pinned read-only source."""

import json
from hashlib import file_digest, sha256
from pathlib import Path

import dosi_engine
import duckdb


def main():
    subject = Path(__file__).resolve().parent / "subject"
    database = "/retail-source/retail.duckdb"
    engine = dosi_engine.Engine(
        model_path=str(subject / "semantic_models/retail/warehouses.yaml"),
        ontology_path=str(subject / "ontology/retail.ontology.yaml"),
        mapping_path=str(subject / "ontology/retail.mapping.yaml"),
        connections={"retail": {
            "type": "duckdb", "uri": f"duckdb:///{database}", "read_only": True, "default": True,
        }},
    )
    total = engine.execute({"metrics": ["source_warehouse_count"], "group_by": []}, connection="retail")
    by_type = engine.execute(
        {"metrics": ["source_warehouse_count"], "group_by": [{"field": "warehouses.warehouse_type"}]},
        connection="retail",
    )
    with duckdb.connect(database, read_only=True, config={"enable_external_access": "false"}) as connection:
        expected = connection.execute("""
            SELECT trim(warehouse_type), count(warehouse_id)
            FROM RAW_WMS.WAREHOUSES GROUP BY 1
        """).fetchall()
    observed = {row["warehouse_type"]: row["source_warehouse_count"] for row in by_type["rows"]}
    if observed != dict(expected) or total["rows"] != [{"source_warehouse_count": 5}]:
        raise RuntimeError("Retail Dosi results do not match the pinned Warehouse snapshot")
    versions = {path.relative_to(subject).as_posix(): sha256(path.read_bytes()).hexdigest()
                for path in sorted(subject.rglob("*.yaml"))}
    with Path(database).open("rb") as source:
        source_sha256 = file_digest(source, "sha256").hexdigest()
    print(json.dumps({"datasource": "retail", "subject_sha256": versions, "source_sha256": source_sha256,
                      "total": total["rows"], "by_type": by_type["rows"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
