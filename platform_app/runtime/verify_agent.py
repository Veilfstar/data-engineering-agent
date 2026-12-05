"""Check the real Datus catalog and run the Lever Explore smoke case."""

import argparse
import asyncio
import json
from dataclasses import asdict
from uuid import uuid4

import httpx

from platform_app import store
from platform_app.free_models import require_datus_free_target
from platform_app.lever import ROOT, WORKSPACE
from platform_app.runtime.agent_client import DatusClient


async def verify(base_url, catalog_only):
    async with httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(120, connect=10)) as client:
        response = await client.get("/api/v1/table/detail", params={"table": "raw.requisition", "datasource": "lever"})
        response.raise_for_status()
        table = response.json()
        if not table.get("success") or not table.get("data", {}).get("table", {}).get("columns"):
            raise RuntimeError("Datus did not return the real Lever requisition table")
        snapshot = await client.get("/openapi.json")
        snapshot.raise_for_status()
        (ROOT / "locks/agent-openapi.json").write_text(
            json.dumps(snapshot.json(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
        )
        WORKSPACE.mkdir(parents=True, exist_ok=True)
        (WORKSPACE / "datus_requisition_catalog.json").write_text(
            json.dumps(table["data"], ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
        )
        if catalog_only:
            print(json.dumps({"catalog": "success", "columns": len(table["data"]["table"]["columns"])}))
            return

        if not store.setting("DASHSCOPE_API_KEY"):
            raise RuntimeError("Configure the Bailian key and recreate the Datus container before running Explore")
        await require_datus_free_target(client)
        trace = WORKSPACE / f"traces/explore-{uuid4().hex}.jsonl"
        result = await DatusClient(client).run(
            "lever-validation",
            "使用只读 SQL 检查 Lever 的 raw.requisition。返回列名和总行数，不读取个人明细。",
            "explore",
            trace,
        )
        print(json.dumps(asdict(result), ensure_ascii=False))
        if result.status != "COMPLETED":
            raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--catalog-only", action="store_true")
    args = parser.parse_args()
    asyncio.run(verify(args.url, args.catalog_only))


if __name__ == "__main__":
    main()
