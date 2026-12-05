"""Validate the free Datus model against three source counts using real tool results."""

import asyncio
import json
from uuid import uuid4

import httpx

from platform_app import store
from platform_app.free_models import require_datus_free_target
from platform_app.lever import WORKSPACE
from platform_app.runtime.agent_client import DatusClient, observed_count


async def run():
    if not store.setting("DASHSCOPE_API_KEY"):
        raise RuntimeError("Bailian API key is required")
    cases = [
        ("raw.requisition", 200),
        ("raw.requisition_posting", 300),
        ("raw.requisition_offer", 1000),
    ]
    results = []
    async with httpx.AsyncClient(
        base_url=store.setting("DATUS_URL", "http://127.0.0.1:8000"),
        timeout=httpx.Timeout(60, connect=5),
    ) as client:
        for table, expected in cases:
            model = await require_datus_free_target(client)
            trace = WORKSPACE / "traces" / f"free-case-{uuid4().hex}.jsonl"
            result = await DatusClient(client).run(
                "lever-free-validation", f"请只读执行 SELECT COUNT(*) AS total_rows FROM {table}，返回真实结果。",
                "explore", trace,
            )
            actual = observed_count(trace, table)
            events = (json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines())
            usage = next((event["payload"].get("total_tokens") for event in events if event["kind"] == "end"), None)
            report = {
                "model": model, "table": table, "expected": expected, "actual": actual,
                "passed": result.status == "COMPLETED" and actual == expected,
                "status": result.status, "error_code": result.error_code,
                "trace": trace.name, "elapsed_ms": result.elapsed_ms, "total_tokens": usage,
            }
            print(json.dumps(report, ensure_ascii=False), flush=True)
            results.append(report)
            if result.status != "COMPLETED":
                break
    (WORKSPACE / "datus_free_cases.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    return len(results) == len(cases) and all(result["passed"] for result in results)


if __name__ == "__main__":
    raise SystemExit(not asyncio.run(run()))
