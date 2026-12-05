import asyncio
import json

import httpx

from platform_app.metrics import query


def test_native_duckdb_metrics_accepts_literal_output():
    def upstream(request):
        data = json.loads(request.content)
        if request.url.path.endswith("/preview"):
            assert data["dimensions"] == ["warehouses.warehouse_type"]
            return httpx.Response(200, json={"success": True, "data": {
                "sql": "SELECT warehouse_type,count(*) AS source_warehouse_count "
                       "FROM raw_wms.warehouses GROUP BY warehouse_type",
            }})
        assert data["datasource"] == "retail"
        return httpx.Response(200, json={"success": True, "data": {
            "row_count": 1, "sql_return": "[{'warehouse_type': None, 'source_warehouse_count': 5}]",
            "execute_task_id": "fixture",
        }})

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=httpx.MockTransport(upstream)) as client:
            return await query(client, "retail", True)

    assert asyncio.run(run())["rows"] == [{"warehouse_type": None, "source_warehouse_count": 5}]
