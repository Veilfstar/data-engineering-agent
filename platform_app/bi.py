"""Load the validated Lever candidate projection into Superset preview."""

import argparse
import json
from urllib.parse import quote

import psycopg
from platform_app import store
from platform_app.lever import WORKSPACE
from platform_app.serving import load_lever, projection

DASHBOARD_SLUGS = {False: "lever-validation-preview", True: "lever-requisitions"}


def superset_url():
    port = int(store.setting("SUPERSET_PORT", "28088"))
    return f"http://127.0.0.1:{port}"


def serving_connection():
    return psycopg.connect(
        host="127.0.0.1", port=int(store.setting("SERVING_DB_PORT", "25440")),
        dbname="serving", user="serving", password=store.setting("SERVING_DB_PASSWORD"), connect_timeout=8,
    )


def preview():
    candidate = WORKSPACE / "candidate"
    rows = projection(candidate / "lever_workbench.duckdb", candidate / "requisition_report.json", release=False)
    with serving_connection() as db:
        load_lever(db, rows, release=False)
    return dashboard_for(len(rows), published=False)


def approved_dashboard(release_id=None):
    with serving_connection() as db:
        if release_id is not None:
            db.execute("SELECT pg_advisory_xact_lock_shared(638403694)")
            if db.execute("SELECT to_regclass('published.lever_receipt')").fetchone()[0] is None:
                raise ValueError("当前版本需要先成功运行 Airflow 并写入 Serving")
            receipt = db.execute("""
                SELECT release_id,row_count FROM published.lever_receipt WHERE singleton
            """).fetchone()
            if receipt is None or receipt[0] != release_id.hex:
                raise ValueError("Serving 仍未收到当前已启用版本")
        count = db.execute("SELECT count(*) FROM published.lever_requisitions").fetchone()[0]
        if release_id is not None and count != receipt[1]:
            raise ValueError("Serving 当前行数与已发布回执不一致")
    return dashboard_for(count, published=True)


def dashboard_for(row_count, *, published):
    from datus_superset_plugin.client import SupersetClient
    from datus_superset_plugin.config import Settings

    schema = "published" if published else "validation_preview"
    slug = DASHBOARD_SLUGS[published]
    title = "Lever 招聘需求" if published else "Lever 候选招聘需求"
    password = store.setting("SERVING_DB_PASSWORD")
    client = SupersetClient(Settings.from_profile({
        "api_base_url": superset_url(),
        "username": "dataagent", "password": store.setting("SUPERSET_ADMIN_PASSWORD"),
    }))
    try:
        databases = client.request("GET", "/api/v1/database/")["result"]
        database = next((item["id"] for item in databases if item["database_name"] == "Lever Validation"), None)
        if database is None:
            database = client.request("POST", "/api/v1/database/", json_body={
                "database_name": "Lever Validation",
                "sqlalchemy_uri": f"postgresql+psycopg2://serving:{quote(password, safe='')}@serving:5432/serving",
                "allow_dml": False,
            })["id"]
        datasets = client.request("GET", "/api/v1/dataset/")["result"]
        dataset = next((item["id"] for item in datasets
                        if item["table_name"] == "lever_requisitions" and item["schema"] == schema), None)
        if dataset is None:
            dataset = client.request("POST", "/api/v1/dataset/", json_body={
                "database": database, "schema": schema, "table_name": "lever_requisitions",
            })["id"]
        columns = ["requisition_code", "team", "status", "posting_links", "offer_links"]
        query = {
            "datasource": {"id": dataset, "type": "table"},
            "queries": [{"columns": columns, "row_limit": 200}],
            "result_format": "json", "result_type": "full",
        }
        rows_from_superset = client.request("POST", "/api/v1/chart/data", json_body=query)["result"][0]["data"]
        if len(rows_from_superset) != min(200, row_count):
            raise ValueError("Superset returned an unexpected serving row count")
        chart = next((item["id"] for item in client.request("GET", "/api/v1/chart/")["result"]
                      if item["slice_name"] == title), None)
        if chart is None:
            chart = client.request("POST", "/api/v1/chart/", json_body={
                "slice_name": title, "viz_type": "table", "datasource_id": dataset, "datasource_type": "table",
                "params": json.dumps({
                    "viz_type": "table", "datasource": f"{dataset}__table", "query_mode": "raw",
                    "all_columns": columns, "row_limit": 200,
                }),
                "query_context": json.dumps(query),
            })["id"]
        dashboard = next((item["id"] for item in client.request("GET", "/api/v1/dashboard/")["result"]
                          if item.get("slug") == slug), None)
        if dashboard is None:
            layout = {
                "DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": ["ROW-lever"]},
                "ROW-lever": {
                    "id": "ROW-lever", "type": "ROW", "children": ["CHART-lever"],
                    "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
                },
                "CHART-lever": {
                    "id": "CHART-lever", "type": "CHART", "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", "ROW-lever"],
                    "meta": {"chartId": chart, "width": 12, "height": 68, "sliceName": title},
                },
            }
            dashboard = client.request("POST", "/api/v1/dashboard/", json_body={
                "dashboard_title": title, "slug": slug, "published": published,
                "position_json": json.dumps(layout),
            })["id"]
        client.request("PUT", f"/api/v1/chart/{chart}", json_body={"dashboards": [dashboard]})
        return {"rows": row_count, "superset_dataset_id": dataset, "superset_chart_id": chart,
                "superset_dashboard_id": dashboard, "mode": schema}
    finally:
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published", action="store_true", help="Connect a dashboard to the approved serving table")
    args = parser.parse_args()
    print(json.dumps(approved_dashboard() if args.published else preview()))
