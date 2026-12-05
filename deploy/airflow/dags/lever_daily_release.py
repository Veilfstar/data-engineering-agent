"""Run the active approved Lever deployment each day on a separate DuckDB copy."""

import os
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from platform_app.lever_release import DAILY_DAG_ID

RELEASES = Path("/platform/releases/lever")
ACTIVE = RELEASES / "active"


def run_output(release_id):
    from uuid import UUID

    logical_date = get_current_context()["logical_date"].strftime("%Y%m%dT%H%M%S%z")
    return Path("/opt/airflow/data/production") / UUID(release_id).hex / logical_date


@dag(
    dag_id=DAILY_DAG_ID,
    schedule="0 3 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=pendulum.timezone("Asia/Shanghai")),
    catchup=False,
    max_active_runs=1,
    tags=["lever"],
)
def lever_daily_release():
    @task
    def select_release():
        active = ACTIVE.read_text(encoding="ascii").strip()
        requested = (get_current_context()["dag_run"].conf or {}).get("release_id")
        if requested is not None and requested != active:
            raise RuntimeError("The requested approved deployment is no longer active")
        return active

    @task
    def build_approved(release_id: str):
        from platform_app.lever_release import execute_release

        return execute_release(RELEASES, release_id, run_output(release_id))

    @task
    def serve(build: dict):
        import psycopg

        from platform_app.serving import projection, publish_lever

        if ACTIVE.read_text(encoding="ascii").strip() != build["release_id"]:
            raise RuntimeError("The active deployment changed during this run")
        output = run_output(build["release_id"])
        rows = projection(output / "lever.duckdb", output / "quality_report.json", release=True)
        context = get_current_context()
        with psycopg.connect(host="serving", dbname="serving", user="serving",
                             password=os.environ["SERVING_DB_PASSWORD"], connect_timeout=10) as db:
            written = publish_lever(db, rows, release_id=build["release_id"],
                                   run_id=context["run_id"], logical_date=context["logical_date"])
        return {"release_id": build["release_id"], "rows": len(rows), "written": written}

    serve(build_approved(select_release()))


if ACTIVE.is_file():
    lever_daily_release()
