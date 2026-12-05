"""Manually scheduled validation on a separate copy of the Lever source."""

from datetime import datetime, timezone
from pathlib import Path

from airflow.decorators import dag, task


@dag(
    dag_id="lever_candidate_validation",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["lever", "dev-validation"],
)
def lever_candidate_validation():
    @task
    def validate():
        from platform_app.lever import ROOT, build_warehouse

        workspace = Path("/opt/airflow/data/candidate")
        report = build_warehouse(
            workspace / "lever.duckdb",
            workspace / "requisition_report.json",
            proposal=ROOT / "projects/recruitment/corrections.proposed.json",
        )
        if report["status"] != "PASSED" or report["release_eligible"]:
            raise RuntimeError("Candidate warehouse failed validation or is incorrectly marked publishable")
        return {"rows": report["row_count"], "quality_checks": len(report["quality"])}

    validate()


lever_candidate_validation()
