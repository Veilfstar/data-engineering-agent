"""Run the pinned Retail dbt development slice in an isolated Airflow workspace."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import mkdtemp

from airflow.decorators import dag, task


def candidate_validation(name, *, integrated=False):
    @dag(
        dag_id=name,
        schedule=None,
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        tags=["retail", "dev-validation"],
    )
    def validation_dag():
        validate()

    @task(execution_timeout=timedelta(minutes=15))
    def validate():
        from airflow.operators.python import get_current_context
        from platform_app.retail import replay_warehouse_projection, run_dbt

        projection = (get_current_context()["dag_run"].conf or {}).get("projection")
        if projection is not None and integrated:
            raise ValueError("A development projection cannot be replayed as a full project run")

        root = Path("/opt/airflow/data/retail-candidates")
        root.mkdir(parents=True, exist_ok=True)
        output = Path(mkdtemp(prefix="run-", dir=root))
        cache_root = os.environ.get("DBT_PACKAGES_FROM")
        cache = Path(cache_root) if cache_root else None
        packages = cache if cache is not None and (cache / "package-lock.yml").is_file() else None
        if projection is not None:
            result = replay_warehouse_projection(output, 300, projection, workspace_root=root, packages_from=packages)
        else:
            result = run_dbt(output, timeout=650 if integrated else 300, workspace_root=root,
                             packages_from=packages, integrated_candidate=integrated)
        if result is None:
            raise RuntimeError(f"Retail dbt candidate failed. See {output / 'dbt.log'}")
        (output / "dbt_report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        if integrated:
            if error := result["release_gate_error"]:
                raise RuntimeError(f"Retail quality gate {error}. See {output / 'dbt_quality.json'}")
            return {"report": str(output / "dbt_report.json"), "statuses": result["native_statuses"]}
        summary = {"asset": result["asset"], "rows": result["rows"], "report": str(output / "dbt_report.json")}
        if projection is not None:
            summary["projection_artifact"] = result["scheduled_projection_artifact"]
            summary["projection_sql_sha256"] = result["candidate_projection"]["sql_sha256"]
        return summary

    return validation_dag()


retail_candidate_validation = candidate_validation("retail_candidate_validation")
retail_integrated_candidate_validation = candidate_validation("retail_integrated_candidate_validation", integrated=True)
