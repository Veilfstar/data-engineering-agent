from concurrent.futures import ThreadPoolExecutor

import duckdb
import pytest
from fastapi.testclient import TestClient

from platform_app import api, contract_runner, workspace_jobs


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setattr(api.store, "setting", lambda _: "local-test")
    monkeypatch.setattr(contract_runner, "DEFAULT_KNOWLEDGE", tmp_path / "patterns.sqlite3")
    monkeypatch.setattr(contract_runner, "DATASET_DIRECTORY", tmp_path)
    with duckdb.connect(str(tmp_path / "power.duckdb")) as db:
        db.execute("CREATE TABLE generation(day DATE PRIMARY KEY, station TEXT, kwh INTEGER)")
        db.executemany("INSERT INTO generation VALUES (?, 'wind', ?)",
                       [(f"2025-{i:02}-01", 100 if i < 7 else 20) for i in range(1, 8)])
    return TestClient(api.app, headers={"Authorization": "Bearer local-test", "X-Workspace-Owner": "station"})


URL = "/v1/contract-runner/projects"
ACTION = "/v1/contract-runner/project-action"


def build(workspace):
    spec = {"project": "wind power", "task": {"dataset": "power.duckdb", "candidate": "SELECT 1",
            "contract": {"schema_name": "main", "table": "generation", "grain": ["day"],
                         "fields": {"day": {"source": "day"}, "kwh": {"source": "kwh"}}}}}
    response = workspace.post(URL, json=spec)
    assert response.status_code == 202, response.text
    assert workspace.post(URL, json=spec).json() == response.json()
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(workspace_jobs.process_one, [api.execute_project_job] * 2)) == [False, True]
    return response.json()["id"]


def test_project_approval_and_workspace_boundary(workspace):
    identifier = build(workspace)
    assert workspace.get(URL).json()[0]["state"] == "review"
    request = {"id": identifier, "action": "publish", "reason": "checked"}
    assert workspace.post(ACTION, json=request, headers={"X-Workspace-Owner": "other"}).status_code == 404
    published = workspace.post(ACTION, json=request).json()
    assert published["state"] == "published"
    assert published["report"]["checks"]["rows"] == 7
    assert published["report"]["repair"]["verified"]
    publication = published["report"]["publication"]
    name = publication["dataset"]
    assert publication["rows"] == 7
    assert name in workspace.get("/v1/contract-runner/datasets").json()["datasets"]
    other = {"X-Workspace-Owner": "other"}
    assert name not in workspace.get("/v1/contract-runner/datasets", headers=other).json()["datasets"]
    assert workspace.get("/v1/contract-runner/catalog", params={"dataset": name}, headers=other).status_code == 404
    source = contract_runner.DATASET_DIRECTORY / name
    assert contract_runner.file_sha256(source) == publication["sha256"]
    with contract_runner.open_database(source) as db:
        assert db.execute("SELECT sum(kwh) FROM result").fetchone() == (620,)
    assert workspace.post(ACTION, json=request).status_code == 409


def test_changed_source_requires_new_approval(workspace, tmp_path):
    identifier = build(workspace)
    with duckdb.connect(str(tmp_path / "power.duckdb")) as db:
        db.execute("UPDATE generation SET kwh=50")
    request = {"id": identifier, "action": "publish", "reason": "checked"}
    assert workspace.post(ACTION, json=request).status_code == 409
    assert workspace.post(ACTION, json=request | {"action": "reject"}).json()["state"] == "rejected"
    assert not list(tmp_path.glob("release-*.duckdb"))


def test_published_dataset_rechecks_integrity_after_local_change(workspace, tmp_path, monkeypatch):
    from platform_app import workspace_publication

    identifier = build(workspace)
    response = workspace.post(ACTION, json={"id": identifier, "action": "publish", "reason": "checked"})
    assert response.status_code == 200
    name = response.json()["report"]["publication"]["dataset"]
    path = tmp_path / name
    reads = []
    file_sha256 = contract_runner.file_sha256

    def count_reads(file):
        reads.append(file)
        return file_sha256(file)

    monkeypatch.setattr(contract_runner, "file_sha256", count_reads)
    workspace_publication.verified_digest.cache_clear()
    catalog_url = "/v1/contract-runner/catalog"
    params = {"dataset": name}
    assert workspace.get(catalog_url, params=params).status_code == 200
    assert workspace.get(catalog_url, params=params).status_code == 200
    assert reads == [path]

    wal = path.with_name(path.name + ".wal")
    wal.touch()
    assert workspace.get(catalog_url, params=params).status_code == 409
    wal.unlink()
    with duckdb.connect(str(path)) as db:
        db.execute("UPDATE result SET kwh = 1")

    assert workspace.get(catalog_url, params=params).status_code == 409
    assert reads == [path, path]
    assert workspace.get(catalog_url, params=params, headers={"X-Workspace-Owner": "other"}).status_code == 404
    rerun = workspace.post("/v1/contract-runner/run", json={
        "dataset": name, "contract": {"schema_name": "main", "table": "result", "fields": {"kwh": {"source": "kwh"}}},
    })
    assert rerun.status_code == 409


def test_publish_cross_database_reconciliation(workspace, tmp_path):
    with duckdb.connect(str(tmp_path / "meter.duckdb")) as db:
        db.execute("CREATE TABLE meter(day DATE, kwh INTEGER); INSERT INTO meter VALUES ('2025-01-01', 100)")
    spec = {"project": "meter audit", "task": {"dataset": "power.duckdb", "right_dataset": "meter.duckdb",
            "contract": {"task": "reconciliation",
                         "left": {"schema_name": "main", "table": "generation"},
                         "right": {"schema_name": "main", "table": "meter"},
                         "keys": [{"left": "day", "right": "day"}],
                         "comparisons": {"usage": {"left": "kwh", "right": "kwh"}},
                         "max_left_only": 6}}}
    queued = workspace.post(URL, json=spec)
    assert queued.status_code == 202, queued.text
    assert workspace_jobs.process_one(api.execute_project_job)
    result = workspace.post(ACTION, json={"id": queued.json()["id"], "action": "publish", "reason": "Verified"})
    assert result.status_code == 200, result.text
    publication = result.json()["report"]["publication"]
    with contract_runner.open_database(tmp_path / publication["dataset"]) as db:
        assert db.execute("SELECT status, count(*) FROM result GROUP BY status ORDER BY status").fetchall() == [
            ("LEFT_ONLY", 6), ("MATCHED", 1)]


def test_schedule_uses_latest_period_and_reports_alert(workspace):
    task = {"dataset": "power.duckdb", "schema_name": "main", "table": "generation",
            "date_column": "day", "dimension": "station", "value_column": "kwh",
            "baseline": "2025-01-01", "comparison": "2025-02-01"}
    identifier = workspace.post(URL, json={"project": "wind", "task": task}).json()["id"]
    assert workspace_jobs.process_one(api.execute_project_job)
    assert not workspace_jobs.process_one(api.execute_project_job)
    alert = workspace.get(URL).json()[0]
    assert alert["status"] == "unusual" and alert["period"] == "2025-07-01"
    stopped = workspace.post(ACTION, json={"id": identifier, "action": "stop", "reason": "end"})
    assert stopped.json()["state"] == "stopped"
    assert workspace.post(ACTION, json={"id": identifier, "action": "check_now"}).status_code == 409


def test_monitor_incidents_deduplicate_and_preserve_resolution(workspace, monkeypatch):
    clock = 10_000
    monkeypatch.setattr(workspace_jobs, "time", lambda: clock)
    task = {"dataset": "power.duckdb", "schema_name": "main", "table": "generation",
            "date_column": "day", "dimension": "station", "value_column": "kwh",
            "baseline": "2025-01-01", "comparison": "2025-02-01"}
    identifier = workspace.post(URL, json={"project": "wind", "task": task}).json()["id"]

    def report(status):
        return lambda *_: {"status": status, "comparison": "2025-07-01"}

    def detail():
        return workspace.post(ACTION, json={"id": identifier, "action": "detail"}).json()

    assert workspace_jobs.process_one(api.execute_project_job)
    incident = detail()["incidents"][0]
    assert incident["kind"] == "metric_anomaly"
    assert workspace.get(URL).json()[0]["unacknowledged"] == 1
    ack = {"id": identifier, "action": "acknowledge", "incident": incident["id"], "reason": "Reviewing output"}
    assert workspace.post(ACTION, json=ack, headers={"X-Workspace-Owner": "other"}).status_code == 404
    assert workspace.post(ACTION, json=ack).json()["incidents"][0]["acknowledged"] == clock

    assert workspace.post(ACTION, json={"id": identifier, "action": "check_now"},
                          headers={"X-Workspace-Owner": "other"}).status_code == 404
    assert workspace.post(ACTION, json={"id": identifier, "action": "check_now"}).status_code == 200
    assert workspace_jobs.process_one(api.execute_project_job)
    assert [item["id"] for item in detail()["incidents"]] == [incident["id"]]
    assert workspace.get(URL).json()[0]["unacknowledged"] == 0

    clock += 3600
    assert workspace_jobs.process_one(report("timeout"))
    assert workspace.get(URL).json()[0]["due"] == clock + 60
    assert not workspace_jobs.process_one(report("within_history"))
    clock += 60
    assert workspace_jobs.process_one(report("timeout"))
    assert workspace.get(URL).json()[0]["due"] == clock + 120
    assert len(detail()["incidents"]) == 2

    clock += 120
    assert workspace_jobs.process_one(report("lower_coverage"))
    incidents = {item["kind"]: item for item in detail()["incidents"]}
    assert incidents["monitor_error"]["resolved"] == clock
    assert incidents["metric_anomaly"]["resolved"] is None
    clock += 3600
    assert workspace_jobs.process_one(report("within_history"))
    incidents = {item["kind"]: item for item in detail()["incidents"]}
    assert incidents["metric_anomaly"]["resolved"] == clock
    assert incidents["metric_anomaly"]["note"] == "Reviewing output"
