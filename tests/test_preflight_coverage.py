import json

from evaluation import harbor_preflight
from platform_app.lever import sha256


def test_reference_coverage_rejects_changed_evidence(tmp_path, monkeypatch):
    tasks = tmp_path / "tasks"
    (tasks / "one" / "tests").mkdir(parents=True)
    (tasks / "one" / "tests/t.sh").write_text("locked verifier", encoding="utf-8")
    root = tmp_path / "out"
    run = root / "run"
    run.mkdir(parents=True)
    native = run / "result.json"
    native.write_text("fixture", encoding="utf-8")
    log = run / "verifier/test-stdout.txt"
    log.parent.mkdir()
    log.write_text("Test results: 6 passed, 0 skipped, 0 failed\n", encoding="utf-8")
    case = {"task_id": "one", "passed": True, "native_report_ref": native.name}
    monkeypatch.setattr(harbor_preflight, "harbor_cases", lambda *_: [case])
    report = {"kind": "offline-oracle-preflight", "model_calls": 0, "sample_sha256": "sample",
              "evidence_sha256": {native.name: sha256(native), "verifier/test-stdout.txt": sha256(log)}, "cases": [case],
              "verifier_locks": {"one": harbor_preflight.verifier_snapshot(tasks / "one")}}
    (run / "preflight.json").write_text(json.dumps(report), encoding="utf-8")
    sample = {"cases": [{"task": "one", "category": "analysis"}, {"task": "two", "category": "engineering"}]}
    coverage = harbor_preflight.coverage(sample, "sample", tasks, root)
    assert coverage["latest_status_counts"] == {
        "reference_passed": 1, "not_run": 1,
    }
    assert coverage["verified_check_totals"] == {"passed": 6, "skipped": 0, "failed": 0}
    assert coverage["tasks_with_check_counts"] == 1
    native.write_text("changed", encoding="utf-8")
    assert harbor_preflight.coverage(sample, "sample", tasks, root)["latest_status_counts"] == {
        "evidence_unavailable": 1, "not_run": 1,
    }


def test_unknown_or_ambiguous_check_summary_is_not_estimated(tmp_path):
    log = tmp_path / "score.txt"
    log.write_text("Test results: 3 passed, 0 skipped, 0 failed\n"
                   "Test results: 9 passed, 0 skipped, 1 failed\n", encoding="utf-8")
    assert harbor_preflight.verifier_check_counts(log) is None
