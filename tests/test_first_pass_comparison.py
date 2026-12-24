import pytest

from evaluation.compare_first_pass import compare


def test_comparison_ignores_unpaired_scores_and_missing_usage():
    tasks = ("alpha", "beta", "gamma")
    report = {"first_pass": True, "scope": "frozen-first-attempt", "sample_sha256": "sample",
              "acceptance_sha256": "acceptance", "plan_sha256": "plan", "provider": "p", "model": "m",
              "requests": [{"spec": {"task": task, "group": "full", "rounds": 1, "model": "m"},
                            "result_ids": []} for task in tasks]}
    baseline = {**report, "harness_sha256": "baseline"}
    candidate = {**report, "harness_sha256": "candidate"}
    before = [{"passed": False, "tokens": 200, "validation_repair_attempted": True},
              {"passed": True, "validation_repair_attempted": False}, {"passed": None}]
    after = [{"passed": True, "tokens": 150, "validation_repair_attempted": False},
             {"passed": True, "tokens": 140, "validation_repair_attempted": False}, {"passed": True}]
    def cases(attempt):
        rows = before if attempt is baseline else after
        return dict(zip(((task, "full") for task in tasks), rows, strict=True))

    result = compare(baseline, candidate, read_cases=cases)
    assert result["first_pass"] == {"pairs": 2, "baseline": 1, "candidate": 2, "delta_candidate_minus_baseline": 1}
    assert result["tokens_in_paired_graded_slots"]["delta_candidate_minus_baseline"] == -50
    assert not result["full_sample_graded"] and result["unpaired"][0]["task"] == "gamma"
    with pytest.raises(ValueError, match="same task slots"):
        compare(baseline, {**candidate, "sample_sha256": "other"}, read_cases=cases)
