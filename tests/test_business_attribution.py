from datetime import date
from decimal import Decimal

import duckdb
import pytest

from platform_app import business_attribution as attribution


def test_business_contributions_reconcile_and_preserve_missing_segments(tmp_path, monkeypatch):
    file = tmp_path / "business.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE SCHEMA raw;
            CREATE TABLE raw.requisition(created_at VARCHAR, team VARCHAR);
            INSERT INTO raw.requisition VALUES
            ('2026-01-08','A'), ('2026-02-08','A'), ('2026-02-10','A'),
            ('2026-01-13','B'), ('2026-02-14',NULL), ('unknown','B')""")
    monkeypatch.setattr(attribution, "connect", lambda _: duckdb.connect(str(file), read_only=True))
    options = attribution.project_options("lever")
    assert options["months"] == ["2026-02-01", "2026-01-01"]
    result = attribution.compare("lever", "requisitions", "team", date(2026, 1, 1), date(2026, 2, 1))
    assert (result["baseline"], result["comparison"], result["change"]) == ("2", "3", "1")
    assert sum(Decimal(row["change"]) for row in result["segments"]) == Decimal(result["change"])
    assert {row["segment"]: row["net_share_pct"] for row in result["segments"]} == {
        "A": 100, "B": -100, None: 100,
    }
    with pytest.raises(ValueError, match="无数据"):
        attribution.compare("lever", "requisitions", "team", date(2025, 12, 1), date(2026, 2, 1))


def test_dataset_attribution_with_energy_readings(tmp_path):
    file = tmp_path / "energy.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute('''CREATE TABLE "meter log" ("read date" DATE, zone VARCHAR, demand DECIMAL(38,2));
            INSERT INTO "meter log" VALUES
            ('2026-01-01', 'North', 900000000000000000000000000000.35),
            ('2026-01-31', 'South', 10.20), ('2026-02-01', 'North', 900000000000000000000000000000.65),
            ('2026-02-28', 'South', 9.90), ('2026-02-28', ' ', NULL);''')
    months = (date(2026, 1, 1), date(2026, 2, 1))
    args = (file, "main", "meter log", "read date", "zone", *months)
    energy = attribution.compare_dataset(*args, value_column="demand")
    assert energy["baseline"] == energy["comparison"] == "900000000000000000000000000010.55"
    assert energy["change"] == "0.00"
    assert {item["segment"]: item["change"] for item in energy["segments"]} == {
        "North": "0.30", "South": "-0.30", None: "0.00",
    }
    assert all(item["net_share_pct"] is None for item in energy["segments"])
    assert energy["contributions"] == {
        "positive": {"total": "0.30", "group_count": 1, "top": [{"segment": "North", "change": "0.30", "side_share_pct": 100}]},
        "negative": {"total": "-0.30", "group_count": 1, "top": [{"segment": "South", "change": "-0.30", "side_share_pct": 100}]},
        "unchanged_groups": 1, "offset_pct": 100,
    }
    assert energy["coverage"]["comparison"] == {"rows": 3, "contributing_rows": 2, "excluded_rows": 1,
        "calendar_days": 28, "observed_days": 2, "contributing_days": 2,
        "observed_from": "2026-02-01", "observed_to": "2026-02-28"}
    assert attribution.compare_dataset(*args)["change"] == "1"
    with pytest.raises(ValueError, match="数值列"):
        attribution.compare_dataset(*args, value_column="zone")


def test_dataset_attribution_api_preserves_snapshot_scope(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api, contract_runner

    monkeypatch.setattr(contract_runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(api.store, "setting", lambda _: "attribution-fixture-token")
    client = TestClient(api.app)
    headers = {"Authorization": "Bearer attribution-fixture-token", "X-Workspace-Owner": "logistics"}
    capture = client.post("/v1/contract-runner/snapshot", headers=headers, json={
        "columns": ["shipping_day", "route", "parcels", "scheduled"],
        "rows": [["2026-01-31", "East", 9, 10], ["2026-02-01", "East", 19, 20], ["2026-02-01", None, 3, 5]],
    })
    assert capture.status_code == 201
    request = {"dataset": capture.json()["dataset"], "schema_name": "main", "table": "snapshot",
               "date_column": "shipping_day", "dimension": "route", "value_column": "parcels",
               "baseline": "2026-01-01", "comparison": "2026-02-01"}
    path = "/v1/contract-runner/attribution"
    assert client.post(path, headers=headers | {"X-Workspace-Owner": "other"}, json=request).status_code == 404
    assert client.post(path, headers=headers, json=request | {"date_column": "unknown"}).status_code == 422
    result = client.post(path, headers=headers, json=request)
    assert result.status_code == 200
    assert result.json()["capture"]["mode"] == "sample"
    assert result.json()["change"] == "13"
    assert [row["segment"] for row in result.json()["segments"]] == ["East", None]
    rate = client.post(path, headers=headers, json=request | {"denominator_column": "scheduled"})
    assert rate.status_code == 200
    assert (rate.json()["metric_kind"], rate.json()["change"]) == ("rate", "-2")
    assert rate.json()["input_revision"] != result.json()["input_revision"]
    history = client.post(path, headers=headers, json=request | {
        "denominator_column": "scheduled", "check_history": True,
    })
    assert history.status_code == 200
    assert history.json()["historical_check"]["status"] == "insufficient_history"
    assert history.json()["historical_check"]["period_count"] == 1
    periods_url = path + "/periods"
    params = {key: request[key] for key in ("dataset", "schema_name", "table", "date_column")} | {"period": "week"}
    assert client.get(periods_url, headers=headers | {"X-Workspace-Owner": "other"}, params=params).status_code == 404
    periods = client.get(periods_url, headers=headers, params=params)
    assert periods.status_code == 200
    assert periods.json()["periods"] == [{"start": "2026-01-26", "end": "2026-02-01", "rows": 3,
                                          "observed_from": "2026-01-31", "observed_to": "2026-02-01"}]
    assert client.get(periods_url, headers=headers, params=params | {"period": "day"}).status_code == 422


def test_weighted_rate_attribution_separates_simpsons_paradox(tmp_path):
    file = tmp_path / "support.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE support(day DATE, queue VARCHAR, resolved INTEGER, tickets INTEGER);
            INSERT INTO support VALUES
            ('2026-01-01', 'A', 18, 20), ('2026-01-15', 'B', 16, 80),
            ('2026-02-01', 'A', 64, 80), ('2026-02-11', 'B', 2, 20),
            ('2026-02-12', 'A', NULL, 1000), ('2026-02-12', 'B', 500, NULL);""")
    report = attribution.compare_dataset(file, "main", "support", "day", "queue",
                                          date(2026, 1, 1), date(2026, 2, 1),
                                          value_column="resolved", denominator_column="tickets")
    assert report["metric_kind"] == "rate"
    assert (report["baseline"], report["comparison"], report["change"]) == ("34", "66", "32")
    assert (report["within_pp"], report["mix_pp"]) == ("-10", "42")
    assert report["coverage"]["comparison"] == {"rows": 4, "contributing_rows": 2, "excluded_rows": 2,
        "calendar_days": 28, "observed_days": 3, "contributing_days": 2,
        "observed_from": "2026-02-01", "observed_to": "2026-02-12"}
    assert {item["segment"]: (item["within_pp"], item["mix_pp"], item["change"]) for item in report["segments"]} == {
        "A": ("-5", "51", "46"), "B": ("-5", "-9", "-14"),
    }


def test_weighted_rate_attribution_handles_entering_groups_and_invalid_pairs(tmp_path):
    file = tmp_path / "quality.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE quality(day DATE, site VARCHAR, passed DOUBLE, inspected DOUBLE);
            INSERT INTO quality VALUES ('2026-01-01', 'Existing', 10, 20),
            ('2026-02-01', 'Existing', 10, 20), ('2026-02-01', 'New', 20, 20), ('2026-02-01', 'Zero', 0, 0);""")
    args = (file, "main", "quality", "day", "site", date(2026, 1, 1), date(2026, 2, 1))
    options = {"value_column": "passed", "denominator_column": "inspected"}
    report = attribution.compare_dataset(*args, **options)
    by_site = {item["segment"]: item for item in report["segments"]}
    assert (report["change"], report["within_pp"], report["mix_pp"]) == ("25", "0", "25")
    assert by_site["New"]["baseline"] is None
    assert by_site["New"]["within_pp"] == "0" and by_site["New"]["mix_pp"] == "50"
    assert by_site["Zero"]["comparison"] is None and by_site["Zero"]["change"] == "0"
    with duckdb.connect(str(file)) as db:
        db.execute("INSERT INTO quality VALUES ('2026-02-01', 'Broken', 1, 0)")
    with pytest.raises(ValueError, match="分子 ≤ 分母"):
        attribution.compare_dataset(*args, **options)
    with duckdb.connect(str(file)) as db:
        db.execute("DELETE FROM quality WHERE site = 'Broken'; UPDATE quality SET inspected = 0, passed = 0 WHERE month(day) = 1")
    with pytest.raises(ValueError, match="大于零"):
        attribution.compare_dataset(*args, **options)


def test_calendar_periods_and_counts_match_across_year_boundary(tmp_path):
    file = tmp_path / "cold-chain.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE cold_chain(observed VARCHAR, site VARCHAR, alerts INTEGER);
            INSERT INTO cold_chain VALUES ('2025-12-28','North',100), ('2025-12-29','North',3),
            ('2026-01-04','North',2), ('2026-01-05','North',8), ('2026-01-11','South',1),
            ('2026-02-31','South',99), ('infinity','North',99), (NULL,'South',99);""")
    periods = attribution.dataset_periods(file, "main", "cold_chain", "observed", "week", None)
    assert [(row["start"], row["end"], row["rows"]) for row in periods["periods"]] == [
        ("2026-01-05", "2026-01-11", 2), ("2025-12-29", "2026-01-04", 2), ("2025-12-22", "2025-12-28", 1),
    ]
    dates = ("main", "cold_chain", "observed", "site", date(2025, 12, 29), date(2026, 1, 5))
    report = attribution.compare_dataset(file, *dates, value_column="alerts", period="week")
    assert report["period_kind"] == "week"
    assert report["baseline_period"] == {"start": "2025-12-29", "end": "2026-01-04"}
    assert report["comparison_period"] == {"start": "2026-01-05", "end": "2026-01-11"}
    assert (report["baseline"], report["comparison"], report["change"]) == ("5", "9", "4")
    assert "baseline_month" not in report
    with pytest.raises(ValueError, match="星期一"):
        attribution.compare_dataset(file, *dates[:-1], date(2026, 1, 6), period="week")


def test_calendar_period_pagination_excludes_cursor(tmp_path, monkeypatch):
    monkeypatch.setattr(attribution, "PERIOD_PAGE", 2)
    file = tmp_path / "library.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE library(day DATE, site VARCHAR, loans INTEGER, seats INTEGER);
            INSERT INTO library VALUES ('2025-09-30','Branch',4,10), ('2025-10-01','Branch',5,10),
            ('2025-12-31','Branch',5,10), ('2026-01-01','Branch',8,10), ('2026-04-01','Branch',9,10);""")
    query = (file, "main", "library", "day", "quarter")
    first = attribution.dataset_periods(*query, None)
    assert first["next_before"] == "2026-01-01"
    more = attribution.dataset_periods(*query, date.fromisoformat(first["next_before"]))
    assert [row["start"] for row in more["periods"]] == ["2025-10-01", "2025-07-01"]
    assert more["next_before"] is None
    assert more["periods"][0]["observed_from"] == "2025-10-01"
    assert first["periods"][0]["observed_to"] == "2026-04-01"
    result = attribution.compare_dataset(*query[:-1], "site", date(2025, 10, 1), date(2026, 1, 1),
                                          value_column="loans", denominator_column="seats", period="quarter")
    assert (result["baseline"], result["comparison"], result["change"], result["within_pp"]) == ("50", "80", "30", "30")
    assert result["comparison_period"]["end"] == "2026-03-31"


def test_transit_drilldown_reconciles_with_parent_segment(tmp_path):
    file = tmp_path / "transit.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute('''CREATE TABLE transit(day DATE, "operating area" VARCHAR, route VARCHAR, rides INTEGER);
            INSERT INTO transit VALUES
            ('2026-01-08', ' O''Brien ', 'Tram', 20), ('2026-02-07', 'O''Brien', 'Tram', 35),
            ('2026-02-07', 'O''Brien', 'Bus', 10), ('2026-01-11', 'Other', 'Tram', 200),
            ('2026-02-15', 'Other', 'Tram', 400), ('2026-02-20', NULL, 'Bus', 5),
            ('2026-02-20', '   ', 'Tram', 3);''')
    dates = (date(2026, 1, 1), date(2026, 2, 1))
    base = (file, "main", "transit", "day")
    parent = attribution.compare_dataset(*base, "operating area", *dates, value_column="rides")
    drill = attribution.compare_dataset(*base, "route", *dates, value_column="rides", filters=[("operating area", "O'Brien")])
    group = next(row for row in parent["segments"] if row["segment"] == "O'Brien")
    assert (drill["baseline"], drill["comparison"], drill["change"]) == (group["baseline"], group["comparison"], group["change"])
    assert drill["coverage"]["comparison"]["rows"] == 2
    scoped = attribution.dataset_periods(*base, "month", None, filters=[("operating area", " O'Brien ")])
    assert [window["rows"] for window in scoped["periods"]] == [2, 1]
    blank = attribution.compare_dataset(*base, "route", *dates, value_column="rides", filters=[("operating area", None)])
    assert (blank["baseline"], blank["comparison"], blank["change"]) == ("0", "8", "8")
    assert blank["coverage"]["baseline"] == {"rows": 0, "contributing_rows": 0, "excluded_rows": 0,
        "calendar_days": 31, "observed_days": 0, "contributing_days": 0, "observed_from": None, "observed_to": None}
    bus = attribution.compare_dataset(*base, "route", *dates, value_column="rides",
                                      filters=[("operating area", "O'Brien"), ("route", "Bus")])
    assert bus["comparison"] == "10"
    with pytest.raises(ValueError, match="互不重复"):
        attribution.compare_dataset(*base, "route", *dates, filters=[("route", "Bus"), ("ROUTE", "Tram")])


def test_water_service_scoped_periods_and_rate_api(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api, contract_runner

    monkeypatch.setattr(contract_runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(api.store, "setting", lambda _: "scope-fixture-token")
    client = TestClient(api.app)
    headers = {"Authorization": "Bearer scope-fixture-token", "X-Workspace-Owner": "water-service"}
    snapshot = client.post("/v1/contract-runner/snapshot", headers=headers, json={
        "columns": ["recorded", "network", "district", "passed", "total"],
        "rows": [["2026-01-06", "Urban", "West", 25, 50], ["2026-02-02", "Urban", "West", 40, 50],
                 ["2026-01-06", "Rural", "North", 14, 20], ["2026-03-06", "Rural", "North", 19, 20]],
    })
    assert snapshot.status_code == 201
    scope = {"dataset": snapshot.json()["dataset"], "schema_name": "main", "table": "snapshot", "date_column": "recorded",
             "filters": [{"column": "network", "value": "Urban"}]}
    path = "/v1/contract-runner/attribution"
    options = client.post(path + "/periods", headers=headers, json=scope)
    assert options.status_code == 200
    assert [row["start"] for row in options.json()["periods"]] == ["2026-02-01", "2026-01-01"]
    assert client.post(path + "/periods", headers=headers | {"X-Workspace-Owner": "outside"}, json=scope).status_code == 404
    measured = client.post(path, headers=headers, json=scope | {
        "dimension": "district", "value_column": "passed", "denominator_column": "total",
        "baseline": "2026-01-01", "comparison": "2026-02-01",
    })
    assert measured.status_code == 200
    result = measured.json()
    assert (result["baseline"], result["comparison"], result["change"]) == ("50", "80", "30")
    assert result["filters"] == scope["filters"]
    assert [row["segment"] for row in result["segments"]] == ["West"]


def test_filter_value_search_uses_periods_scope_and_literal_text(tmp_path):
    file = tmp_path / "maintenance.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute('''CREATE TABLE maintenance(day VARCHAR, grid VARCHAR, "fault code" VARCHAR);
            INSERT INTO maintenance VALUES
            ('2026-01-01', 'North', ' 00%L '), ('2026-01-03', 'North', '00%L'),
            ('2026-02-01', 'North', '00%L'), ('2026-02-01', 'North', '00XL'),
            ('2026-02-02', 'North', ' '), ('2026-02-02', 'North', NULL),
            ('2026-02-03', 'South', '00%L'), ('2026-03-01', 'North', '00%L'),
            ('bad-date', 'North', '00%L'), ('infinity', 'North', '00%L');''')
    args = (file, "main", "maintenance", "day", "fault code", "month")
    filters = [("grid", "North")]
    first, second = date(2026, 1, 1), date(2026, 2, 1)
    query = {"baseline": first, "comparison": second, "filters": filters}
    values = attribution.dataset_filter_values(*args, **query)
    assert values == {"values": [
        {"value": "00%L", "rows": 3, "baseline_rows": 2, "comparison_rows": 1},
        {"value": None, "rows": 2, "baseline_rows": 0, "comparison_rows": 2},
        {"value": "00XL", "rows": 1, "baseline_rows": 0, "comparison_rows": 1},
    ], "truncated": False}
    assert attribution.dataset_filter_values(*args, **query, search=" %l ")["values"] == values["values"][:1]
    assert attribution.dataset_filter_values(*args, filters=filters, search="00%L")["values"] == [
        {"value": "00%L", "rows": 4, "baseline_rows": None, "comparison_rows": None},
    ]
    with pytest.raises(ValueError, match="同时选择"):
        attribution.dataset_filter_values(*args, baseline=first)


def test_filter_values_api_scopes_results_and_limits_suggestions(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from platform_app import api, contract_runner

    monkeypatch.setattr(contract_runner, "DATASET_DIRECTORY", tmp_path)
    monkeypatch.setattr(api.store, "setting", lambda _: "filter-values-fixture-token")
    client = TestClient(api.app)
    headers = {"Authorization": "Bearer filter-values-fixture-token", "X-Workspace-Owner": "waste-service"}
    registered = client.post("/v1/contract-runner/snapshot", headers=headers, json={
        "columns": ["day", "district", "route"],
        "rows": [["2026-01-05", "Urban", f"route-{index:02d}"] for index in range(34)]
        + [["2026-01-05", "Rural", "outside"]],
    })
    assert registered.status_code == 201
    request = {"dataset": registered.json()["dataset"], "schema_name": "main", "table": "snapshot", "date_column": "day",
               "field": "route", "filters": [{"column": "district", "value": "Urban"}]}
    path = "/v1/contract-runner/attribution/filter-values"
    assert client.post(path, headers=headers | {"X-Workspace-Owner": "outside"}, json=request).status_code == 404
    response = client.post(path, headers=headers, json=request)
    assert response.status_code == 200
    assert response.json()["truncated"] is True and len(response.json()["values"]) == 30
    assert response.json()["values"][-1]["value"] == "route-29"
    matched = client.post(path, headers=headers, json=request | {"search": "33"})
    assert matched.json() == {"values": [{"value": "route-33", "rows": 1, "baseline_rows": None,
                                        "comparison_rows": None}], "truncated": False}
    assert client.post(path, headers=headers, json=request | {"field": "unknown"}).status_code == 422


def test_manufacturing_contributions_preserve_weak_side_and_same_direction_shares(tmp_path):
    file = tmp_path / "factory.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE factory(day DATE, line VARCHAR, output BIGINT);
            INSERT INTO factory SELECT DATE '2026-01-05', 'Line ' || i, 100 FROM range(1, 9) AS ids(i);
            INSERT INTO factory SELECT DATE '2026-02-05', 'Line ' || i, 100 + i FROM range(1, 8) AS ids(i);
            INSERT INTO factory VALUES ('2026-02-05', 'Line 8', 97);""")
    result = attribution.compare_dataset(file, "main", "factory", "day", "line", date(2026, 1, 1), date(2026, 2, 1),
                                         value_column="output")
    breakdown = result["contributions"]
    assert result["change"] == "25"
    assert breakdown["positive"]["total"] == "28" and breakdown["negative"]["total"] == "-3"
    assert breakdown["positive"]["group_count"] == 7
    assert [row["segment"] for row in breakdown["positive"]["top"]] == [f"Line {i}" for i in range(7, 2, -1)]
    assert breakdown["negative"]["top"] == [{"segment": "Line 8", "change": "-3", "side_share_pct": 100}]
    assert breakdown["offset_pct"] == pytest.approx(300 / 28)
    assert sum(row["side_share_pct"] for row in result["segments"] if row["direction"] == "positive") == pytest.approx(100)


def test_telecom_weighted_rate_retains_drivers_when_net_is_zero(tmp_path):
    file = tmp_path / "telecom.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE telecom(day DATE, carrier VARCHAR, completed INTEGER, attempted INTEGER);
            INSERT INTO telecom VALUES ('2026-01-05', 'North', 50, 100), ('2026-01-05', 'South', 50, 100),
            ('2026-02-05', 'North', 60, 100), ('2026-02-05', 'South', 40, 100);""")
    result = attribution.compare_dataset(file, "main", "telecom", "day", "carrier", date(2026, 1, 1), date(2026, 2, 1),
                                         value_column="completed", denominator_column="attempted")
    assert (result["baseline"], result["comparison"], result["change"]) == ("50", "50", "0")
    assert result["contributions"]["offset_pct"] == 100
    assert result["contributions"]["positive"]["total"] == "5"
    assert result["contributions"]["negative"]["total"] == "-5"
    assert [(row["direction"], row["net_share_pct"], row["side_share_pct"]) for row in result["segments"]] == [
        ("positive", None, 100), ("negative", None, 100),
    ]


def test_attribution_coverage_deduplicates_dates_within_the_applied_scope(tmp_path):
    file = tmp_path / "air-quality.duckdb"
    with duckdb.connect(str(file)) as db:
        db.execute("""CREATE TABLE readings(day DATE, basin VARCHAR, station VARCHAR, reading INTEGER);
            INSERT INTO readings VALUES
            ('2026-01-05', 'Valley', 'North', 8), ('2026-01-05', 'Valley', 'South', 11),
            ('2026-01-08', 'Valley', 'South', NULL), ('2026-01-11', 'Coast', 'West', 50),
            ('2026-01-12', 'Valley', 'North', 12), ('2026-01-18', 'Valley', 'South', 10);""")
    report = attribution.compare_dataset(file, "main", "readings", "day", "station", date(2026, 1, 5), date(2026, 1, 12),
                                         value_column="reading", period="week", filters=[("basin", "Valley")])
    assert report["coverage"]["baseline"] == {"rows": 3, "contributing_rows": 2, "excluded_rows": 1,
        "calendar_days": 7, "observed_days": 2, "contributing_days": 1,
        "observed_from": "2026-01-05", "observed_to": "2026-01-08"}
    assert report["coverage"]["comparison"]["contributing_days"] == 2
    assert report["change"] == "3"
def test_dimension_scan_explains_logistics_changes(tmp_path):
    database = tmp_path / "dispatch.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
            CREATE TABLE dispatch(day DATE, depot TEXT, carrier TEXT, parcels INTEGER);
            INSERT INTO dispatch VALUES ('2025-01-01', 'north', 'road', 30), ('2025-01-01', 'south', 'air', 10),
                                        ('2025-02-01', 'north', 'road', 10), ('2025-02-01', 'south', 'air', 20);
        """)
    report = attribution.compare_dataset(
        database, "main", "dispatch", "day", "depot",
        date(2025, 1, 1), date(2025, 2, 1), value_column="parcels", discover_dimensions=True,
    )
    assert report["dimension_scan"]["results"] == [{
        "dimension": "carrier", "segments": 2,
        "leading_segments": [{"segment": "road", "change": "-20"}, {"segment": "air", "change": "10"}],
    }]


def test_history_flags_energy_spike_and_suppresses_low_coverage(tmp_path):
    database = tmp_path / "energy-history.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("CREATE TABLE meter(day DATE, site TEXT, usage INTEGER)")
        readings = [(date(2025, month, day), "campus", amount)
                    for month, amount in enumerate([8, 10, 9, 11, 11, 10, 45], 1) for day in (1, 2)]
        db.executemany("INSERT INTO meter VALUES (?, ?, ?)", readings)
    options = {"value_column": "usage", "check_history": True}
    report = attribution.compare_dataset(
        database, "main", "meter", "day", "site", date(2025, 6, 1), date(2025, 7, 1), **options
    )
    history = report["historical_check"]
    assert history["status"] == "unusual" and history["direction"] == "up"
    assert history["method"] == "modified_z_score" and history["period_count"] == 6
    with duckdb.connect(str(database)) as db:
        db.execute("DELETE FROM meter WHERE day='2025-07-02'")
    reduced = attribution.compare_dataset(
        database, "main", "meter", "day", "site", date(2025, 6, 1), date(2025, 7, 1), **options
    )
    assert reduced["historical_check"]["status"] == "lower_coverage"
