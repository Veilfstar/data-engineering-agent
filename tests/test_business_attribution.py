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
