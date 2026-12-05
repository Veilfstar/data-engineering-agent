"""Export the exact unresolved Retail orders for source-owner reconciliation."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

import duckdb

from platform_app.retail import RETAIL_SOURCE_SHA, pinned_source

SOURCES = {"POS": "RAW_POS.TRANSACTIONS", "SAP": "RAW_SAP.VBAK", "GA": "RAW_GA.ECOM_TRANS"}


def review(database):
    orders = []
    counts = Counter()
    for system, relation in SOURCES.items():
        rows = database.execute(f"""
            SELECT cast(order_id AS VARCHAR), lower(trim(status)), lower(trim(fulfillment_status)),
                   cancelled_at IS NOT NULL, delivered_at IS NOT NULL
            FROM {relation}
            WHERE lower(trim(status))='c'
            ORDER BY 1, 2, 3, 4, 5
        """).fetchall()
        for order_id, status, fulfillment, cancelled, delivered in rows:
            reason = "missing_both_times" if not cancelled and not delivered else "status_mapping_required"
            counts[system, fulfillment, reason] += 1
            orders.append((system, order_id, status, fulfillment, cancelled, delivered, reason))
    return orders, counts


def trace_status_code(database):
    evidence = {}
    for system, relation in SOURCES.items():
        sources = database.execute(f"""
            SELECT _source_system, count(*) FROM {relation}
            WHERE lower(trim(status))='c' GROUP BY 1 ORDER BY 1
        """).fetchall()
        master_statuses = database.execute(f"""
            WITH master AS (
                SELECT order_id, order_number, min(lower(trim(status))) AS master_status
                FROM orders.orders GROUP BY 1,2
                HAVING count(DISTINCT lower(trim(status))) = 1
            )
            SELECT coalesce(master_status, 'unmatched'), count(*)
            FROM {relation} AS raw LEFT JOIN master USING (order_id, order_number)
            WHERE lower(trim(raw.status))='c'
            GROUP BY 1 ORDER BY 1
        """).fetchall()
        evidence[system] = {"raw_relation": relation, "ingestion_sources": dict(sources),
                            "oms_status_by_exact_order_identity": dict(master_statuses)}
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    source = pinned_source()
    with duckdb.connect(str(source), read_only=True, config={"enable_external_access": "false"}) as database:
        orders, counts = review(database)
        provenance = trace_status_code(database)
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "orders.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["source_system", "order_id", "status", "fulfillment_status",
                         "has_cancelled_at", "has_delivered_at", "review_reason"])
        writer.writerows(orders)
    report = {
        "snapshot_sha256": RETAIL_SOURCE_SHA, "status": "BUSINESS_REVIEW_REQUIRED",
        "order_count": len(orders),
        "source_provenance": provenance,
        "groups": [{"source_system": system, "fulfillment_status": fulfillment, "review_reason": reason, "count": count}
                   for (system, fulfillment, reason), count in counts.items()],
    }
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Exported {len(orders)} orders for business review")


if __name__ == "__main__":
    main()
