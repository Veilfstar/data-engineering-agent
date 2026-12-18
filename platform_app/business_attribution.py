"""Explain month-to-month changes in additive business metrics by segment."""

from datetime import date
from decimal import Decimal

import duckdb

from platform_app.lever import SOURCE, SOURCE_HASH, sha256
from platform_app.retail import pinned_source


PROJECTS = {
    "lever": {
        "name": "招聘", "table": "raw.requisition", "date": "created_at",
        "metrics": {"requisitions": ("新增招聘需求记录数", "1", "true", "条", "按创建日期计数，每条源记录计一次。")},
        "dimensions": {"team": ("团队", "team"), "location": ("地点", "location"), "status": ("当前状态", "status")},
    },
    "retail": {
        "name": "零售", "table": "orders.orders", "date": "ordered_at",
        "metrics": {
            "orders": ("订单数", "1", "true", "单", "按订单日期计数，纳入源表中的订单状态。"),
            "gross_usd": ("美元订单总额", "grand_total", "currency_code = 'USD'", "USD",
                          "汇总 USD 订单的 GRAND_TOTAL，包含源表中的订单状态。"),
        },
        "dimensions": {"source": ("订单来源", "order_source"), "channel": ("归因渠道", "attribution_channel"),
                       "status": ("当前订单状态", "status")},
    },
}


def connect(project):
    if project == "lever":
        if sha256(SOURCE) != SOURCE_HASH:
            raise OSError("招聘源快照摘要不匹配")
        source = SOURCE
    else:
        try:
            source = pinned_source()
        except ValueError as exc:
            raise OSError("零售源快照不可用") from exc
    return duckdb.connect(str(source), read_only=True, config={"enable_external_access": "false"})


def project_options(project):
    spec = PROJECTS[project]
    with connect(project) as db:
        months = db.execute(f"""
            SELECT CAST(date_trunc('month', try_cast({spec['date']} AS DATE)) AS DATE) AS month
            FROM {spec['table']}
            GROUP BY month HAVING month IS NOT NULL ORDER BY month DESC
        """).fetchall()
    return {
        "months": [value.isoformat() for value, in months],
        "metrics": [{"id": key, "label": metric[0], "unit": metric[3], "definition": metric[4]}
                    for key, metric in spec["metrics"].items()],
        "dimensions": [{"id": key, "label": dimension[0]} for key, dimension in spec["dimensions"].items()],
    }


def compare(project, metric_id, dimension_id, baseline: date, comparison: date):
    spec = PROJECTS[project]
    if metric_id not in spec["metrics"] or dimension_id not in spec["dimensions"]:
        raise ValueError("该业务域没有所选指标或分组维度")
    if baseline.day != 1 or comparison.day != 1 or baseline >= comparison:
        raise ValueError("请选择两个不同的月份，基期须早于对比期")
    metric_label, value_sql, scope, unit, definition = spec["metrics"][metric_id]
    dimension_label, dimension = spec["dimensions"][dimension_id]
    with connect(project) as db:
        rows = db.execute(f"""
            WITH input AS (
                SELECT date_trunc('month', try_cast({spec['date']} AS DATE)) AS month,
                       nullif(trim(cast({dimension} AS VARCHAR)), '') AS segment,
                       {value_sql} AS value
                FROM {spec['table']} WHERE {scope}
            )
            SELECT segment, coalesce(sum(value) FILTER (WHERE month=?), 0) AS baseline,
                   coalesce(sum(value) FILTER (WHERE month=?), 0) AS comparison,
                   count(*) FILTER (WHERE month=?) AS baseline_rows,
                   count(*) FILTER (WHERE month=?) AS comparison_rows
            FROM input WHERE month IN (?, ?) GROUP BY segment
        """, [baseline, comparison, baseline, comparison, baseline, comparison]).fetchall()
    if not sum(row[3] for row in rows) or not sum(row[4] for row in rows):
        raise ValueError("至少一个月份在所选指标口径下无数据")
    before = sum(row[1] for row in rows)
    after = sum(row[2] for row in rows)
    difference = after - before

    def percent(numerator, denominator):
        return float(Decimal(numerator) * 100 / Decimal(denominator)) if denominator else None

    segments = [{"segment": name, "baseline": str(first), "comparison": str(second),
                 "change": str(second - first), "net_share_pct": percent(second - first, difference)}
                for name, first, second, _, _ in rows]
    segments.sort(key=lambda row: (-abs(Decimal(row["change"])), row["segment"] or ""))
    return {
        "project": project, "metric": metric_label, "dimension": dimension_label, "unit": unit,
        "definition": definition, "source": spec["table"],
        "baseline_month": baseline.isoformat(), "comparison_month": comparison.isoformat(),
        "baseline": str(before), "comparison": str(after), "change": str(difference),
        "growth_pct": percent(difference, before), "segments": segments,
    }
