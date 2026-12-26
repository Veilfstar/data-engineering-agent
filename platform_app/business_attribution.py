"""Explain changes in additive metrics and weighted rates across calendar periods."""

from calendar import monthrange
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from math import isfinite
from statistics import median
from threading import Timer
from time import monotonic

import duckdb

from platform_app import contract_runner as runner
from platform_app.lever import SOURCE, SOURCE_HASH, sha256
from platform_app.retail import pinned_source

PERIODS = {"week": "week", "month": "month", "quarter": "quarter"}
PERIOD_PAGE = 120
FILTER_VALUE_LIMIT = 30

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
        months = list_periods(db, spec["table"], spec["date"], "month")
    return {
        "months": [period["start"] for period in months["periods"]],
        "metrics": [{"id": key, "label": metric[0], "unit": metric[3], "definition": metric[4]}
                    for key, metric in spec["metrics"].items()],
        "dimensions": [{"id": key, "label": dimension[0]} for key, dimension in spec["dimensions"].items()],
    }


def compare(project, metric_id, dimension_id, baseline: date, comparison: date):
    spec = PROJECTS[project]
    if metric_id not in spec["metrics"] or dimension_id not in spec["dimensions"]:
        raise ValueError("该业务域没有所选指标或分组维度")
    validate_periods(baseline, comparison, "month")
    metric_label, value_sql, scope, unit, definition = spec["metrics"][metric_id]
    dimension_label, dimension = spec["dimensions"][dimension_id]
    with connect(project) as db:
        rows = aggregate(db, spec["table"], spec["date"], dimension, value_sql, baseline, comparison, scope=scope)
    return {
        "project": project, "metric": metric_label, "dimension": dimension_label, "unit": unit,
        "definition": definition, "source": spec["table"],
        "baseline_month": baseline.isoformat(), "comparison_month": comparison.isoformat(),
    } | summarize(rows)


def period_window(start, period):
    if period not in PERIODS:
        raise ValueError("请选择周、月或季度")
    if period == "week":
        if start.weekday() != 0:
            raise ValueError("周的起始日须为星期一")
        end = date.fromordinal(min(start.toordinal() + 6, date.max.toordinal()))
    else:
        step = 1 if period == "month" else 3
        if start.day != 1 or (start.month - 1) % step:
            raise ValueError("请选择月初或自然季度的首日")
        end_month = start.month + step - 1
        end = date(start.year, end_month, monthrange(start.year, end_month)[1])
    return {"start": start.isoformat(), "end": end.isoformat()}


def validate_periods(baseline, comparison, period):
    if baseline >= comparison:
        raise ValueError("基期须早于对比期")
    return {"period_kind": period, "baseline_period": period_window(baseline, period),
            "comparison_period": period_window(comparison, period)}


def period_sql(date_expr, period):
    try:
        grain = PERIODS[period]
    except KeyError as exc:
        raise ValueError("请选择周、月或季度") from exc
    return f"CAST(date_trunc('{grain}', try_cast({date_expr} AS DATE)) AS DATE)"


def segment_sql(expression):
    return f"nullif(trim(cast({expression} AS VARCHAR)), '')"


def is_dimension(kind):
    return kind in {"VARCHAR", "BOOLEAN", "UUID"} or bool(runner.NUMERIC.fullmatch(kind))


def scope_sql(columns, filters):
    clauses, values, scoped, selected = [], [], [], set()
    for column, value in filters:
        key = column.lower()
        if key in selected or not is_dimension(columns.get(key, "")):
            raise ValueError("范围筛选需要选择互不重复的可分组字段")
        selected.add(key)
        normalized = (value.strip(" ") or None) if value is not None else None
        clauses.append(f"{segment_sql(runner.identifier(column))} IS NOT DISTINCT FROM ?")
        values.append(normalized)
        scoped.append({"column": column, "value": normalized})
    return " AND ".join(clauses) or "true", values, scoped


def list_periods(db, relation, date_expr, period, *, before=None, page_size=None, scope="true", scope_params=()):
    size = f"LIMIT {page_size + 1}" if page_size is not None else ""
    rows = db.execute(f"""
        WITH dates AS (
            SELECT try_cast({date_expr} AS DATE) AS observed FROM {relation} WHERE {scope}
        ), buckets AS (
            SELECT {period_sql('observed', period)} AS bucket, observed FROM dates
            WHERE observed BETWEEN DATE '0001-01-01' AND DATE '9999-12-31'
        )
        SELECT bucket, count(*), min(observed), max(observed) FROM buckets
        WHERE (?::DATE IS NULL OR bucket < ?) GROUP BY bucket ORDER BY bucket DESC {size}
    """, [*scope_params, before, before]).fetchall()
    periods = [period_window(start, period) | {
        "rows": count, "observed_from": first.isoformat(), "observed_to": last.isoformat(),
    } for start, count, first, last in rows[:page_size]]
    return {"periods": periods, "next_before": periods[-1]["start"] if page_size and len(rows) > page_size else None}


def validate_date_column(columns, date_column):
    if columns.get(date_column.lower()) not in runner.CALENDAR_TYPES | runner.INSTANT_TYPES | {"VARCHAR"}:
        raise ValueError("请选择日期、时间戳或可转换为日期的文本列")


def dataset_periods(database, schema, table, date_column, period, before, *, filters=()):
    with runner.open_database(database) as db:
        columns = runner.relation_columns(db, schema, table)
        validate_date_column(columns, date_column)
        scope, params, _ = scope_sql(columns, filters)
        relation = f"{runner.identifier(schema)}.{runner.identifier(table)}"
        return list_periods(db, relation, runner.identifier(date_column), period, before=before, page_size=PERIOD_PAGE,
                            scope=scope, scope_params=params)


def dataset_filter_values(database, schema, table, date_column, field, period, *,
                          baseline=None, comparison=None, filters=(), search=""):
    if (baseline is None) != (comparison is None):
        raise ValueError("请同时选择基期和对比期")
    selected_periods = baseline is not None
    if selected_periods:
        validate_periods(baseline, comparison, period)
    search = search.strip(" ")
    with runner.open_database(database) as db:
        columns = runner.relation_columns(db, schema, table)
        validate_date_column(columns, date_column)
        if not is_dimension(columns.get(field.lower(), "")):
            raise ValueError("请选择可分组的筛选字段")
        scope, params, _ = scope_sql(columns, filters)
        relation = f"{runner.identifier(schema)}.{runner.identifier(table)}"
        date_field, value_field = runner.identifier(date_column), runner.identifier(field)
        rows = db.execute(f"""
            WITH candidates AS (
                SELECT {period_sql('observed', period)} AS bucket, value
                FROM (
                    SELECT try_cast({date_field} AS DATE) AS observed, {segment_sql(value_field)} AS value
                    FROM {relation} WHERE {scope}
                ) AS source
                WHERE observed BETWEEN DATE '0001-01-01' AND DATE '9999-12-31'
            )
            SELECT value, count(*) AS total,
                   count(*) FILTER (WHERE bucket=?) AS baseline_rows,
                   count(*) FILTER (WHERE bucket=?) AS comparison_rows
            FROM candidates
            WHERE (NOT ? OR bucket IN (?, ?))
              AND (value IS NULL OR length(value) <= 512)
              AND (? = '' OR contains(lower(value), lower(?)))
            GROUP BY value ORDER BY total DESC, value ASC NULLS LAST LIMIT {FILTER_VALUE_LIMIT + 1}
        """, [*params, baseline, comparison, selected_periods, baseline, comparison, search, search]).fetchall()
    return {
        "values": [{"value": value, "rows": count, "baseline_rows": first if selected_periods else None,
                    "comparison_rows": second if selected_periods else None}
                   for value, count, first, second in rows[:FILTER_VALUE_LIMIT]],
        "truncated": len(rows) > FILTER_VALUE_LIMIT,
    }


def coverage_columns(valid):
    return f""", list(DISTINCT observed) FILTER (WHERE bucket=?),
                list(DISTINCT observed) FILTER (WHERE bucket=?),
                list(DISTINCT observed) FILTER (WHERE bucket=? AND {valid}),
                list(DISTINCT observed) FILTER (WHERE bucket=? AND {valid})"""


def aggregate(db, relation, date_expr, dimension, value_sql, baseline, comparison, *,
              period="month", scope="true", scope_params=(), limit=None, include_coverage=False):
    boundary = f"LIMIT {limit + 1}" if limit is not None else ""
    dates = f", try_cast({date_expr} AS DATE) AS observed" if include_coverage else ""
    coverage = coverage_columns("value IS NOT NULL") if include_coverage else ""
    return db.execute(f"""
            WITH input AS (
                SELECT {period_sql(date_expr, period)} AS bucket,
                       {segment_sql(dimension)} AS segment,
                       {value_sql} AS value {dates}
                FROM {relation} WHERE {scope}
            )
            SELECT segment, coalesce(sum(value) FILTER (WHERE bucket=?), 0) AS baseline,
                   coalesce(sum(value) FILTER (WHERE bucket=?), 0) AS comparison,
                   count(*) FILTER (WHERE bucket=?) AS baseline_rows,
                   count(*) FILTER (WHERE bucket=?) AS comparison_rows,
                   count(value) FILTER (WHERE bucket=?) AS baseline_values,
                   count(value) FILTER (WHERE bucket=?) AS comparison_values {coverage}
            FROM input WHERE bucket IN (?, ?) GROUP BY segment {boundary}
        """, [*scope_params, *([baseline, comparison] * (6 if include_coverage else 4))]).fetchall()


def aggregate_rate(db, relation, date_expr, dimension, numerator, denominator, baseline, comparison, *,
                   period="month", scope="true", scope_params=()):
    return db.execute(f"""
        WITH input AS (
            SELECT {period_sql(date_expr, period)} AS bucket,
                   {segment_sql(dimension)} AS segment,
                   {numerator} AS n, {denominator} AS d, try_cast({date_expr} AS DATE) AS observed
            FROM {relation} WHERE {scope}
        ), pairs AS (
            SELECT *, n IS NOT NULL AND d IS NOT NULL AS paired
            FROM input WHERE bucket IN (?, ?)
        )
        SELECT segment,
               coalesce(sum(n) FILTER (WHERE paired AND bucket=?), 0),
               coalesce(sum(n) FILTER (WHERE paired AND bucket=?), 0),
               count(*) FILTER (WHERE bucket=?), count(*) FILTER (WHERE bucket=?),
               count(*) FILTER (WHERE paired AND bucket=?), count(*) FILTER (WHERE paired AND bucket=?),
               coalesce(sum(d) FILTER (WHERE paired AND bucket=?), 0),
               coalesce(sum(d) FILTER (WHERE paired AND bucket=?), 0),
               count(*) FILTER (WHERE paired AND (n < 0 OR d < n OR
                   NOT isfinite(cast(n AS DOUBLE)) OR NOT isfinite(cast(d AS DOUBLE)))) {coverage_columns('paired')}
        FROM pairs GROUP BY segment LIMIT 1001
    """, [*scope_params, *([baseline, comparison] * 7)]).fetchall()


def rate_text(value):
    if value is None:
        return None
    with localcontext() as arithmetic:
        magnitude = int((value.numerator.bit_length() - value.denominator.bit_length()) * 0.30103)
        arithmetic.prec = max(48, magnitude + 18)
        rounded = (Decimal(value.numerator) / Decimal(value.denominator)).quantize(Decimal("1e-12"))
        return format(rounded.normalize(), "f") if rounded else "0"


def percent(value, base):
    if not base:
        return None
    try:
        result = float(value * 100 / base)
    except OverflowError:
        return None
    return result if isfinite(result) else None


def summarize_contributions(effects, net, format_value):
    """Keep signed impacts meaningful even when opposing groups cancel the net change."""
    effects.sort(key=lambda item: (-abs(item[1]), item[0]["segment"] or ""))
    balance, magnitudes = {}, []
    for direction, sign in (("positive", 1), ("negative", -1)):
        side = [(row, value) for row, value in effects if sign * value > 0]
        total = sum(value for _, value in side)
        magnitudes.append(abs(total))
        for row, value in side:
            row.update(direction=direction, side_share_pct=percent(value, total))
        balance[direction] = {"total": format_value(total), "group_count": len(side), "top": [
            {field: row[field] for field in ("segment", "change", "side_share_pct")} for row, _ in side[:5]
        ]}
    for row, value in effects:
        row["net_share_pct"] = percent(value, net)
        if not value:
            row.update(direction="unchanged", side_share_pct=None)
    balance["unchanged_groups"] = len(effects) - balance["positive"]["group_count"] - balance["negative"]["group_count"]
    balance["offset_pct"] = percent(min(magnitudes), max(magnitudes))
    return {"segments": [row for row, _ in effects], "contributions": balance}


def summarize_rate(rows):
    if any(row[9] for row in rows):
        raise ValueError("比率要求 0 ≤ 分子 ≤ 分母，且两列均为有限数值")
    try:
        values = [(name, Fraction(str(n0)), Fraction(str(n1)), Fraction(str(d0)), Fraction(str(d1)))
                  for name, n0, n1, _, _, _, _, d0, d1, *_ in rows]
    except ValueError as exc:
        raise ValueError("比率汇总超出有限数值范围，请调整数据类型或缩放指标") from exc
    total0 = sum(d0 for _, _, _, d0, _ in values)
    total1 = sum(d1 for _, _, _, _, d1 in values)
    if not total0 or not total1:
        raise ValueError("基期和对比期均需要大于零的有效分母合计")
    first = sum(n0 for _, n0, _, _, _ in values) * 100 / total0
    second = sum(n1 for _, _, n1, _, _ in values) * 100 / total1
    change = second - first
    effects = []
    within_total, mix_total = Fraction(0), Fraction(0)

    for name, n0, n1, d0, d1 in values:
        rate0, rate1 = (100 * n0 / d0 if d0 else None), (100 * n1 / d1 if d1 else None)
        weight0, weight1 = d0 / total0, d1 / total1
        # A group without exposure in one period has only a composition effect.
        used0 = rate0 if rate0 is not None else (rate1 or Fraction(0))
        used1 = rate1 if rate1 is not None else used0
        within = (used1 - used0) * (weight0 + weight1) / 2
        mix = (used0 + used1) * (weight1 - weight0) / 2
        within_total += within
        mix_total += mix
        effects.append(({
            "segment": name, "baseline": rate_text(rate0), "comparison": rate_text(rate1),
            "baseline_denominator": rate_text(d0), "comparison_denominator": rate_text(d1),
            "within_pp": rate_text(within), "mix_pp": rate_text(mix), "change": rate_text(within + mix),
        }, within + mix))
    return {
        "baseline": rate_text(first), "comparison": rate_text(second), "change": rate_text(change),
        "growth_pct": percent(change, first), "within_pp": rate_text(within_total), "mix_pp": rate_text(mix_total),
        "baseline_denominator": rate_text(total0), "comparison_denominator": rate_text(total1),
    } | summarize_contributions(effects, change, rate_text)


def summarize(rows, *, allow_empty_period=False):
    if not rows or (not allow_empty_period and (not sum(row[3] for row in rows) or not sum(row[4] for row in rows))):
        raise ValueError("至少一个期间在所选指标口径下无数据")
    amounts = [(name, Decimal(str(first)), Decimal(str(second))) for name, first, second, *_ in rows]
    if any(not first.is_finite() or not second.is_finite() for _, first, second in amounts):
        raise ValueError("指标包含非有限数值，请清理数据后重试")
    with localcontext() as arithmetic:
        # DuckDB DECIMAL can have 38 significant digits. Preserve exact totals and deltas.
        arithmetic.prec = 48
        before = sum(first for _, first, _ in amounts)
        after = sum(second for _, _, second in amounts)
        difference = after - before

        effects = [({"segment": name, "baseline": str(first), "comparison": str(second), "change": str(second - first)}, second - first)
                   for name, first, second in amounts]
        return {
            "baseline": str(before), "comparison": str(after), "change": str(difference),
            "growth_pct": percent(difference, before),
        } | summarize_contributions(effects, difference, str)


def period_coverage(rows, periods):
    coverage = {}
    for offset, side in enumerate(("baseline", "comparison")):
        window = periods[f"{side}_period"]
        dates = {day for row in rows for day in (row[-4 + offset] or ())}
        contributing_dates = {day for row in rows for day in (row[-2 + offset] or ())}
        count = sum(row[3 + offset] for row in rows)
        contributing = sum(row[5 + offset] for row in rows)
        coverage[side] = {
            "rows": count, "contributing_rows": contributing, "excluded_rows": count - contributing,
            "calendar_days": (date.fromisoformat(window["end"]) - date.fromisoformat(window["start"])).days + 1,
            "observed_days": len(dates), "contributing_days": len(contributing_dates),
            "observed_from": min(dates).isoformat() if dates else None,
            "observed_to": max(dates).isoformat() if dates else None,
        }
    return coverage


def compare_dataset(database, schema, table, date_column, dimension, baseline, comparison, *,
                    value_column=None, denominator_column=None, period="month", filters=(), discover_dimensions=False,
                    check_history=False):
    periods = validate_periods(baseline, comparison, period)
    with runner.open_database(database) as db:
        columns = runner.relation_columns(db, schema, table)
        validate_date_column(columns, date_column)
        if not is_dimension(columns.get(dimension.lower(), "")):
            raise ValueError("请选择文本、数值、布尔或 UUID 维度列")
        scope, params, applied = scope_sql(columns, filters)
        if denominator_column:
            if not value_column or any(not runner.NUMERIC.fullmatch(columns.get(field.lower(), ""))
                                       for field in (value_column, denominator_column)):
                raise ValueError("比率需要选择数值分子列和分母列")
        elif value_column and not runner.NUMERIC.fullmatch(columns.get(value_column.lower(), "")):
            raise ValueError("求和指标必须选择数值列")
        relation = f"{runner.identifier(schema)}.{runner.identifier(table)}"
        value = runner.identifier(value_column) if value_column else "1"
        def analyze(field):
            identifiers = (db, relation, runner.identifier(date_column), runner.identifier(field), value)
            if denominator_column:
                rows = aggregate_rate(*identifiers, runner.identifier(denominator_column), baseline, comparison,
                                      period=period, scope=scope, scope_params=params)
            else:
                rows = aggregate(*identifiers, baseline, comparison, period=period, limit=1000, scope=scope,
                                 scope_params=params, include_coverage=True)
            return summarize_dataset_dimension(rows, periods, bool(denominator_column), bool(applied))

        db.begin()
        report = analyze(dimension)
        if check_history:
            report["historical_check"] = historical_check(
                db, relation, runner.identifier(date_column), value,
                runner.identifier(denominator_column) if denominator_column else None,
                comparison, period, scope, params,
            )
        if discover_dimensions:
            excluded = {name.lower() for name in (date_column, dimension, value_column, denominator_column) if name}
            excluded.update(name.lower() for name, _ in filters)
            candidates = [name for name, kind in sorted(columns.items()) if name not in excluded
                          and kind in {"VARCHAR", "BOOLEAN"} and not name.endswith(("_id", "_key"))]
            report["dimension_scan"] = scan_dimensions(db, candidates, analyze)
    rate = denominator_column is not None
    metric = f"{value_column} / {denominator_column}" if rate else f"求和 · {value_column}" if value_column else "记录数"
    if period == "month":
        periods.update(baseline_month=baseline.isoformat(), comparison_month=comparison.isoformat())
    return report | periods | {"source": f"{schema}.{table}", "date_column": date_column, "dimension": dimension,
                              "metric": metric, "metric_kind": "rate" if rate else "additive", "filters": applied}


def history_start(current, period):
    if period == "week":
        return date.fromordinal(max(1, current.toordinal() - 12 * 7))
    month = max(0, (current.year - 1) * 12 + current.month - 1 - (36 if period == "quarter" else 12))
    year, offset = divmod(month, 12)
    return date(year + 1, offset + 1, 1)


def historical_check(db, relation, date_column, value, denominator, current, period, scope, params):
    bucket = period_sql(date_column, period)
    end = period_window(current, period)["end"]
    denominator = denominator or "1"
    paired = "n IS NOT NULL AND d IS NOT NULL"
    invalid = "NOT isfinite(n) OR NOT isfinite(d)"
    rate = denominator != "1"
    if rate:
        invalid += " OR n < 0 OR n > d"
    timer = Timer(15, db.interrupt)
    timer.start()
    try:
        rows = db.execute(f"""
            WITH input AS (
                SELECT try_cast({date_column} AS DATE) AS observed, {bucket} AS bucket,
                       {value} AS n, {denominator} AS d FROM {relation} WHERE {scope}
            )
            SELECT bucket, sum(n) FILTER (WHERE {paired} AND NOT ({invalid})),
                   sum(d) FILTER (WHERE {paired} AND NOT ({invalid})),
                   count(DISTINCT observed) FILTER (WHERE {paired} AND NOT ({invalid})),
                   count(*) FILTER (WHERE {paired} AND ({invalid}))
            FROM input WHERE observed BETWEEN ? AND ?
            GROUP BY bucket ORDER BY bucket
        """, [*params, history_start(current, period), end]).fetchall()
    except duckdb.InterruptException:
        return {"status": "timeout"}
    finally:
        timer.cancel()
        timer.join()
    with localcontext() as arithmetic:
        arithmetic.prec = 60
        points = {}
        for day, numerator, divisor, observed_days, invalid_rows in rows:
            if invalid_rows or numerator is None or (rate and not divisor):
                continue
            amount = Decimal(str(numerator))
            if rate:
                amount = 100 * amount / Decimal(str(divisor))
            if amount.is_finite():
                points[day] = (amount, observed_days)
        observed = points.pop(current, None)
        summary = {"period_count": len(points), "required_periods": 6,
                   "excluded_periods": len(rows) - len(points) - int(observed is not None)}
        if observed is None or len(points) < 6:
            return summary | {"status": "insufficient_history"}
        value, days = observed
        center = median(point[0] for point in points.values())
        deviations = [abs(point[0] - center) for point in points.values()]
        mad = median(deviations)
        difference = value - center
        summary.update(observed=str(value), median=str(center), difference=str(difference),
                       observed_days=days, historical_observed_days_min=min(point[1] for point in points.values()))
        if days < summary["historical_observed_days_min"]:
            return summary | {"status": "lower_coverage"}
        if mad == 0 and any(deviations):
            return summary | {"status": "uncertain_variability"}
        threshold = Decimal("3.5")
        score = difference * Decimal("0.67448975") / mad if mad else None
        abnormal = abs(score) >= threshold if score is not None else difference != 0
        return summary | {"status": "unusual" if abnormal else "within_history",
                          "direction": "up" if difference > 0 else "down" if difference < 0 else "flat",
                          "method": "modified_z_score" if mad else "constant_history",
                          "score": str(score) if score is not None else None, "threshold": str(threshold)}


def scan_dimensions(db, candidates, analyze):
    insights, skipped = [], []
    timed_out = False
    expires = monotonic() + 15
    deadline = Timer(15, db.interrupt)
    deadline.start()
    try:
        for field in candidates[:5]:
            if monotonic() >= expires:
                timed_out = True
                break
            try:
                detail = analyze(field)
            except ValueError:
                skipped.append(field)
                continue
            if len(detail["segments"]) < 2:
                continue
            leaders = [item for item in detail["segments"] if Decimal(item["change"]) != 0][:3]
            insights.append({"dimension": field, "segments": len(detail["segments"]),
                             "leading_segments": [{"segment": row["segment"], "change": row["change"]}
                                                  for row in leaders]})
    except duckdb.InterruptException:
        timed_out = True
    finally:
        deadline.cancel()
        deadline.join()
    return {"results": insights, "skipped": skipped, "truncated": len(candidates) > 5, "timed_out": timed_out}


def summarize_dataset_dimension(rows, periods, rate, scoped):
    if len(rows) > 1000:
        raise ValueError("两个期间合计超过 1,000 个分组，请选择粒度更粗的维度")
    if any(name is not None and len(name) > 512 for name, *_ in rows):
        raise ValueError("分组名称超过 512 个字符，请选择更短的维度字段")
    report = summarize_rate(rows) if rate else summarize(rows, allow_empty_period=scoped)
    coverage = period_coverage(rows, periods)
    if any(not side["contributing_rows"] and (side["rows"] or not scoped) for side in coverage.values()):
        raise ValueError("至少一个期间的指标值全部为空")
    return report | {"coverage": coverage}
