import Link from "next/link";
import { useEffect, useRef, useState, type FormEvent } from "react";
import type { SessionListItemDto } from "../../lib/config-api/types";
import { dataTableClass, dataTableHeadClass, dataTableRowClass, dataTableShellClass } from "../data-tasks/ui-tokens";
import { ContributionOverview, contributionPercent, type ContributionDirection, type ContributionFilter,
  type ContributionSummary } from "./attribution-contributions";

type Table = { schema_name: string; table: string; columns: { name: string; type: string }[] };
type PeriodKind = "week" | "month" | "quarter";
type CalendarPeriod = { start: string; end: string };
type ObservedPeriod = CalendarPeriod & { rows: number; observed_from: string; observed_to: string };
type PeriodPage = { periods: ObservedPeriod[]; next_before: string | null };
type ScopeFilter = { column: string; value: string | null };
type FilterValue = { value: string | null; rows: number; baseline_rows: number | null; comparison_rows: number | null };
type FilterValues = { values: FilterValue[]; truncated: boolean };
export type AttributionInput = {
  dataset: string; schema_name: string; table: string; date_column: string; dimension: string;
  value_column: string | null; denominator_column?: string; baseline: string; comparison: string; period: PeriodKind;
  filters?: ScopeFilter[];
  discover_dimensions?: boolean;
  check_history?: boolean;
};
type Segment = { segment: string | null; baseline: string | null; comparison: string | null; change: string;
  net_share_pct: number | null; within_pp?: string; mix_pp?: string;
  direction?: ContributionDirection; side_share_pct?: number | null };
type Coverage = { rows: number; contributing_rows: number; excluded_rows?: number; calendar_days?: number;
  observed_days?: number; contributing_days?: number; observed_from?: string | null; observed_to?: string | null };
export type AttributionReport = {
  source: string; metric: string; dimension: string; date_column: string; baseline: string; comparison: string;
  change: string; growth_pct: number | null; baseline_period: CalendarPeriod; comparison_period: CalendarPeriod;
  metric_kind?: "additive" | "rate"; within_pp?: string; mix_pp?: string;
  filters?: ScopeFilter[];
  contributions?: ContributionSummary;
  historical_check?: {
    status: "timeout" | "insufficient_history" | "lower_coverage" | "uncertain_variability" | "unusual" | "within_history";
    period_count?: number; observed?: string; median?: string; difference?: string;
    observed_days?: number; historical_observed_days_min?: number; excluded_periods?: number;
    score?: string | null; threshold?: string; method?: "modified_z_score" | "constant_history";
  };
  dimension_scan?: {
    results: { dimension: string; segments: number; leading_segments: { segment: string | null; change: string }[] }[];
    skipped: string[];
    truncated: boolean;
    timed_out: boolean;
  };
  segments: Segment[]; coverage: { baseline: Coverage; comparison: Coverage };
  capture: { mode: "local_file" | "row_count_checked" | "sample" | "unverified" };
  sessionId?: string;
  artifacts?: { id: string; name: string; type: string }[];
};

const numeric = /^(?:U?(?:TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)|DECIMAL\(\d+,\d+\)|FLOAT|DOUBLE)$/u;
const selectClass = "w-full rounded-lg border border-border bg-surface px-3 py-2 text-sm";
const sampleScope = { sample: "结果仅覆盖当前样本。", unverified: "快照证据不可用，结果仅反映当前文件中的记录。" };
const historicalStatuses = {
  unusual: "对比期超出历史波动范围",
  within_history: "对比期处于历史波动范围内",
  timeout: "历史检查超时",
  insufficient_history: "有效历史不足，至少需要六期",
  lower_coverage: "对比期观测天数少于历史各期，暂无法判断",
  uncertain_variability: "历史波动集中，暂无法估计阈值",
};

function rateValue(value: string | null | undefined, suffix: string) {
  if (value == null) return "—";
  return `${Number(value).toLocaleString(undefined, { maximumFractionDigits: 6 })}${suffix}`;
}

function periodRange(window: CalendarPeriod) {
  return `${window.start} 至 ${window.end}`;
}

function filterLabel({ column, value }: ScopeFilter) {
  return value === null ? `${column} 为空` : `${column} = ${JSON.stringify(value)}`;
}

function filterValueLabel(item: FilterValue) {
  const count = item.baseline_rows === null ? `${item.rows} 条记录`
    : `基期 ${item.baseline_rows} · 对比期 ${item.comparison_rows}`;
  return `${item.value === null ? "空白分组" : JSON.stringify(item.value)}（${count}）`;
}

export function AttributionPanel({ dataset, table, sessions, run, monitor }: {
  monitor: (input: AttributionInput) => void;
  dataset: string;
  table: Table;
  sessions: SessionListItemDto[];
  run: (input: AttributionInput, sessionId?: string) => Promise<AttributionReport>;
}) {
  const dateOptions = table.columns.filter(({ type }) => /^(?:DATE|TIMESTAMP\b|TIMESTAMP_|VARCHAR$)/u.test(type));
  const dimensions = table.columns.filter(({ type }) => ["VARCHAR", "BOOLEAN", "UUID"].includes(type) || numeric.test(type));
  const measures = table.columns.filter(({ type }) => numeric.test(type));
  const [dateColumn, setDateColumn] = useState(dateOptions.find(({ type }) => type !== "VARCHAR")?.name ?? dateOptions[0]?.name ?? "");
  const [dimension, setDimension] = useState("");
  const [discoverDimensions, setDiscoverDimensions] = useState(false);
  const [checkHistory, setCheckHistory] = useState(false);
  const [metricKind, setMetricKind] = useState<"count" | "sum" | "rate">("count");
  const [valueColumn, setValueColumn] = useState("");
  const [denominatorColumn, setDenominatorColumn] = useState("");
  const [period, setPeriod] = useState<PeriodKind>("month");
  const [periodPage, setPeriodPage] = useState<PeriodPage>();
  const [periodError, setPeriodError] = useState("");
  const [loadingPeriods, setLoadingPeriods] = useState(false);
  const [periodRetry, setPeriodRetry] = useState(0);
  const periodRequest = useRef<AbortController | null>(null);
  const calendarContext = useRef("");
  const [filters, setFilters] = useState<ScopeFilter[]>([]);
  const [filterColumn, setFilterColumn] = useState("");
  const [filterValue, setFilterValue] = useState("");
  const [filterMissing, setFilterMissing] = useState(false);
  const [filterValues, setFilterValues] = useState<FilterValues>();
  const [filterValuesBusy, setFilterValuesBusy] = useState(false);
  const [filterValuesError, setFilterValuesError] = useState("");
  const [drillDimension, setDrillDimension] = useState("");
  const [{ baseline, comparison }, setSelection] = useState({ baseline: "", comparison: "" });
  const [destination, setDestination] = useState("preview");
  const [recentSavedSessionId, setRecentSavedSessionId] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [report, setReport] = useState<AttributionReport>();
  const [lastInput, setLastInput] = useState<AttributionInput>();
  const [contributionFilter, setContributionFilter] = useState<ContributionFilter>("all");

  useEffect(() => {
    const context = JSON.stringify([dataset, table.schema_name, table.table, dateColumn, period]);
    const changed = calendarContext.current !== context;
    calendarContext.current = context;
    setPeriodError("");
    setPeriodPage(undefined);
    if (changed) setSelection({ baseline: "", comparison: "" });
    setLoadingPeriods(Boolean(dateColumn));
    if (!dateColumn) return;
    const controller = new AbortController();
    periodRequest.current = controller;
    void loadPeriods(dataset, table, dateColumn, period, filters, controller.signal).then(page => {
      if (controller.signal.aborted) return;
      setPeriodPage(page);
      if (page.periods.length >= 2) {
        setSelection(value => value.baseline || value.comparison ? value
          : { baseline: page.periods[1]!.start, comparison: page.periods[0]!.start });
      }
    }).catch(error => {
      if (!controller.signal.aborted) setPeriodError((error as Error).message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoadingPeriods(false);
    });
    return () => {
      controller.abort();
      periodRequest.current?.abort();
    };
  }, [dataset, table, dateColumn, period, periodRetry, filters]);

  useEffect(() => {
    setFilterValues(undefined);
    setFilterValuesError("");
    const lookup = Boolean(filterColumn && dateColumn && !filterMissing && filters.length < 4);
    setFilterValuesBusy(lookup);
    if (!lookup) return;
    const controller = new AbortController();
    const timer = setTimeout(() => {
      void requestAttributionData<FilterValues>("attribution-filter-values", {
        method: "POST", headers: { "Content-Type": "application/json" }, signal: controller.signal,
        body: JSON.stringify({ dataset, schema_name: table.schema_name, table: table.table, date_column: dateColumn,
          field: filterColumn, search: filterValue, period, filters,
          ...(baseline && comparison && baseline < comparison ? { baseline, comparison } : {}) }),
      }, "无法读取筛选值").then(data => {
        if (!controller.signal.aborted) setFilterValues(data);
      }).catch(error => {
        if (!controller.signal.aborted) setFilterValuesError((error as Error).message);
      }).finally(() => {
        if (!controller.signal.aborted) setFilterValuesBusy(false);
      });
    }, 250);
    return () => { clearTimeout(timer); controller.abort(); };
  }, [dataset, table, dateColumn, filterColumn, filterValue, filterMissing, period, filters, baseline, comparison]);

  async function loadOlderPeriods() {
    if (!periodPage?.next_before || loadingPeriods) return;
    const controller = new AbortController();
    periodRequest.current = controller;
    setLoadingPeriods(true);
    setPeriodError("");
    try {
      const older = await loadPeriods(dataset, table, dateColumn, period, filters, controller.signal, periodPage.next_before);
      if (!controller.signal.aborted) setPeriodPage({ periods: [...periodPage.periods, ...older.periods], next_before: older.next_before });
    } catch (error) {
      if (!controller.signal.aborted) setPeriodError((error as Error).message);
    } finally {
      if (!controller.signal.aborted) setLoadingPeriods(false);
    }
  }

  function applyFilter(column: string, value: string | null) {
    setFilters(current => [...current, { column, value }]);
    setFilterColumn("");
    setFilterValue("");
    setFilterMissing(false);
    setReport(undefined);
    setError("");
  }

  function drillInto(segment: string | null) {
    if (!report || !drillDimension || filters.length >= 4) return;
    applyFilter(report.dimension, segment);
    setDimension(drillDimension);
    setDrillDimension("");
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError("");
    setReport(undefined);
    if (baseline >= comparison) { setError("基期须早于对比期"); return; }
    setBusy(true);
    try {
      const sessionId = destination === "preview" ? undefined : destination === "new" ? "" : destination;
      const input: AttributionInput = { dataset, schema_name: table.schema_name, table: table.table,
        date_column: dateColumn, dimension, value_column: metricKind === "count" ? null : valueColumn,
        ...(metricKind === "rate" ? { denominator_column: denominatorColumn } : {}),
        baseline, comparison, period, ...(filters.length ? { filters } : {}),
        ...(discoverDimensions ? { discover_dimensions: true } : {}),
        ...(checkHistory ? { check_history: true } : {}) };
      const result = await run(input, sessionId);
      setLastInput(input);
      setReport(result);
      setContributionFilter("all");
      if (result.sessionId) {
        setRecentSavedSessionId(result.sessionId);
        setDestination(result.sessionId);
      }
    } catch (error) {
      setError((error as Error).message);
    } finally {
      setBusy(false);
    }
  }

  const maximum = Math.max(0, ...(report?.segments.map(row => Math.abs(Number(row.change))) ?? []));
  const scope = report?.capture.mode;
  const rate = report?.metric_kind === "rate";
  const summary = report?.contributions;
  const displayedSegments = report?.segments.filter(row => contributionFilter === "all" || row.direction === contributionFilter) ?? [];
  const tableArtifact = report?.artifacts?.find(item => item.type === "table");
  const evidenceArtifact = report?.artifacts?.find(item => item.type === "file");
  const periods = periodPage?.periods ?? [];
  const selectedBaseline = periods.find(item => item.start === baseline);
  const selectedComparison = periods.find(item => item.start === comparison);
  const availableFilters = dimensions.filter(column => !filters.some(item => item.column === column.name));
  const canDrill = report && filters.length < 4 && !filters.some(item => item.column === report.dimension) &&
    availableFilters.some(column => column.name !== report.dimension);
  const canApplyFilter = Boolean(filterColumn && (filterMissing || filterValue.replace(/^ +| +$/gu, "")));
  return <section className="grid gap-3 rounded-xl border border-border bg-surface p-4" aria-labelledby="business-attribution">
    <h2 className="font-semibold" id="business-attribution">业务归因分析</h2>
    <p className="text-sm text-muted">{table.schema_name}.{table.table} · 对比两个期间，查看各分组对指标变化的贡献。</p>
    <form className="grid gap-3 sm:grid-cols-3" onSubmit={event => void submit(event)} onChange={() => { setReport(undefined); setError(""); }}>
      <label className="grid gap-1 text-sm">日期字段
        <select className={selectClass} value={dateColumn} onChange={event => setDateColumn(event.target.value)} disabled={busy} required>
          <option value="">选择日期字段</option>
          {dateOptions.map(column => <option key={column.name}>{column.name}</option>)}
        </select>
      </label>
      <label className="grid gap-1 text-sm">分组维度
        <select className={selectClass} value={dimension} onChange={event => setDimension(event.target.value)} disabled={busy} required>
          <option value="">选择分组维度</option>
          {dimensions.map(column => <option key={column.name}>{column.name}</option>)}
        </select>
      </label>
      <label className="grid gap-1 text-sm">指标
        <select className={selectClass} value={metricKind} onChange={event => setMetricKind(event.target.value as typeof metricKind)} disabled={busy}>
          <option value="count">记录数</option>
          <option value="sum" disabled={!measures.length}>求和</option>
          <option value="rate" disabled={!measures.length}>加权比率</option>
        </select>
      </label>
      {metricKind !== "count" && <label className="grid gap-1 text-sm">{metricKind === "rate" ? "分子字段" : "求和字段"}
        <select className={selectClass} value={valueColumn} onChange={event => setValueColumn(event.target.value)} disabled={busy} required>
          <option value="">选择数值字段</option>
          {measures.map(column => <option key={column.name}>{column.name}</option>)}
        </select>
      </label>}
      {metricKind === "rate" && <label className="grid gap-1 text-sm">分母字段
        <select className={selectClass} value={denominatorColumn} onChange={event => setDenominatorColumn(event.target.value)} disabled={busy} required>
          <option value="">选择数值字段</option>
          {measures.map(column => <option key={column.name}>{column.name}</option>)}
        </select>
      </label>}
      <fieldset className="grid gap-2 rounded-lg border border-border p-3 sm:col-span-3" disabled={busy}
        onChange={event => event.stopPropagation()}>
        <legend className="px-1 text-sm font-medium">业务范围</legend>
        {filters.length > 0 && <ul className="flex flex-wrap gap-2">
          {filters.map(item => <li className="flex items-center gap-2 break-all rounded-md bg-surface-subtle px-2 py-1 text-xs" key={item.column}>
            <span>{filterLabel(item)}</span>
            <button type="button" className="underline" aria-label={`移除 ${item.column} 筛选`} onClick={() => {
              setFilters(current => current.filter(filter => filter.column !== item.column));
              setReport(undefined);
              setError("");
            }}>移除</button>
          </li>)}
        </ul>}
        {filters.length < 4 && availableFilters.length > 0 && <div className="grid gap-2 sm:grid-cols-[1fr_1fr_auto]">
          <select className={selectClass} aria-label="范围字段" value={filterColumn} onChange={event => {
            setFilterColumn(event.target.value);
            setFilterValue("");
            setFilterMissing(false);
          }}>
            <option value="">选择筛选字段</option>
            {availableFilters.map(column => <option key={column.name}>{column.name}</option>)}
          </select>
          <div className="grid gap-1">
            <input className={selectClass} aria-label="范围值" placeholder="搜索或输入精确值" value={filterValue} maxLength={512}
              disabled={!filterColumn || filterMissing} onChange={event => setFilterValue(event.target.value)} onKeyDown={event => {
                if (event.key !== "Enter" || event.nativeEvent.isComposing) return;
                event.preventDefault();
                if (canApplyFilter) applyFilter(filterColumn, filterValue);
              }} />
            <label className="flex gap-2 text-xs"><input type="checkbox" checked={filterMissing} disabled={!filterColumn}
              onChange={event => setFilterMissing(event.target.checked)} />匹配空白分组</label>
          </div>
          <button type="button" className="self-start rounded-lg border border-border px-3 py-2 text-sm disabled:opacity-50"
            disabled={!canApplyFilter}
            onClick={() => applyFilter(filterColumn, filterMissing ? null : filterValue)}>添加筛选</button>
          {filterColumn && !filterMissing && <div className="grid gap-1 text-xs text-muted sm:col-span-3" aria-live="polite">
            {filterValuesBusy && <span>正在读取筛选值…</span>}
            {filterValuesError && <span>{filterValuesError}，仍可输入精确值。</span>}
            {filterValues && !filterValues.values.length && <span>当前范围内没有匹配的筛选值。</span>}
            {!!filterValues?.values.length && <label className="grid gap-1 text-sm">
              从数据中选择筛选值
              <select className={selectClass} value="" disabled={busy} onChange={event => {
                if (event.target.value === "") return;
                const selected = filterValues.values[Number(event.target.value)];
                if (selected) applyFilter(filterColumn, selected.value);
              }}>
                <option value="">选中即添加</option>
                {filterValues.values.map((item, index) => <option key={item.value === null ? "missing" : `value:${item.value}`} value={index}>
                  {filterValueLabel(item)}
                </option>)}
              </select>
            </label>}
            {filterValues?.truncated && <span>已显示记录最多的 30 个匹配值，输入更多字符可缩小范围。</span>}
          </div>}
        </div>}
      </fieldset>
      <label className="grid gap-1 text-sm">时间粒度
        <select className={selectClass} value={period} onChange={event => setPeriod(event.target.value as PeriodKind)} disabled={busy}>
          <option value="week">自然周（周一至周日）</option>
          <option value="month">自然月</option>
          <option value="quarter">自然季度</option>
        </select>
      </label>
      <label className="grid gap-1 text-sm">基期
        <select className={selectClass} required value={baseline} disabled={busy || (!periods.length && !baseline)} onChange={event => {
          const start = event.target.value;
          setSelection({ baseline: start, comparison: comparison > start ? comparison : "" });
        }}>
          <option value="">选择基期</option>
          {baseline && !selectedBaseline && <option value={baseline}>{baseline} · 保留所选起始日</option>}
          {periods.map(item => <option key={item.start} value={item.start}>{periodRange(item)}</option>)}
        </select>
        {selectedBaseline && <span className="text-xs text-muted">观测日期 {selectedBaseline.observed_from} 至 {selectedBaseline.observed_to} · {selectedBaseline.rows} 条记录</span>}
      </label>
      <label className="grid gap-1 text-sm">对比期
        <select className={selectClass} required value={comparison} disabled={busy || !baseline}
          onChange={event => setSelection({ baseline, comparison: event.target.value })}>
          <option value="">选择对比期</option>
          {comparison && !selectedComparison && <option value={comparison}>{comparison} · 保留所选起始日</option>}
          {periods.filter(item => item.start > baseline).map(item => <option key={item.start} value={item.start}>{periodRange(item)}</option>)}
        </select>
        {selectedComparison && <span className="text-xs text-muted">观测日期 {selectedComparison.observed_from} 至 {selectedComparison.observed_to} · {selectedComparison.rows} 条记录</span>}
      </label>
      {(loadingPeriods || periodError || periodPage) && <div className="flex flex-wrap items-center gap-3 text-xs text-muted sm:col-span-3">
        {loadingPeriods && <span role="status">正在读取期间…</span>}
        {periodError && <span role="alert" className="text-red-700">{periodError}</span>}
        {!loadingPeriods && periodPage && periods.length < 2 && <span>当前范围和粒度下不足两个有记录的期间。</span>}
        {periodPage?.next_before && <button className="underline" type="button" disabled={busy || loadingPeriods}
          onClick={() => void loadOlderPeriods()}>加载更早期间</button>}
        {periodError && !periodPage && <button className="underline" type="button" disabled={loadingPeriods}
          onClick={() => setPeriodRetry(value => value + 1)}>重新读取期间</button>}
      </div>}
      <label className="grid gap-1 text-sm">结果保存位置
        <select className={selectClass} value={destination} onChange={event => setDestination(event.target.value)} disabled={busy}>
          <option value="preview">仅在当前页面查看</option>
          <option value="new">新建会话</option>
          {recentSavedSessionId && !sessions.some(session => session.id === recentSavedSessionId) &&
            <option value={recentSavedSessionId}>当前归因会话</option>}
          {sessions.map(session => <option key={session.id} value={session.id}>{session.title ?? session.id}</option>)}
        </select>
      </label>
      <label className="flex items-center gap-2 text-sm sm:col-span-3">
        <input type="checkbox" checked={discoverDimensions} disabled={busy}
          onChange={event => setDiscoverDimensions(event.target.checked)} />
        同时扫描其他分类维度（最多五个）
      </label>
      <label className="flex items-center gap-2 text-sm sm:col-span-3">
        <input type="checkbox" checked={checkHistory} disabled={busy}
          onChange={event => setCheckHistory(event.target.checked)} />
        检查对比期指标是否偏离最近十二期
      </label>
      <button className="justify-self-start rounded-lg bg-primary px-4 py-2 text-sm font-semibold text-white disabled:opacity-50" type="submit"
        disabled={busy || loadingPeriods || !dateColumn || !dimension || !baseline || !comparison ||
          (metricKind !== "count" && !valueColumn) || (metricKind === "rate" && !denominatorColumn)}>
        {busy ? "正在分析…" : destination === "preview" ? "计算归因" : "计算并保存归因"}
      </button>
    </form>
    {error && <p role="alert" className="text-sm text-red-700">{error}</p>}
    {report && <>
      {lastInput && <button type="button" className="justify-self-start rounded-lg border border-border px-3 py-2 text-sm"
        onClick={() => monitor(lastInput)}>每小时检查此数据集最新一期 · 工作台告警</button>}
      {report.historical_check && <details open className="rounded-lg border border-border p-3 text-sm">
        <summary className="font-semibold">{historicalStatuses[report.historical_check.status]}</summary>
        {report.historical_check.period_count !== undefined &&
          <p>有效历史 {report.historical_check.period_count} 期
            {Boolean(report.historical_check.excluded_periods) && ` · 排除无效观测 ${report.historical_check.excluded_periods} 期`}</p>}
        {report.historical_check.median !== undefined && <p>
          历史中位数 {rateValue(report.historical_check.median, report.metric_kind === "rate" ? "%" : "")}
          {" · "}对比期观测 {report.historical_check.observed_days} 天
        </p>}
        {report.historical_check.method === "constant_history" && <p>历史有效期间的指标值相同。</p>}
        {report.historical_check.score != null && <p>修正 Z 分数 {rateValue(report.historical_check.score, "")}
          {" · "}阈值 ±{report.historical_check.threshold}</p>}
      </details>}
      {report.dimension_scan && <details open className="rounded-lg border border-border p-3 text-sm">
        <summary className="font-semibold">其他维度的主要贡献</summary>
        {report.dimension_scan.results.length === 0 && <p>没有筛出可比较的维度。</p>}
        <ul className="mt-2 grid gap-2">
          {report.dimension_scan.results.map(item => <li key={item.dimension}>
            {item.dimension}（{item.segments} 组） {item.leading_segments.map(row =>
              `${row.segment ?? "空值"} ${rateValue(row.change, report.metric_kind === "rate" ? " 个百分点" : "")}`).join("、") || "各组持平"}
          </li>)}
        </ul>
        {report.dimension_scan.truncated && <p>按字段名扫描前五个候选维度。</p>}
        {report.dimension_scan.timed_out && <p>扩展扫描达到时间上限，显示已完成的维度。</p>}
        {report.dimension_scan.skipped.length > 0 && <p>无法比较 {report.dimension_scan.skipped.join("、")}</p>}
      </details>}
      {report.filters?.length ? <p className="break-all text-sm text-muted">业务范围 {report.filters.map(filterLabel).join("；")}</p> : null}
      {canDrill && <label className="flex flex-wrap items-center gap-2 text-sm">下钻维度
        <select className={`${selectClass} sm:w-auto`} value={drillDimension} onChange={event => setDrillDimension(event.target.value)}>
          <option value="">选择下一层维度</option>
          {availableFilters.filter(column => column.name !== report.dimension).map(column => <option key={column.name}>{column.name}</option>)}
        </select>
      </label>}
      {report.sessionId && <div className="flex flex-wrap items-center gap-4 text-sm">
        <Link className="underline" href={`/data-tasks?session=${encodeURIComponent(report.sessionId)}`}>打开会话继续分析</Link>
        {tableArtifact && ["csv", "xlsx"].map(format => <a key={format} className="underline"
          href={`/api/v1/artifacts/${encodeURIComponent(tableArtifact.id)}/download?format=${format}`}>下载 {format.toUpperCase()}</a>)}
        {evidenceArtifact && <a className="underline" href={`/api/v1/artifacts/${encodeURIComponent(evidenceArtifact.id)}/download`}>下载分析口径与来源</a>}
      </div>}
      <dl className="grid grid-cols-2 gap-2 sm:grid-cols-4" aria-label={`${report.metric}期间变化`}>
        {[[`基期 · ${periodRange(report.baseline_period)}`, rate ? rateValue(report.baseline, "%") : report.baseline],
          [`对比期 · ${periodRange(report.comparison_period)}`, rate ? rateValue(report.comparison, "%") : report.comparison],
          ["净变化", rate ? rateValue(report.change, " 个百分点") : report.change], ["相对变化率", contributionPercent(report.growth_pct)]].map(([label, value]) =>
          <div className="rounded-lg bg-surface-subtle p-3" key={label}>
            <dt className="text-xs text-muted">{label}</dt><dd className="break-all text-lg tabular-nums">{value}</dd>
          </div>)}
      </dl>
      {summary && <ContributionOverview summary={summary} rate={rate} />}
      {(scope === "sample" || scope === "unverified") && <p className="text-sm text-muted">{sampleScope[scope]}</p>}
      {!rate && (!report.coverage.baseline.rows || !report.coverage.comparison.rows) &&
        <p className="text-sm text-muted">当前范围的{report.coverage.baseline.rows ? "对比期" : "基期"}没有记录，该期指标按零计算。</p>}
      <div className={dataTableShellClass}><table className={dataTableClass}>
        <caption className="p-2 text-left text-sm font-semibold">数据覆盖</caption>
        <thead><tr className={dataTableHeadClass}>{["期间", "观测日期", "有记录天数 / 日历天数", "有有效指标的天数", "参与计算 / 源记录", "指标缺值排除"].map(label =>
          <th key={label} scope="col" className="p-2">{label}</th>)}</tr></thead>
        <tbody>{([["基期", report.coverage.baseline], ["对比期", report.coverage.comparison]] as const).map(([label, coverage]) =>
          <tr key={label} className={dataTableRowClass}>
            <th scope="row" className="p-2 font-medium">{label}</th>
            <td className="p-2">{coverage.observed_from && coverage.observed_to ? periodRange({ start: coverage.observed_from, end: coverage.observed_to }) : "—"}</td>
            <td className="p-2 tabular-nums">{coverage.calendar_days === undefined ? "—" : `${coverage.observed_days} / ${coverage.calendar_days}`}</td>
            <td className="p-2 tabular-nums">{coverage.contributing_days ?? "—"}</td>
            <td className="p-2 tabular-nums">{coverage.contributing_rows} / {coverage.rows}</td>
            <td className="p-2 tabular-nums">{coverage.excluded_rows ?? coverage.rows - coverage.contributing_rows}</td>
          </tr>)}</tbody>
      </table></div>
      {rate && <p className="text-xs text-muted">组内比率变化贡献 {rateValue(report.within_pp, " 个百分点")}，分组占比变化贡献 {rateValue(report.mix_pp, " 个百分点")}。</p>}
      {summary && <div className="flex flex-wrap items-center gap-3 text-sm">
        <label className="flex flex-wrap items-center gap-2">分组方向
          <select className={`${selectClass} sm:w-auto`} value={contributionFilter}
            onChange={event => setContributionFilter(event.target.value as ContributionFilter)}>
            <option value="all">全部（{report.segments.length}）</option>
            <option value="positive" disabled={!summary.positive.group_count}>上升（{summary.positive.group_count}）</option>
            <option value="negative" disabled={!summary.negative.group_count}>下降（{summary.negative.group_count}）</option>
            <option value="unchanged" disabled={!summary.unchanged_groups}>持平（{summary.unchanged_groups}）</option>
          </select>
        </label>
        <p className="text-xs text-muted">同向占比按该分组占同方向总贡献的比例计算。净贡献占比使用整体净变化作分母。</p>
      </div>}
      <div className={dataTableShellClass}><table className={dataTableClass}>
        <thead><tr className={dataTableHeadClass}>{[report.dimension, "基期", "对比期", ...(rate ? ["组内比率贡献（百分点）", "分组占比贡献（百分点）", "净贡献（百分点）"] : ["变化量"]),
          "净贡献占比", ...(summary ? ["同向占比"] : [])].map((label, index) =>
          <th className="border-b border-border p-2" scope="col" key={index}>{label}</th>)}</tr></thead>
        <tbody>{displayedSegments.map(row => <tr className={dataTableRowClass} key={row.segment === null ? "missing" : `value:${row.segment}`}>
          <td className="border-b border-border p-2">{row.segment === null ? <em>未填写</em> : row.segment}
            {canDrill && drillDimension && <button type="button" className="ml-2 underline" onClick={() => drillInto(row.segment)}>下钻</button>}
          </td>
          <td className="border-b border-border p-2 tabular-nums">{rate ? rateValue(row.baseline, "%") : row.baseline}</td>
          <td className="border-b border-border p-2 tabular-nums">{rate ? rateValue(row.comparison, "%") : row.comparison}</td>
          {rate && <>
            <td className="border-b border-border p-2 tabular-nums">{rateValue(row.within_pp, "")}</td>
            <td className="border-b border-border p-2 tabular-nums">{rateValue(row.mix_pp, "")}</td>
          </>}
          <td className="border-b border-border p-2 tabular-nums">{rate ? rateValue(row.change, "") : row.change}
            {maximum > 0 && Number.isFinite(maximum) && <div aria-hidden="true" className="mt-1 grid grid-cols-2">
              <span className="justify-self-end rounded-sm bg-amber-600" style={{ height: 4, width: `${100 * (Math.max(0, -Number(row.change)) / maximum)}%` }} />
              <span className="rounded-sm bg-primary" style={{ height: 4, width: `${100 * (Math.max(0, Number(row.change)) / maximum)}%` }} />
            </div>}
          </td>
          <td className="border-b border-border p-2 tabular-nums">{contributionPercent(row.net_share_pct)}</td>
          {summary && <td className="border-b border-border p-2 tabular-nums">{contributionPercent(row.side_share_pct)}</td>}
        </tr>)}</tbody>
      </table></div>
    </>}
  </section>;
}

async function loadPeriods(dataset: string, table: Table, dateColumn: string, period: PeriodKind, filters: ScopeFilter[], signal: AbortSignal,
                           before?: string): Promise<PeriodPage> {
  const query = { dataset, schema_name: table.schema_name, table: table.table, date_column: dateColumn, period,
    ...(before ? { before } : {}) };
  return filters.length ? requestAttributionData("attribution-scoped-periods", {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...query, filters }), signal,
  }, "无法读取当前日期字段的期间") : requestAttributionData(`attribution-periods?${new URLSearchParams(query)}`, { signal }, "无法读取当前日期字段的期间");
}

async function requestAttributionData<T>(path: string, options: RequestInit, fallback: string): Promise<T> {
  const response = await fetch(`/api/local-data/${path}`, options);
  const result = await response.json();
  if (!response.ok) throw new Error(typeof result.detail === "string" ? result.detail : fallback);
  return result;
}
