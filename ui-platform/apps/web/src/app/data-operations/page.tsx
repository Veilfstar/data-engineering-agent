"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { dataTableClass, dataTableHeadClass, dataTableRowClass, dataTableShellClass } from "../data-tasks/ui-tokens";
import { filterTableRows, sortTableRows, tableToCsv, type TableSortState } from "../data-tasks/table-rows";
import { configApi } from "../../lib/config-api/client";
import type { DatalinkServerDto, DatasourceDto, SessionListItemDto } from "../../lib/config-api/types";
import { AttributionPanel, type AttributionReport } from "./attribution-panel";

type Catalog = { schema_name: string; table: string; columns: { name: string; type: string }[] };
type Job = { id: string; project: string; dataset: string; kind: string; state: string; created: number;
  period?: string; metric?: string; status?: string; unacknowledged: number };
type Incident = { id: string; kind: "metric_anomaly" | "monitor_error"; period: string | null;
  opened: number; resolved: number | null; acknowledged: number | null; note: string | null };
type JobDetail = { id: string; state: string; incidents: Incident[];
  report?: { publication?: { dataset: string; schema_name: string; table: string; rows: number } } };
const jobLabels: Record<string, string> = {
  queued: "排队中", running: "执行中", review: "待审批", published: "已发布", rejected: "已拒绝",
  watching: "监控中", stopped: "已停止", failed: "执行失败", unusual: "指标异常", execution_error: "执行异常",
  within_history: "波动正常", insufficient_history: "历史不足", lower_coverage: "覆盖不足",
  uncertain_variability: "波动范围不确定", timeout: "超时",
};

function post(path: string, body: unknown) {
  return api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
}
type TableProfile = {
  suggested_roles: Record<"identifier" | "time" | "dimension" | "measure", string[]>;
  rows: number; truncated: boolean;
  columns: { name: string; type: string; null_rows: number }[];
  constraints: { type: string; columns: string[]; referenced_table?: string; referenced_columns?: string[] }[];
  quality_candidates: { declared_grain: string[]; declared_not_null: string[]; observed_unique_columns: string[] };
};
type Capture = { mode: "local_file" | "sample" | "row_count_checked" | "unverified";
  reason?: string; rows?: number; source?: string; audit_id?: string };
type Report = { status: string; input_revision?: string; sql?: string; model_calls: number;
  next_action?: string;
  resumed_stages?: ("inputs" | "output_quality")[];
  mapping_suggestions?: { output: string; relation: string; missing_column: string; candidate_columns: string[] }[];
  sessionId?: string; artifacts?: { id: string; name: string; type: string }[];
  result_export_blocked?: string;
  source_captures?: { left: Capture; right: Capture };
  preview?: { columns: string[]; rows: (string | null)[][]; limited: boolean };
  reconciliation?: { counts: Record<string, number> }; };

const control = "w-full rounded-lg border border-border bg-surface px-3 py-2 text-sm";
const button = "rounded-lg border border-border px-3 py-2 text-sm font-semibold disabled:opacity-50";
const nextActions: Record<string, string> = {
  review_source_mapping: "核对源表、字段映射和类型，然后重新预检。",
  review_input_population: "检查过滤范围、输入行数和所选期间。",
  review_join_keys_and_grain: "核对关联键、基数和业务粒度。",
  review_output_quality: "查看空值、重复和指标校验明细，再调整契约或数据。",
  recompile_and_verify: "执行时将按契约重新生成 SQL，并验证输出。",
  verify_output: "可以执行契约并检查输出。",
};
const statuses: Record<string, string> = {
  PASSED: "校验通过", PREFLIGHT_READY: "输入预检通过", SOURCE_CONTRACT_FAILED: "源表、字段或类型与契约不符",
  INPUT_CONTRACT_FAILED: "输入范围未通过校验", JOIN_DATA_CONTRACT_FAILED: "关联校验未通过",
  RECONCILIATION_INPUT_FAILED: "对账业务键或输入行数未通过", RECONCILIATION_MISMATCH: "存在超出阈值的差异",
  RECONCILIATION_SNAPSHOT_INCOMPLETE: "当前契约需要完整输入，请选择完整文件或重新登记来源快照",
  OUTPUT_CONTRACT_FAILED: "输出校验未通过",
};

async function api(path: string, init?: RequestInit) {
  const response = await fetch("/api/local-data/" + path, init);
  const data = await response.json();
  if (!response.ok) throw new Error(data.detail instanceof Array ? "请检查契约字段与格式" : data.detail);
  return data;
}

function tableKey(item: Catalog) {
  return `${item.schema_name}.${item.table}`;
}

function captureLabel(capture: Capture) {
  const rows = capture.rows === undefined ? "" : `（${capture.rows} 行）`;
  switch (capture.mode) {
    case "local_file": return "本机 DuckDB 文件";
    case "sample": return `只读样本${rows}`;
    case "row_count_checked": return `行数已核验${rows}`;
    case "unverified":
      if (capture.reason === "legacy_receipt") return "旧版快照，需重新登记以核验文件";
      if (capture.reason === "file_changed") return "快照文件已变化，需重新登记";
      return "快照证据不可用，需重新登记";
  }
}

function CaptureDetails({ capture, label }: { capture?: Capture; label?: string }) {
  if (!capture) return null;
  return <div className="grid gap-1 break-all text-xs text-muted">
    <p>{label && `${label} · `}{captureLabel(capture)}</p>
    {capture.source && <p>来源 {capture.source}</p>}
    {capture.audit_id && <p>审计编号 {capture.audit_id}</p>}
  </div>;
}

export default function DataOperationsPage() {
  const [project, setProject] = useState("");
  const [jobs, setJobs] = useState<Job[]>([]);
  const [jobError, setJobError] = useState("");
  const [projectActionError, setProjectActionError] = useState("");
  const [detail, setDetail] = useState<JobDetail>();
  const [reason, setReason] = useState("");
  const [refresh, setRefresh] = useState(0);
  const selectedJob = detail?.id;
  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        const data = await api("projects");
        if (active) { setJobs(data); setJobError(""); }
      } catch (error) { if (active) setJobError((error as Error).message); }
    };
    void load();
    const timer = setInterval(load, 10000);
    return () => { active = false; clearInterval(timer); };
  }, [refresh]);
  useEffect(() => {
    if (!selectedJob) return;
    let active = true;
    const timer = setInterval(async () => {
      try {
        const current: JobDetail = await post("decision", { id: selectedJob, action: "detail" });
        if (active) setDetail(previous => previous?.id === selectedJob ? current : previous);
      } catch {
        // Keep the last successful detail while the background refresh is unavailable.
      }
    }, 10000);
    return () => { active = false; clearInterval(timer); };
  }, [selectedJob, refresh]);

  function enqueue(task: () => unknown) {
    void performProjectAction(async () => {
      if (!project.trim()) throw new Error("请先在项目与监控中填写项目名");
      await post("submit", { project: project.trim(), task: task() });
      setInfo("已登记到项目 " + project.trim() + "，可在项目与监控中查看。");
      setRefresh(value => value + 1);
    });
  }

  function decide(id: string, action: string, incident?: string) {
    void performProjectAction(async () => {
      const result: JobDetail = await post("decision", { id, action, reason, incident });
      setDetail(result);
      const publication = result.report?.publication;
      if (publication) setDatasets(old => [...new Set([...old, publication.dataset])]);
      setReason("");
      setRefresh(value => value + 1);
    });
  }

  async function performProjectAction(action: () => Promise<void>) {
    setProjectActionError("");
    setBusy(true);
    try {
      await action();
    } catch (error) {
      setProjectActionError((error as Error).message);
    } finally {
      setBusy(false);
    }
  }
  const [datasets, setDatasets] = useState<string[]>([]);
  const [sources, setSources] = useState<DatasourceDto[]>([]);
  const [sourceId, setSourceId] = useState("");
  const [sourceTables, setSourceTables] = useState<string[]>([]);
  const [sourceTable, setSourceTable] = useState("");
  const [expectedRows, setExpectedRows] = useState("");
  const [sessions, setSessions] = useState<SessionListItemDto[]>([]);
  const [sessionId, setSessionId] = useState("");
  const [captureFull, setCaptureFull] = useState(false);
  const [info, setInfo] = useState("");
  const [semanticServers, setSemanticServers] = useState<DatalinkServerDto[]>([]);
  const [semanticServer, setSemanticServer] = useState("");
  const [semanticQuery, setSemanticQuery] = useState("");
  const [semanticFocus, setSemanticFocus] = useState("join_paths");
  const [semanticNote, setSemanticNote] = useState("");
  const [left, setLeft] = useState("");
  const [right, setRight] = useState("");
  const [tables, setTables] = useState<Catalog[]>([]);
  const [rightTables, setRightTables] = useState<Catalog[]>([]);
  const [leftCapture, setLeftCapture] = useState<Capture>();
  const [rightCapture, setRightCapture] = useState<Capture>();
  const [leftCatalogError, setLeftCatalogError] = useState("");
  const [rightCatalogError, setRightCatalogError] = useState("");
  const [leftTable, setLeftTable] = useState("");
  const [profileResult, setProfileResult] = useState<{ dataset: string; table: string; profile: TableProfile }>();
  const [rightTable, setRightTable] = useState("");
  const [contract, setContract] = useState("");
  const [candidate, setCandidate] = useState("");
  const [report, setReport] = useState<Report | null>(null);
  const [revision, setRevision] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [filter, setFilter] = useState("");
  const [sort, setSort] = useState<TableSortState | null>(null);
  const visibleRows = sortTableRows(filterTableRows(report?.preview?.rows ?? [], filter), sort);
  const attributionTable = tables.find(item => tableKey(item) === leftTable);
  const profile = profileResult?.dataset === left && profileResult.table === leftTable ? profileResult.profile : undefined;

  useEffect(() => {
    api("datasets").then(data => setDatasets(data.datasets)).catch(error => setError(error.message));
    void configApi.listOperationSources().then(setSources).catch(() => {});
    void configApi.listDatalinkServers().then(data => setSemanticServers(data.servers)).catch(() => {});
    void configApi.listSessions({ limit: 50 }).then(({ sessions: recent }) => {
      setSessions(recent);
      const requested = new URLSearchParams(location.search).get("session");
      if (requested && recent.some(session => session.id === requested)) setSessionId(requested);
    }).catch(() => {});
  }, []);
  useEffect(() => {
    let active = true;
    setSourceTable("");
    setExpectedRows("");
    setSourceTables([]);
    if (sourceId) void configApi.getDatasourceSchema(sourceId).then(data => {
      if (active) setSourceTables(data.tables.map(table => table.name));
    }).catch(error => { if (active) setError(error.message); });
    return () => { active = false; };
  }, [sourceId]);
  useEffect(() => {
    let active = true;
    setTables([]);
    setLeftTable("");
    setLeftCapture(undefined);
    setLeftCatalogError("");
    if (left) api("catalog?dataset=" + encodeURIComponent(left)).then(data => {
      if (active) {
        setTables(data.tables);
        setLeftCapture(data.capture);
      }
    }).catch(error => { if (active) setLeftCatalogError(error.message); });
    return () => { active = false; };
  }, [left]);
  useEffect(() => {
    let active = true;
    setRightTables([]);
    setRightTable("");
    setRightCapture(undefined);
    setRightCatalogError("");
    if (right) api("catalog?dataset=" + encodeURIComponent(right)).then(data => {
      if (active) {
        setRightTables(data.tables);
        setRightCapture(data.capture);
      }
    }).catch(error => { if (active) setRightCatalogError(error.message); });
    return () => { active = false; };
  }, [right]);

  function resetResult() {
    setReport(null);
    setRevision(undefined);
    setFilter("");
    setSort(null);
  }

  function exportPreview() {
    if (!report?.preview) return;
    const safeCell = (value: unknown) => typeof value === "string" &&
      (/^[\t\r\n]/u.test(value) || (/^\s*[=+@-]/u.test(value) && !/^[+-]?\d+(?:\.\d+)?$/u.test(value)))
      ? "'" + value : value;
    const csv = tableToCsv(report.preview.columns.map(name => String(safeCell(name))),
      visibleRows.map(row => row.map(safeCell)));
    const url = URL.createObjectURL(new Blob(["\uFEFF", csv], { type: "text/csv;charset=utf-8" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = "data-preview.csv";
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  async function perform(action: () => Promise<void>) {
    setBusy(true);
    setError("");
    try { await action(); } catch (error) { setError((error as Error).message); } finally { setBusy(false); }
  }

  function fillTemplate() {
    const base = tables.find(item => tableKey(item) === leftTable);
    if (!base) { setError("请选择左表"); return; }
    const reference = (item: Catalog) => ({ schema_name: item.schema_name, table: item.table });
    const safeColumns = base.columns.filter(item => /^[A-Za-z_][A-Za-z0-9_]*$/u.test(item.name));
    const target = (right ? rightTables : tables).find(item => tableKey(item) === rightTable);
    if (right && !target) { setError("请选择右表"); return; }
    const fields = Object.fromEntries(safeColumns.slice(0, 64).map(item => [item.name.toLowerCase(), { source: item.name }]));
    const declared = profile?.quality_candidates;
    const grain = declared?.declared_grain.map(name => name.toLowerCase()) ?? [];
    const required = declared?.declared_not_null.map(name => name.toLowerCase()).filter(name => Object.hasOwn(fields, name));
    const value = target ? {
      task: "reconciliation", left: reference(base), right: reference(target),
      keys: [{ left: "", right: "" }],
      comparisons: { value: { left: "", right: "" } },
      reject_sample_snapshots: true,
    } : {
      ...reference(base),
      fields,
      ...(grain.length && grain.every(name => Object.hasOwn(fields, name)) ? { grain } : {}),
      ...(required?.length ? { not_null: required } : {}),
    };
    resetResult();
    setError(target ? "请在契约中填写双方业务键和比较字段。" : "");
    setContract(JSON.stringify(value, null, 2));
  }

  function captureSource(verified: boolean) {
    return perform(async () => {
      const expected = Number(expectedRows);
      if (verified && (!expectedRows.trim() || !Number.isInteger(expected) || expected < 0 || expected > 1000)) {
        throw new Error("请输入 0 到 1000 之间的源表行数");
      }
      const result = await configApi.createOperationSnapshot(sourceId, sourceTable, verified ? expected : undefined);
      setDatasets(old => [...new Set([...old, result.dataset])]);
      setLeft(result.dataset);
      resetResult();
      setInfo(result.sample ? `已登记 ${result.rows} 行只读样本。` : `已登记通过行数核验的完整快照，共 ${result.rows} 行。`);
    });
  }

  async function execute(action: "preflight" | "run") {
    await perform(async () => {
      setReport(null);
      setFilter("");
      setSort(null);
      const input = JSON.parse(contract);
      const payload = {
          dataset: left, right_dataset: right && right !== left ? right : null, contract: input,
          candidate: candidate.trim() || null, ...(action === "run" && revision ? { input_revision: revision } : {}),
          preview_limit: action === "run" ? 20 : 0,
      };
      const data: Report = action === "run"
        ? await configApi.runLocalContract<Report>({ ...payload, sessionId, capture_full_result: captureFull,
          ...(semanticNote ? { semanticNote } : {}) })
        : await api(action, { method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload) });
      setReport(data);
      if (action === "preflight") setRevision(data.input_revision);
    });
  }

  return (
    <main className="min-h-screen bg-background px-4 py-8 text-foreground">
      <div className="mx-auto grid max-w-5xl gap-5">
        <header className="flex flex-wrap items-center justify-between gap-3">
          <h1 className="text-2xl font-semibold">数据建模与对账</h1>
          <Link href="/data-tasks" className={button}>返回数据任务</Link>
        </header>
        <section className="grid gap-3 rounded-xl border border-border bg-surface p-4">
          <h2 className="font-semibold">项目与监控</h2>
          <label className="grid gap-1 text-sm">项目名
            <input className={control} list="project-names" maxLength={100} value={project}
              placeholder="输入新项目或选择已有项目" onChange={event => setProject(event.target.value)} />
            <datalist id="project-names">{[...new Set(jobs.map(job => job.project))].map(name =>
              <option key={name} value={name} />)}</datalist>
          </label>
          {(projectActionError || jobError) && <p role="alert" className="text-sm text-red-700">{projectActionError || jobError}</p>}
          {jobs.some(job => job.unacknowledged > 0) &&
            <p role="alert" className="text-amber-700">有待确认的告警，请查看任务详情。</p>}
          <div className="max-h-60 overflow-auto text-sm">{jobs.map(job =>
            <button key={job.id} disabled={busy} onClick={() => decide(job.id, "detail")}
              className="flex w-full flex-wrap justify-between gap-2 border-b border-border py-2 text-left">
              <span>{job.project} · {job.metric ?? (job.kind === "monitor" ? "指标监控" : "契约执行")} · {job.dataset}</span>
              <span>{job.period ?? new Date(job.created * 1000).toLocaleString()} · {jobLabels[job.state]}
                {job.status && " · " + (jobLabels[job.status] ?? statuses[job.status] ?? job.status)}
                {job.unacknowledged > 0 && " · " + job.unacknowledged + " 条待确认告警"}</span>
            </button>)}</div>
          {detail && <>
            {jobs.some(job => job.id === detail.id && job.kind === "monitor" &&
              ["queued", "watching"].includes(job.state)) &&
              <button className={button + " justify-self-start"} disabled={busy}
                onClick={() => decide(detail.id, "check_now")}>立即检查</button>}
            {detail.incidents.length > 0 && <div className="grid gap-2 text-sm">
              <h3 className="font-semibold">告警记录</h3>
              {detail.incidents.some(item => item.acknowledged === null) &&
                <input className={control} aria-label="告警确认说明" placeholder="填写告警确认说明" maxLength={500}
                  value={reason} onChange={event => setReason(event.target.value)} />}
              {detail.incidents.map(item => <div key={item.id} className="flex flex-wrap items-center justify-between gap-2 border-b border-border py-2">
                <span>{item.kind === "metric_anomaly" ? "指标异常" : "监控执行故障"}
                  {item.period && " · " + item.period} · {new Date(item.opened * 1000).toLocaleString()}
                  {" · "}{item.resolved === null ? "持续中" : "已结束"}
                  {item.note && " · 已确认：" + item.note}</span>
                {item.acknowledged === null && <button className={button} disabled={busy || !reason.trim()}
                  onClick={() => decide(detail.id, "acknowledge", item.id)}>确认告警</button>}
              </div>)}
            </div>}
            <details>
              <summary className="cursor-pointer text-sm">查看任务原始记录</summary>
              <pre className="max-h-72 overflow-auto rounded-lg bg-surface-subtle p-3 text-xs">{JSON.stringify(detail, null, 2)}</pre>
            </details>
            {detail.state === "published" && <a className="underline" download={detail.id + ".json"}
              href={"data:application/json;charset=utf-8," + encodeURIComponent(JSON.stringify(detail, null, 2))}>下载已发布的 SQL、契约与验证记录</a>}
            {detail.report?.publication && <div className="flex flex-wrap items-center gap-2 text-sm">
              <p>已发布 {detail.report.publication.dataset} · {detail.report.publication.schema_name}.{detail.report.publication.table}
                {" · "}{detail.report.publication.rows.toLocaleString()} 行</p>
              <button type="button" className={button} disabled={busy} onClick={() => {
                const publication = detail.report?.publication;
                if (!publication) return;
                setLeft(publication.dataset);
                resetResult();
              }}>选为当前数据集</button>
            </div>}
            {(detail.state === "review" || jobs.some(job => job.id === detail.id && job.kind === "monitor" && job.state !== "stopped")) &&
              <div className="flex flex-wrap gap-2">
                <input className={control} placeholder="填写操作原因" maxLength={500} value={reason} onChange={event => setReason(event.target.value)} />
                {detail.state === "review" ? <>
                  <button className={button} disabled={busy || !reason.trim()} onClick={() => decide(detail.id, "publish")}>批准并发布到工作区</button>
                  <button className={button} disabled={busy || !reason.trim()} onClick={() => decide(detail.id, "reject")}>拒绝</button>
                </> : <button className={button} disabled={busy || !reason.trim()} onClick={() => decide(detail.id, "stop")}>停止监控</button>}
              </div>}
          </>}
        </section>
        <section className="grid gap-3 rounded-xl border border-border bg-surface p-4" aria-labelledby="inputs">
          <h2 id="inputs" className="font-semibold">选择或上传数据</h2>
          <details><summary className="cursor-pointer text-sm">从已配置数据源登记快照</summary>
            <div className="mt-2 grid gap-2 sm:grid-cols-3">
              <select className={control} aria-label="已配置的数据源" value={sourceId} disabled={busy}
                onChange={event => setSourceId(event.target.value)}>
                <option value="">选择数据源</option>
                {sources.map(source => <option key={source.id} value={source.id}>{source.name} · {source.type}</option>)}
              </select>
              <select className={control} aria-label="快照源表" value={sourceTable} disabled={busy}
                onChange={event => { setSourceTable(event.target.value); setExpectedRows(""); }}>
                <option value="">选择表</option>
                {sourceTables.map(name => <option key={name}>{name}</option>)}
              </select>
              <button className={button} disabled={busy || !sourceTable} onClick={() => void captureSource(false)}>登记样本</button>
              <label className="grid gap-1 text-sm">从源系统核对的总行数
                <input className={control} type="number" min={0} max={1000} step={1} disabled={busy || !sourceTable}
                  value={expectedRows} onChange={event => setExpectedRows(event.target.value)} />
              </label>
              <button className={button + " self-end"} disabled={busy || !sourceTable || !expectedRows}
                onClick={() => void captureSource(true)}>校验并登记完整快照</button>
            </div>
          </details>
          {info && <p role="status" className="text-sm text-muted">{info}</p>}
          <label className="grid gap-1 text-sm">上传 DuckDB 文件
            <input type="file" accept=".duckdb" disabled={busy} className={control} onChange={event => {
              const file = event.target.files?.[0];
              event.target.value = "";
              if (!file) return;
              if (file.size > 128 * 1024 * 1024) { setError("单个文件上限为 128 MB"); return; }
              void perform(async () => {
                const { dataset } = await api("upload?filename=" + encodeURIComponent(file.name), {
                  method: "POST", headers: { "Content-Type": "application/octet-stream" }, body: file,
                });
                setDatasets(old => [...new Set([...old, dataset])]);
                resetResult();
                if (!left) setLeft(dataset);
              });
            }} />
          </label>
          <div className="grid gap-3 sm:grid-cols-2">
            <div className="grid content-start gap-1 text-sm">
              <label htmlFor="operations-left-dataset">左侧数据集</label>
              <select id="operations-left-dataset" className={control} disabled={busy} value={left}
                onChange={event => { setLeft(event.target.value); resetResult(); }}>
                <option value="">选择数据集</option>
                {datasets.map(name => <option key={name}>{name}</option>)}
              </select>
              <CaptureDetails capture={leftCapture} />
              {leftCatalogError && <p role="alert" className="text-red-700">{leftCatalogError}</p>}
            </div>
            <div className="grid content-start gap-1 text-sm">
              <label htmlFor="operations-right-dataset">右侧数据集（可选）</label>
              <select id="operations-right-dataset" className={control} disabled={busy} value={right}
                onChange={event => { setRight(event.target.value); resetResult(); }}>
                <option value="">同一数据集</option>
                {datasets.map(name => <option key={name}>{name}</option>)}
              </select>
              <CaptureDetails capture={right && right !== left ? rightCapture : leftCapture} />
              {right && rightCatalogError && <p role="alert" className="text-red-700">{rightCatalogError}</p>}
            </div>
            {[[tables, leftTable, setLeftTable, "左表"], [right ? rightTables : tables, rightTable, setRightTable, "右表（对账）"]]
              .map(([items, selected, change, title]) => (
                <label key={title as string} className="grid gap-1 text-sm">{title as string}
                  <select className={control} disabled={busy} value={selected as string}
                    onChange={event => (change as (name: string) => void)(event.target.value)}>
                    <option value="">选择表</option>
                    {(items as Catalog[]).map(item => <option key={tableKey(item)}>{tableKey(item)}</option>)}
                  </select>
                </label>
              ))}
          </div>
          <details><summary className="cursor-pointer text-sm">查看字段目录</summary>
            <pre className="mt-2 overflow-auto rounded-lg bg-surface-subtle p-3 text-xs">
              {JSON.stringify({ 左侧: tables, 右侧: right ? rightTables : tables }, null, 2)}
            </pre>
          </details>
          {left && attributionTable && <div className="grid gap-2">
            <button type="button" className={button + " justify-self-start"} disabled={busy}
              onClick={() => void perform(async () => {
                const result = await api("profile", {
                  method: "POST", headers: { "Content-Type": "application/json" },
                  body: JSON.stringify({ dataset: left, schema_name: attributionTable.schema_name, table: attributionTable.table }),
                });
                setProfileResult({ dataset: left, table: leftTable, profile: result });
              })}>检查左表的数据质量</button>
            {profile && <details open className="text-sm">
              <summary>表画像 · {profile.rows.toLocaleString()} 行{profile.truncated && " · 字段或约束已截取"}</summary>
              <p>源表主键 {profile.quality_candidates.declared_grain.join("、") || "未声明"}</p>
              <p>候选标识列 {profile.suggested_roles.identifier.join("、") || "无"}</p>
              <p>候选时间列 {profile.suggested_roles.time.join("、") || "无"}</p>
              <p>候选分组维度 {profile.suggested_roles.dimension.join("、") || "无"}</p>
              <p>候选度量 {profile.suggested_roles.measure.join("、") || "无"}</p>
              <p>当前快照中观测到的候选唯一列 {profile.quality_candidates.observed_unique_columns.join("、") || "无"}</p>
              {profile.constraints.filter(item => item.type === "FOREIGN KEY").map((item, index) =>
                <p key={index}>{item.columns.join("、")} → {item.referenced_table}（{item.referenced_columns?.join("、")}）</p>)}
              <table className="mt-2 w-full text-left">
                <thead><tr><th>字段</th><th>类型</th><th>空值行数</th></tr></thead>
                <tbody>{profile.columns.map(column => <tr key={column.name}>
                  <td>{column.name}</td><td>{column.type}</td><td>{column.null_rows.toLocaleString()}</td>
                </tr>)}</tbody>
              </table>
            </details>}
          </div>}
        </section>
        {left && attributionTable && <AttributionPanel key={JSON.stringify([left, attributionTable.schema_name, attributionTable.table])}
          dataset={left} table={attributionTable} sessions={sessions} monitor={input => enqueue(() => input)}
          run={async (payload, target) => {
            if (target === undefined) return api("attribution", {
              method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
            });
            return configApi.runLocalAttribution<AttributionReport>({ ...payload, sessionId: target });
          }} />}
        <section className="grid gap-3 rounded-xl border border-border bg-surface p-4">
          <h2 className="font-semibold">业务语义参考</h2>
          {semanticServers.length === 0 ? <p className="text-sm text-muted">在数据任务的 MCP 设置中连接 DataLink 后，可查询表、字段和 JOIN 路径。</p> :
          <div className="grid gap-2 sm:grid-cols-4">
            <select className={control} aria-label="语义连接" value={semanticServer} disabled={busy}
              onChange={event => { setSemanticServer(event.target.value); setSemanticNote(""); }}>
              <option value="">选择 DataLink 连接</option>
              {semanticServers.map(server => <option key={server.id} value={server.id}>{server.name}</option>)}
            </select>
            <input className={control} aria-label="业务概念" placeholder="输入业务概念或关联问题" value={semanticQuery}
              disabled={busy} onChange={event => { setSemanticQuery(event.target.value); setSemanticNote(""); }} />
            <select className={control} aria-label="查询范围" value={semanticFocus} disabled={busy}
              onChange={event => { setSemanticFocus(event.target.value); setSemanticNote(""); }}>
              <option value="join_paths">JOIN 路径</option>
              <option value="schema">业务实体与字段</option>
              <option value="data_profile">数据画像</option>
              <option value="">综合查询</option>
            </select>
            <button className={button} disabled={busy || !semanticServer || !semanticQuery.trim()}
              onClick={() => void perform(async () => {
                const result = await configApi.exploreDatalink(semanticServer, {
                  query: semanticQuery.trim(), focus: semanticFocus, maxNodes: 30, maskCredential: true,
                });
                setSemanticNote(`服务 ${result.server.name}\n问题 ${semanticQuery.trim()}\n查询范围 ${semanticFocus || "综合"}\n\n${result.result}`.slice(0, 16000));
              })}>查找业务关系</button>
          </div>}
          {semanticNote && <details open><summary>用于核对契约的语义证据</summary>
            <pre className="max-h-72 overflow-auto whitespace-pre-wrap bg-surface-subtle p-3 text-xs">{semanticNote}</pre>
          </details>}
        </section>
        <section className="grid gap-3 rounded-xl border border-border bg-surface p-4">
          <div className="flex items-center justify-between gap-2">
            <h2 className="font-semibold">任务契约</h2>
            <button className={button} disabled={busy || !leftTable} onClick={fillTemplate}>从选定表生成契约</button>
          </div>
          <textarea aria-label="契约 JSON" rows={12} className={control + " font-mono"} value={contract}
            disabled={busy} onChange={event => { setContract(event.target.value); resetResult(); }} />
          <label className="grid gap-1 text-sm">候选 SQL（可选）
            <textarea className={control + " font-mono"} rows={3} value={candidate} disabled={busy}
              onChange={event => { setCandidate(event.target.value); resetResult(); }} />
          </label>
          <div className="flex flex-wrap gap-2">
            <button className={button} disabled={busy || !left || !contract} onClick={() => void execute("preflight")}>预检</button>
            <button className={button + " bg-primary text-white"} disabled={busy || !left || !contract}
              onClick={() => void execute("run")}>执行并预览</button>
            <button className={button} disabled={busy || !left || !contract}
              onClick={() => enqueue(() => ({ dataset: left, right_dataset: right && right !== left ? right : null,
                contract: JSON.parse(contract), candidate: candidate.trim() || null, input_revision: revision || null }))}>
              后台执行并提交审批</button>
          </div>
          <label className="grid gap-1 text-sm">执行结果保存到
            <select className={control} value={sessionId} disabled={busy} onChange={event => setSessionId(event.target.value)}>
              <option value="">新会话</option>
              {sessions.map(session => <option key={session.id} value={session.id}>{session.title ?? session.id}</option>)}
            </select>
          </label>
          <label className="flex gap-2 text-sm"><input type="checkbox" checked={captureFull} disabled={busy}
            onChange={event => setCaptureFull(event.target.checked)} />保存完整查询结果或完整对账差异（最多 10,000 行、4 MB）</label>
          {error && <p role="alert" className="text-sm text-red-700">{error}</p>}
        </section>
        {report && <section role="status" className="grid gap-3 rounded-xl border border-border bg-surface p-4">
          <h2 className="font-semibold">{statuses[report.status] ?? report.status}</h2>
          {report.next_action && nextActions[report.next_action] &&
            <p className="text-sm">{nextActions[report.next_action]}</p>}
          {Boolean(report.resumed_stages?.length) && <p className="text-sm text-muted">
            已复用同一数据版本的检查结果（{report.resumed_stages?.map(stage =>
              stage === "inputs" ? "输入与关联检查" : "输出质量检查").join("、")}）。
          </p>}
          {Boolean(report.mapping_suggestions?.length) && <ul className="list-disc pl-5 text-sm">
            {report.mapping_suggestions?.map(item => <li key={item.output}>
              {item.relation}.{item.missing_column} 可核对 {item.candidate_columns.join("、")}
            </li>)}
          </ul>}
          {report.source_captures && <div className="grid gap-2 sm:grid-cols-2">
            <CaptureDetails label="左侧输入" capture={report.source_captures.left} />
            <CaptureDetails label="右侧输入" capture={report.source_captures.right} />
          </div>}
          {report.sessionId && <Link className="text-sm underline" href={`/data-tasks?session=${encodeURIComponent(report.sessionId)}`}>打开会话与执行记录</Link>}
          {report.result_export_blocked && <p className="text-sm text-muted">完整结果超出保存上限，只保存了预览。</p>}
          {report.artifacts?.map(artifact => <div key={artifact.id} className="flex flex-wrap gap-3 text-sm">
            <span>{artifact.name}</span>
            {artifact.type === "table" && ["csv", "xlsx"].map(format => <a key={format} className="underline"
              href={`/api/v1/artifacts/${artifact.id}/download?format=${format}`}>{format.toUpperCase()}</a>)}
            {artifact.type === "file" && <>
              <a className="underline" href={`/api/v1/artifacts/${artifact.id}/download`}>下载</a>
              <button className="underline disabled:opacity-50" type="button" disabled={busy}
                onClick={() => void perform(async () => {
                  await configApi.promoteArtifact(artifact.id);
                  setInfo(`已将 ${artifact.name} 保存到工作区文件。`);
                })}>保存到工作区</button>
            </>}
          </div>)}
          {report.preview && <>
            <div className="flex flex-wrap items-center gap-2">
              <input aria-label="筛选预览行" placeholder="筛选预览行" className={control + " max-w-xs"}
                value={filter} onChange={event => setFilter(event.target.value)} />
              <button className={button} disabled={!visibleRows.length} onClick={exportPreview}>导出当前预览 CSV</button>
              <span className="text-sm text-muted">{visibleRows.length} / {report.preview.rows.length} 行
                {report.preview.limited ? " · 原结果还有更多行" : ""}</span>
            </div>
            <div className={dataTableShellClass}><table className={dataTableClass}>
              <thead><tr className={dataTableHeadClass}>{report.preview.columns.map((name, index) =>
                <th className="border-b border-border p-2" key={name}
                  aria-sort={sort?.columnIndex === index ? (sort.direction === "asc" ? "ascending" : "descending") : "none"}>
                  <button type="button" onClick={() => setSort(old => ({
                    columnIndex: index, direction: old?.columnIndex === index && old.direction === "asc" ? "desc" : "asc",
                  }))}>{name}{sort?.columnIndex === index ? (sort.direction === "asc" ? " ↑" : " ↓") : ""}</button>
                </th>)}</tr></thead>
              <tbody>{visibleRows.map((row, index) => <tr className={dataTableRowClass} key={index}>{row.map((value, column) =>
                <td className="border-b border-border p-2" key={column}>{value == null ? "NULL" : String(value)}</td>)}</tr>)}</tbody>
            </table></div>
          </>}
          {report.sql && <details><summary className="cursor-pointer text-sm">生成的 SQL</summary>
            <pre className="overflow-auto rounded-lg bg-surface-subtle p-3 text-xs">{report.sql}</pre>
          </details>}
          <details><summary className="cursor-pointer text-sm">校验记录</summary>
            <pre className="overflow-auto rounded-lg bg-surface-subtle p-3 text-xs">{JSON.stringify(
              { ...report, input_revision: undefined, preview: undefined, sql: undefined }, null, 2,
            )}</pre>
          </details>
        </section>}
      </div>
    </main>
  );
}
