"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { dataTableClass, dataTableHeadClass, dataTableRowClass, dataTableShellClass } from "../data-tasks/ui-tokens";
import { filterTableRows, sortTableRows, tableToCsv, type TableSortState } from "../data-tasks/table-rows";

type Catalog = { schema_name: string; table: string; columns: { name: string; type: string }[] };
type Report = { status: string; input_revision?: string; sql?: string; model_calls: number;
  preview?: { columns: string[]; rows: (string | null)[][]; limited: boolean };
  reconciliation?: { counts: Record<string, number> }; };

const control = "w-full rounded-lg border border-border bg-surface px-3 py-2 text-sm";
const button = "rounded-lg border border-border px-3 py-2 text-sm font-semibold disabled:opacity-50";
const statuses: Record<string, string> = {
  PASSED: "校验通过", PREFLIGHT_READY: "输入预检通过", SOURCE_CONTRACT_FAILED: "源表、字段或类型与契约不符",
  INPUT_CONTRACT_FAILED: "输入范围未通过校验", JOIN_DATA_CONTRACT_FAILED: "关联校验未通过",
  RECONCILIATION_INPUT_FAILED: "对账业务键或输入行数未通过", RECONCILIATION_MISMATCH: "存在超出阈值的差异",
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

export default function DataOperationsPage() {
  const [datasets, setDatasets] = useState<string[]>([]);
  const [left, setLeft] = useState("");
  const [right, setRight] = useState("");
  const [tables, setTables] = useState<Catalog[]>([]);
  const [rightTables, setRightTables] = useState<Catalog[]>([]);
  const [leftTable, setLeftTable] = useState("");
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

  useEffect(() => {
    api("datasets").then(data => setDatasets(data.datasets)).catch(error => setError(error.message));
  }, []);
  useEffect(() => {
    let active = true;
    setTables([]);
    setLeftTable("");
    if (left) api("catalog?dataset=" + encodeURIComponent(left)).then(data => {
      if (active) setTables(data.tables);
    }).catch(error => { if (active) setError(error.message); });
    return () => { active = false; };
  }, [left]);
  useEffect(() => {
    let active = true;
    setRightTables([]);
    setRightTable("");
    if (right) api("catalog?dataset=" + encodeURIComponent(right)).then(data => {
      if (active) setRightTables(data.tables);
    }).catch(error => { if (active) setError(error.message); });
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
    const value = target ? {
      task: "reconciliation", left: reference(base), right: reference(target),
      keys: [{ left: "", right: "" }],
      comparisons: { value: { left: "", right: "" } },
    } : {
      ...reference(base),
      fields: Object.fromEntries(safeColumns.slice(0, 64).map(item => [item.name.toLowerCase(), { source: item.name }])),
    };
    resetResult();
    setError(target ? "请在契约中填写双方业务键和比较字段。" : "");
    setContract(JSON.stringify(value, null, 2));
  }

  async function execute(action: "preflight" | "run") {
    await perform(async () => {
      setReport(null);
      setFilter("");
      setSort(null);
      const input = JSON.parse(contract);
      const data: Report = await api(action, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          dataset: left, right_dataset: right && right !== left ? right : null, contract: input,
          candidate: candidate.trim() || null, ...(action === "run" && revision ? { input_revision: revision } : {}),
          preview_limit: action === "run" ? 20 : 0,
        }),
      });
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
        <section className="grid gap-3 rounded-xl border border-border bg-surface p-4" aria-labelledby="inputs">
          <h2 id="inputs" className="font-semibold">选择或上传数据</h2>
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
            <label className="grid gap-1 text-sm">左侧数据集
              <select className={control} disabled={busy} value={left} onChange={event => { setLeft(event.target.value); resetResult(); }}>
                <option value="">选择数据集</option>
                {datasets.map(name => <option key={name}>{name}</option>)}
              </select>
            </label>
            <label className="grid gap-1 text-sm">右侧数据集（可选）
              <select className={control} disabled={busy} value={right} onChange={event => { setRight(event.target.value); resetResult(); }}>
                <option value="">同一数据集</option>
                {datasets.map(name => <option key={name}>{name}</option>)}
              </select>
            </label>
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
          </div>
          {error && <p role="alert" className="text-sm text-red-700">{error}</p>}
        </section>
        {report && <section role="status" className="grid gap-3 rounded-xl border border-border bg-surface p-4">
          <h2 className="font-semibold">{statuses[report.status] ?? report.status}</h2>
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
