import { EventType, type BaseEvent } from "@ag-ui/client";
import { LocalArtifactService } from "@datafoundry/artifacts";
import type { ArtifactSummary } from "@datafoundry/contracts";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, rmdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "dotenv";
import type { ConfigApiContext } from "./routes/types.js";

type Context = Required<ConfigApiContext>;
type Row = (string | number | boolean | null)[];
type ContractReport = {
  status: string;
  sql?: string;
  preview?: { columns: string[]; rows: Row[]; limited: boolean };
  reconciliation?: { counts: Record<string, number> };
  result?: { columns: string[]; rows: Row[] };
};
type AttributionReport = {
  metric: string;
  source: string;
  dimension: string;
  baseline_month?: string;
  comparison_month?: string;
  baseline_period?: { start: string; end: string };
  comparison_period?: { start: string; end: string };
  baseline: string;
  comparison: string;
  change: string;
  metric_kind?: "rate" | "additive";
  filters?: { column: string; value: string | null }[];
  contributions?: { positive: ContributionSide; negative: ContributionSide; offset_pct: number | null };
  capture: { mode: string };
  segments: { segment: string | null; baseline: string | null; comparison: string | null; change: string; net_share_pct: number | null;
    baseline_denominator?: string; comparison_denominator?: string; within_pp?: string; mix_pp?: string;
    direction?: keyof typeof contributionDirections; side_share_pct?: number | null }[];
};
type ContributionSide = { total: string; top: { segment: string | null; change: string }[] };
const contributionDirections = { positive: "上升", negative: "下降", unchanged: "持平" } as const;

async function python(path: "/run" | "/snapshot" | "/attribution", payload: Record<string, unknown>, userId: string) {
  const token = process.env.PLATFORM_API_TOKEN || parse(await readFile(
    fileURLToPath(new URL("../../../../.env", import.meta.url)),
  )).PLATFORM_API_TOKEN;
  if (!token) throw new Error("LOCAL_DATA_TOKEN_UNAVAILABLE");
  const response = await fetch(`http://127.0.0.1:8011/v1/contract-runner${path}`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json", "X-Workspace-Owner": userId },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(120_000),
  });
  const data = await response.json();
  if (!response.ok) {
    const detail = typeof data.detail === "string" ? data.detail : "请检查数据集和分析参数";
    if (path === "/attribution" && response.status >= 400 && response.status < 500) {
      throw new Error(`LOCAL_ATTRIBUTION_INPUT:${response.status}:${detail}`);
    }
    throw new Error(typeof data.detail === "string" ? data.detail : "LOCAL_DATA_CONTRACT_INVALID");
  }
  return data;
}

export async function snapshotDatasource(body: Record<string, unknown>, context: Context) {
  if (typeof body.datasourceId !== "string" || typeof body.table !== "string") {
    throw new Error("DATASOURCE_TABLE_REQUIRED");
  }
  const source = {
    user_id: context.userId, workspace_id: context.workspaceId, datasource_id: body.datasourceId,
    signal: AbortSignal.timeout(15_000),
  };
  const schema = await context.dataGateway.inspectSchema(source);
  const table = schema.tables.find(item => item.name === body.table);
  if (!table) throw new Error("DATASOURCE_TABLE_UNAVAILABLE");
  // Use the existing sampler so column masking, table allowlists and row policies are applied.
  const expectedRows = body.expectedRows;
  if (expectedRows !== undefined && (typeof expectedRows !== "number" || !Number.isSafeInteger(expectedRows)
      || expectedRows < 0 || expectedRows > 1000)) {
    throw new Error("SNAPSHOT_INPUT:请输入 0 到 1000 之间的源表行数");
  }
  let data;
  try {
    data = await context.dataGateway.previewTable({
      ...source, table: body.table, limit: expectedRows === undefined ? 1000 : 1001,
      ...(expectedRows !== undefined ? { expected_rows: expectedRows } : {}),
    });
  } catch (error) {
    if (error instanceof Error && error.message.startsWith("SNAPSHOT_ROW_LIMIT:")) {
      throw new Error("SNAPSHOT_INPUT:连接策略的行数上限无法完成完整性校验，请使用样本或完整 DuckDB 文件");
    }
    if (error instanceof Error && error.message.startsWith("SNAPSHOT_ROW_COUNT_MISMATCH:")) {
      const [, expected, actual] = error.message.split(":");
      throw new Error(`SNAPSHOT_INPUT:源表行数与预期不符（预期 ${expected} 行，读取 ${actual} 行），未登记完整快照`);
    }
    throw error;
  }
  if (expectedRows !== undefined && !data.audit_log_id) throw new Error("完整快照缺少审计证据");
  const rows = data.rows.map(row => row.map(value => {
    if (value == null) return null;
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "boolean" || typeof value === "string") return value;
    if (typeof value === "number" && Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value))) {
      return value;
    }
    return typeof value === "object" ? JSON.stringify(value) : String(value);
  }));
  const column_types = Object.fromEntries(table.columns.filter(column => data.columns.includes(column.name))
    .map(column => [column.name, column.type]));
  return python("/snapshot", {
    columns: data.columns, column_types, rows,
    ...(expectedRows !== undefined ? { expected_rows: expectedRows, audit_id: data.audit_log_id,
      result_source: `${body.datasourceId}/${body.table}`.slice(0, 240) } : {}),
  }, context.userId);
}

type RunArtifacts = {
  user_id: string;
  session_id: string;
  run_id: string;
};

async function storeFiles(context: Context, service: LocalArtifactService, owner: RunArtifacts, toolCallId: string,
                          files: ReadonlyArray<readonly [string, string | undefined]>) {
  const artifacts: ArtifactSummary[] = [];
  const temporary = await mkdtemp(join(tmpdir(), "local-data-artifacts-"));
  try {
    for (const [name, text] of files) {
      if (text === undefined) continue;
      const path = join(temporary, name);
      await writeFile(path, text, "utf8");
      artifacts.push(await service.createArtifactFromFile({ ...owner, workspace_id: context.workspaceId,
        type: "file", name, source_path: path, metadata_json: { tool_call_id: toolCallId } }));
    }
  } finally {
    for (const [name] of files) await rm(join(temporary, name), { force: true });
    await rmdir(temporary);
  }
  return artifacts;
}

async function recordLocalRun<T>(context: Context, requested: unknown, options: { title: string; label: string; tool: string },
  execute: (owner: RunArtifacts, toolCallId: string, service: LocalArtifactService) =>
    Promise<{ response: T; status: string; summary: string; artifacts: ArtifactSummary[] }>) {
  const user = { user_id: context.userId };
  const sessionId = typeof requested === "string" && requested ? requested : randomUUID();
  if (requested) context.metadataStore.sessions.get({ ...user, session_id: sessionId });
  else context.metadataStore.sessions.create({ ...user, id: sessionId, title: options.title, title_source: "user" });
  const runId = randomUUID();
  const owner = { ...user, session_id: sessionId, run_id: runId };
  context.metadataStore.runs.create({ ...user, id: runId, session_id: sessionId, status: "running", user_input: options.label });
  const emit = (event: BaseEvent) => context.metadataStore.runEvents.append({ ...owner, event });
  emit({ type: EventType.RUN_STARTED, threadId: sessionId, runId });
  const toolCallId = randomUUID();
  emit({ type: EventType.TOOL_CALL_START, toolCallId, toolCallName: options.tool });
  context.metadataStore.conversationMessages.append({
    ...owner, id: randomUUID(), role: "user", source: "client", content_text: options.label,
  });
  try {
    const service = new LocalArtifactService(context.metadataStore, context.fileAssetService);
    const { response, status, summary, artifacts } = await execute(owner, toolCallId, service);
    emit({ type: EventType.TOOL_CALL_END, toolCallId });
    emit({ type: EventType.TOOL_CALL_RESULT, toolCallId, messageId: randomUUID(), role: "tool",
      content: JSON.stringify({ status, artifacts }) });
    context.metadataStore.conversationMessages.append({
      ...owner, id: randomUUID(), role: "assistant", source: "agent", content_text: summary,
    });
    context.metadataStore.runs.updateStatus({ ...user, run_id: runId, status: "completed" });
    emit({ type: EventType.RUN_FINISHED, threadId: sessionId, runId });
    return { ...response, sessionId, runId, artifacts };
  } catch (error) {
    const message = error instanceof Error ? error.message : "Local data operation failed.";
    emit({ type: EventType.TOOL_CALL_END, toolCallId });
    emit({ type: EventType.TOOL_CALL_RESULT, toolCallId, messageId: randomUUID(), role: "tool",
      content: JSON.stringify({ error: message }) });
    context.metadataStore.runs.updateStatus({ ...user, run_id: runId, status: "failed", error_message: message });
    emit({ type: EventType.RUN_ERROR, message });
    throw error;
  }
}

export async function runLocalContract(body: Record<string, unknown>, context: Context) {
  const { sessionId, semanticNote, ...input } = body;
  const title = "Data contract";
  const label = typeof input.dataset === "string" ? `${title} · ${input.dataset}` : title;
  return recordLocalRun(context, sessionId, { title, label, tool: "run_data_contract" }, async (owner, toolCallId, service) => {
    const report: ContractReport = await python("/run", input, context.userId);
    const artifacts: ArtifactSummary[] = [];
    const rows = report.result ?? report.preview;
    if (rows) {
      artifacts.push(await service.createArtifact({
        ...owner, type: "table", name: report.result ? "Contract result" : "Contract preview",
        preview_json: { ...rows, row_count: rows.rows.length },
        metadata_json: { tool_call_id: toolCallId, full_result: Boolean(report.result) },
      }));
    }
    const counts = report.reconciliation?.counts;
    if (counts && Object.keys(counts).length) {
      artifacts.push(await service.createChartArtifact({
        ...owner, name: "Reconciliation counts", chartType: "bar",
        points: Object.entries(counts).map(([key, value]) => ({ label: key, value })),
        metadata_json: { tool_call_id: toolCallId },
      }));
    }
    const { result: _full, preview: _preview, ...evidence } = report;
    artifacts.push(...await storeFiles(context, service, owner, toolCallId, [
      ["validation.json", JSON.stringify(evidence, null, 2)], ["generated.sql", report.sql],
      ["contract.json", JSON.stringify({ dataset: input.dataset, right_dataset: input.right_dataset,
        contract: input.contract, candidate: input.candidate, input_revision: input.input_revision }, null, 2)],
      ["semantic-context.txt", typeof semanticNote === "string" ? semanticNote.slice(0, 16000) : undefined],
    ]));
    const { result: _result, ...response } = report;
    return { response, status: report.status, artifacts,
      summary: `Contract execution finished with status ${report.status}. See the attached verification artifacts.` };
  });
}

export async function runLocalAttribution(body: Record<string, unknown>, context: Context) {
  const { sessionId, ...input } = body;
  if (typeof sessionId !== "string" || sessionId.length > 180) {
    throw new Error("LOCAL_ATTRIBUTION_INPUT:422:请选择会话或使用新会话");
  }
  const title = "业务归因分析";
  const label = typeof input.table === "string" ? `${title} · ${input.table.slice(0, 120)}` : title;
  return recordLocalRun(context, sessionId, { title, label, tool: "run_business_attribution" }, async (owner, toolCallId, service) => {
    const report: AttributionReport = await python("/attribution", input, context.userId);
    const rate = report.metric_kind === "rate";
    const contributions = report.contributions;
    const scope = report.filters?.map(item => `${item.column} ${item.value === null ? "为空" : `= ${JSON.stringify(item.value)}`}`).join("；");
    const rows = report.segments.map(row => [row.segment, row.baseline, row.comparison,
      ...(rate ? [row.baseline_denominator, row.comparison_denominator, row.within_pp, row.mix_pp] : []),
      row.change, row.net_share_pct, ...(contributions ? [row.direction ? contributionDirections[row.direction] : null,
        row.side_share_pct ?? null] : []), ...(scope ? [scope] : [])]);
    const baseline = report.baseline_period ? `${report.baseline_period.start} 至 ${report.baseline_period.end}` : report.baseline_month;
    const comparison = report.comparison_period ? `${report.comparison_period.start} 至 ${report.comparison_period.end}` : report.comparison_month;
    const columns = ["分组", `基期 ${baseline}${rate ? "（%）" : ""}`, `对比期 ${comparison}${rate ? "（%）" : ""}`,
      ...(rate ? ["基期分母", "对比期分母", "组内比率贡献（百分点）", "分组占比贡献（百分点）", "净贡献（百分点）"] : ["变化量"]),
      "净贡献占比（%）", ...(contributions ? ["分组方向", "同向贡献占比（%）"] : []), ...(scope ? ["业务范围"] : [])];
    const metadata = { tool_call_id: toolCallId, source: report.source, metric: report.metric, dimension: report.dimension,
      capture_mode: report.capture.mode, full_result: true };
    const artifacts = [await service.createArtifact({ ...owner, type: "table", name: "归因分组明细",
      preview_json: { columns, rows, row_count: rows.length, xlsx_preserve_text: true }, metadata_json: metadata })];
    const chartRows = contributions ? [...contributions.positive.top, ...contributions.negative.top] : report.segments.slice(0, 12);
    const points = chartRows.map(row => ({ label: row.segment ?? "（维度缺失）", value: Number(row.change) }))
      .filter(point => Number.isFinite(point.value));
    if (points.length) artifacts.push(await service.createChartArtifact({ ...owner,
      name: contributions ? "主要分组贡献（增减各最多 5 项）" : "分组变化量（最多 12 项）", chartType: "bar",
      points, ...(rate ? { unit: "百分点" } : {}), metadata_json: metadata }));
    const { segments: _segments, ...summaryReport } = report;
    artifacts.push(...await storeFiles(context, service, owner, toolCallId, [
      ["attribution.json", JSON.stringify({ input, report: summaryReport }, null, 2)],
    ]));
    const captureNote = report.capture.mode === "sample" ? " 当前结果来自样本。"
      : report.capture.mode === "unverified" ? " 当前快照证据不可用。" : "";
    const references = artifacts.map(({ id, name, type }) => ({ id, name, type, run_id: owner.run_id, tool_call_id: toolCallId }));
    const magnitude = rate ? "%" : "";
    const unit = rate ? " 个百分点" : "";
    const balance = contributions ? ` 上升贡献 ${contributions.positive.total}${unit}，下降贡献 ${contributions.negative.total}${unit}。` : "";
    return { response: report, status: "PASSED", artifacts: references,
      summary: `${report.source} 的${report.metric}从 ${report.baseline}${magnitude} 变为 ${report.comparison}${magnitude}，净变化 ${report.change}${unit}。${balance}${captureNote}${scope ? ` 业务范围 ${scope}。` : ""}详见归因分组明细。` };
  });
}
