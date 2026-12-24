import { strict as assert } from "node:assert";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import type { IncomingMessage } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { test } from "node:test";
import yauzl, { type Entry } from "yauzl";
import { LocalDataGateway } from "@datafoundry/data-gateway";
import { LocalFileAssetService } from "@datafoundry/files";
import { LocalKnowledgeService } from "@datafoundry/knowledge";
import { createMetadataStore, createVerifiedTestIdentity } from "@datafoundry/metadata";
import { runLocalContract, snapshotDatasource } from "./local-contracts.js";
import { handleConfigApiRequest } from "./config-api.js";
import { RunCancelRegistry } from "./run-cancel-registry.js";

test("native sessions store engineering runs, replay events and artifacts", async t => {
  const root = mkdtempSync(join(tmpdir(), "local-contract-test-"));
  const metadataStore = createMetadataStore({ database_path: join(root, "metadata.sqlite") });
  const { userId, workspaceId } = createVerifiedTestIdentity(metadataStore);
  const fileAssetService = new LocalFileAssetService(metadataStore, { storageRoot: join(root, "files") });
  const dataGateway = new LocalDataGateway(metadataStore);
  const context = {
    metadataStore, userId, workspaceId, dataGateway, fileAssetService,
    knowledgeService: {} as LocalKnowledgeService, runCancelRegistry: new RunCancelRegistry(),
  };
  const oldToken = process.env.PLATFORM_API_TOKEN;
  process.env.PLATFORM_API_TOKEN = "fixture-token";
  t.after(() => {
    if (oldToken === undefined) delete process.env.PLATFORM_API_TOKEN;
    else process.env.PLATFORM_API_TOKEN = oldToken;
    metadataStore.close();
    rmSync(root, { recursive: true, force: true });
  });
  t.mock.method(globalThis, "fetch", async (url: string, init?: RequestInit) => {
    assert.equal(new Headers(init?.headers).get("X-Workspace-Owner"), userId);
    if (url.endsWith("/snapshot")) {
      assert.deepEqual(JSON.parse(String(init?.body)).rows, [[1, "redacted"]]);
      return Response.json({ dataset: "snapshot.duckdb", rows: 1, sample: true });
    }
    return Response.json({
      status: "PASSED", sql: "SELECT 1", result: { columns: ["id"], rows: [["1"], ["2"]] },
      reconciliation: { counts: { MATCHED: 2, MISMATCH: 0 } },
    });
  });
  t.mock.method(dataGateway, "inspectSchema", async () => ({ tables: [{ name: "records", columns: [] }] }));
  t.mock.method(dataGateway, "previewTable", async () => ({ columns: ["id", "secret"], rows: [[1, "redacted"]], row_count: 1 }));
  assert.equal((await snapshotDatasource({ datasourceId: "source", table: "records" }, context)).rows, 1);
  const outcome = await runLocalContract({ dataset: "test.duckdb", capture_full_result: true }, context);
  assert.equal(outcome.artifacts.length, 5);
  assert.equal(metadataStore.runs.get({ user_id: userId, run_id: outcome.runId }).status, "completed");
  assert.equal(metadataStore.runEvents.listByRun({ user_id: userId, run_id: outcome.runId }).length, 5);
  assert.equal(metadataStore.artifacts.listBySession({ user_id: userId, session_id: outcome.sessionId }).length, 5);
});

test("checked captures use the native row boundary, audit and masking", async t => {
  const root = mkdtempSync(join(tmpdir(), "checked-snapshot-"));
  const metadataStore = createMetadataStore({ database_path: join(root, "metadata.sqlite") });
  const { userId, workspaceId } = createVerifiedTestIdentity(metadataStore);
  const fileAssetService = new LocalFileAssetService(metadataStore, { storageRoot: join(root, "files") });
  const dataGateway = new LocalDataGateway(metadataStore, { defaultLimit: 5, maxLimit: 5, timeoutMs: 5000 });
  const context = { metadataStore, userId, workspaceId, dataGateway, fileAssetService,
    knowledgeService: {} as LocalKnowledgeService, runCancelRegistry: new RunCancelRegistry() };
  const file = join(root, "catalog.csv");
  writeFileSync(file, "sku,contact\n1,private@example.invalid\n2,private@example.invalid\n");
  await dataGateway.registerDataSource({
    user_id: userId, id: "catalog", name: "Catalog", type: "csv",
    config: { file_path: file, table_name: "inventory", maskFields: ["contact"] },
  });
  const oldToken = process.env.PLATFORM_API_TOKEN;
  process.env.PLATFORM_API_TOKEN = "fixture-token";
  t.after(() => {
    if (oldToken === undefined) delete process.env.PLATFORM_API_TOKEN;
    else process.env.PLATFORM_API_TOKEN = oldToken;
    metadataStore.close();
    rmSync(root, { recursive: true, force: true });
  });
  const forwarded = t.mock.method(globalThis, "fetch", async (_url: string, init?: RequestInit) => {
    const body = JSON.parse(String(init?.body));
    assert.equal(body.expected_rows, 2);
    assert.equal(body.rows.length, 2);
    assert.deepEqual(body.rows.map((row: unknown[]) => row[1]), ["[MASKED]", "[MASKED]"]);
    assert.match(body.audit_id, /^[0-9a-f-]{36}$/u);
    return Response.json({ rows: 2, sample: false });
  });
  const input = { datasourceId: "catalog", table: "inventory" };
  await assert.rejects(snapshotDatasource({ ...input, expectedRows: 1 }, context), /源表行数与预期不符/u);
  await assert.rejects(snapshotDatasource({ ...input, expectedRows: 3 }, context), /源表行数与预期不符/u);
  await assert.rejects(snapshotDatasource({ ...input, expectedRows: 5 }, context), /行数上限/u);
  assert.equal(forwarded.mock.callCount(), 0);
  assert.equal((await snapshotDatasource({ ...input, expectedRows: 2 }, context)).sample, false);
  assert.equal(forwarded.mock.callCount(), 1);
});

test("attribution archives one execution and exports exact amounts to CSV and XLSX", async t => {
  const root = mkdtempSync(join(tmpdir(), "local-attribution-"));
  const metadataStore = createMetadataStore({ database_path: join(root, "metadata.sqlite") });
  const { userId, workspaceId } = createVerifiedTestIdentity(metadataStore);
  const context = { metadataStore, userId, workspaceId, dataGateway: new LocalDataGateway(metadataStore),
    fileAssetService: new LocalFileAssetService(metadataStore, { storageRoot: join(root, "files") }),
    knowledgeService: {} as LocalKnowledgeService, runCancelRegistry: new RunCancelRegistry() };
  const oldToken = process.env.PLATFORM_API_TOKEN;
  process.env.PLATFORM_API_TOKEN = "fixture-token";
  t.after(() => {
    if (oldToken === undefined) delete process.env.PLATFORM_API_TOKEN;
    else process.env.PLATFORM_API_TOKEN = oldToken;
    metadataStore.close();
    rmSync(root, { recursive: true, force: true });
  });
  const amount = "900000000000000000000000000000.65";
  const report = { metric: "求和 · demand", dimension: "zone", source: "main.energy", baseline_month: "2026-01-01",
    comparison_month: "2026-02-01", baseline: "900000000000000000000000000000.35", comparison: amount,
    change: "0.30", capture: { mode: "sample" }, input_revision: "fixture-revision",
    coverage: { comparison: { observed_days: 2, contributing_days: 1, excluded_rows: 1 } },
    segments: [{ segment: "=branch", baseline: "0.00", comparison: amount, change: "0.30", net_share_pct: 100 }] };
  const forwarded = t.mock.method(globalThis, "fetch", async (url: string, init?: RequestInit) => {
    assert.match(url, /\/attribution$/u);
    assert.equal(new Headers(init?.headers).get("X-Workspace-Owner"), userId);
    const { denominator_column, ...input } = JSON.parse(String(init?.body));
    assert.deepEqual(input, { dataset: "energy.duckdb", table: "energy" });
    if (denominator_column) return Response.json({ ...report, metric_kind: "rate", baseline: "34", comparison: "66", change: "32",
      filters: [{ column: "network", value: null }],
      baseline_period: { start: "2026-01-05", end: "2026-01-11" }, comparison_period: { start: "2026-01-12", end: "2026-01-18" },
      contributions: { positive: { total: "46", top: [{ segment: "A", change: "46" }] },
        negative: { total: "-14", top: [{ segment: "B", change: "-14" }] }, offset_pct: 30.43 },
      segments: [{ segment: "A", baseline: "90", comparison: "80", baseline_denominator: "20", comparison_denominator: "80",
        within_pp: "-5", mix_pp: "51", change: "46", net_share_pct: 143.75, direction: "positive", side_share_pct: 100 },
        { segment: "B", baseline: "20", comparison: "10", change: "-14", net_share_pct: -43.75, direction: "negative", side_share_pct: 100 }] });
    return Response.json(report);
  });
  const request = (method: string, url: string, input?: object) => handleConfigApiRequest(
    Object.assign(Readable.from(input ? [Buffer.from(JSON.stringify(input))] : []), { method, url }) as IncomingMessage,
    url.split("?")[0]!, context,
  );
  const route = "/api/v1/local-contracts/attribution";
  const input = { dataset: "energy.duckdb", table: "energy" };
  assert.equal((await request("POST", route, { ...input, sessionId: "missing" }))?.status, 404);
  assert.equal(forwarded.mock.callCount(), 0);
  const result = await request("POST", route, { ...input, sessionId: "" });
  assert.equal(result?.status, 200);
  const saved = (result?.body as { data: { sessionId: string; runId: string; artifacts: { type: string; id: string }[] } }).data;
  assert.equal(forwarded.mock.callCount(), 1);
  assert.deepEqual(saved.artifacts.map(item => item.type), ["table", "chart", "file"]);
  assert.equal(metadataStore.runs.get({ user_id: userId, run_id: saved.runId }).status, "completed");
  const table = `/api/v1/artifacts/${saved.artifacts[0]!.id}/download`;
  const csv = await request("GET", `${table}?format=csv`);
  assert.equal(csv?.status, 200);
  assert.ok(String(csv?.body).includes(`'=branch,0.00,${amount},0.30,100`));
  const xlsx = await request("GET", `${table}?format=xlsx`);
  assert.equal(xlsx?.status, 200);
  assert.ok(Buffer.isBuffer(xlsx?.body));
  const xml = await workbookXml(xlsx.body);
  assert.ok(xml.includes(amount));
  assert.doesNotMatch(xml, /<f[> ]/u);
  const evidence = await request("GET", `/api/v1/artifacts/${saved.artifacts[2]!.id}/download`);
  const archive = JSON.parse(String(evidence?.body));
  assert.equal(archive.report.capture.mode, "sample");
  assert.equal(archive.report.input_revision, "fixture-revision");
  assert.deepEqual(archive.report.coverage, report.coverage);
  assert.equal(archive.input.dataset, "energy.duckdb");
  const second = await request("POST", route, { ...input, denominator_column: "total", sessionId: saved.sessionId });
  const savedRate = (second?.body as { data: typeof saved }).data;
  assert.equal(savedRate.sessionId, saved.sessionId);
  const rateCsv = await request("GET", `/api/v1/artifacts/${savedRate.artifacts[0]!.id}/download?format=csv`);
  assert.match(String(rateCsv?.body), /基期 2026-01-05 至 2026-01-11（%）/u);
  assert.match(String(rateCsv?.body), /对比期 2026-01-12 至 2026-01-18（%）/u);
  assert.match(String(rateCsv?.body), /业务范围/u);
  assert.match(String(rateCsv?.body), /network 为空/u);
  assert.match(String(rateCsv?.body), /组内比率贡献（百分点）,分组占比贡献（百分点）,净贡献（百分点）/u);
  assert.match(String(rateCsv?.body), /净贡献占比（%）,分组方向,同向贡献占比（%）/u);
  assert.match(String(rateCsv?.body), /A,90,80,20,80,-5,51,46,143\.75,上升,100/u);
  const preview = await request("GET", `/api/v1/artifacts/${savedRate.artifacts[1]!.id}/preview`);
  assert.deepEqual((preview?.body as { data: { points: unknown[] } }).data.points,
    [{ label: "A", value: 46 }, { label: "B", value: -14 }]);
  assert.equal(forwarded.mock.callCount(), 2);
});

function workbookXml(buffer: Buffer): Promise<string> {
  return new Promise((resolve, reject) => yauzl.fromBuffer(buffer, { lazyEntries: true }, (error, zip) => {
    if (error || !zip) { reject(error ?? new Error("Missing XLSX")); return; }
    const parts: Buffer[] = [];
    zip.on("error", reject);
    zip.on("end", () => resolve(Buffer.concat(parts).toString("utf8")));
    zip.on("entry", (entry: Entry) => {
      if (!/^xl\/(?:sharedStrings|worksheets\/sheet1)\.xml$/u.test(entry.fileName)) { zip.readEntry(); return; }
      zip.openReadStream(entry, (streamError, stream) => {
        if (streamError || !stream) { reject(streamError ?? new Error("Missing worksheet XML")); return; }
        stream.on("error", reject);
        stream.on("data", chunk => parts.push(chunk));
        stream.on("end", () => zip.readEntry());
      });
    });
    zip.readEntry();
  }));
}
