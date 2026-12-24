import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createServer as createApiServer } from "../apps/api/dist/server.js";
import { createTaskStateRuntime } from "../packages/agent-runtime/dist/index.js";
import { LocalDataGateway } from "../packages/data-gateway/dist/index.js";
import { createMetadataStore } from "../packages/metadata/dist/index.js";
import { createAuthenticatedTestClient } from "./lib/authenticated-test-client.mjs";

const root = mkdtempSync(join(tmpdir(), "open-data-foundry-server-datasources-e2e-"));
process.env.AUTH_SESSION_SECRET = "server-datasources-e2e-session-secret-32b!";
process.env.AUTH_PUBLIC_BASE_URL = "http://127.0.0.1:3000";
process.env.AUTH_EMAIL_DELIVERY = "test";
process.env.AUTH_REGISTRATION_MODE = "open";
process.env.STORAGE_ROOT_DIR = root;
process.env.MASTRA_STORAGE_PATH = join(root, "mastra.sqlite");
process.env.EMBEDDING_API_KEY = "";

const configured = process.env.ODA_E2E_CONFIG ? JSON.parse(readFileSync(process.env.ODA_E2E_CONFIG, "utf8")) : [];
assert(Array.isArray(configured), "Connector validation config must be an array");
const local = process.argv.includes("--local-fixtures") ? await localTargets(process.argv.includes("--extra")) : [];
const search = process.argv.includes("--search") ? await searchTargets() : [];
const warehouse = process.argv.includes("--warehouse") ? [await trinoTarget()] : [];
const mysqlSettings = { host: "127.0.0.1", database: "connector_check" };
const mysqlFixtures = await Promise.all([
  ...(process.argv.includes("--mariadb") ? [prepareTarget("mariadb", () => mysqlFamilyTarget("mariadb",
    { ...mysqlSettings, port: 13319, username: "connector_check" }, { password: "local-fixture-only" }))] : []),
  ...(process.argv.includes("--tidb") ? [prepareTarget("tidb", () => mysqlFamilyTarget("tidb", { ...mysqlSettings, port: 14008, username: "root" }))] : []),
  ...(process.argv.includes("--doris") ? [prepareTarget("doris", () => mysqlFamilyTarget("doris", { ...mysqlSettings, port: 19038, username: "root" }))] : []),
  ...(process.argv.includes("--starrocks") ? [prepareTarget("starrocks", () => mysqlFamilyTarget("starrocks", { ...mysqlSettings, port: 19039, username: "root" }))] : []),
]);
const presto = process.argv.includes("--presto") ? [{ type: "presto", fixture: true,
  settings: { host: "127.0.0.1", port: 18089, catalog: "connector_check", schema: "tiny", username: "connector_check" },
  table: "nation", sql: "SELECT * FROM nation", maskFields: ["name"] }] : [];
const tlsOnly = process.argv.includes("--postgres-tls") ? [await prepareTarget("postgresql", postgresTlsTarget)] : [];
const access = process.argv.includes("--access") ? [await prepareTarget("access", async () => {
  assert(process.env.ODA_E2E_ACCESS_FILE, "Set the Access fixture file path");
  return { type: "access", fixture: true, settings: { path: process.env.ODA_E2E_ACCESS_FILE },
    table: "connector_validation", sql: "SELECT * FROM connector_validation",
    explicitLimitSql: "SELECT TOP 100 * FROM connector_validation", maskFields: ["private_note"] };
})] : [];
const spark = process.argv.includes("--spark") ? [{ type: "spark", fixture: true,
  settings: { host: "127.0.0.1", port: 11008, schema: "connector_check", username: "connector_check" },
  table: "connector_validation", sql: "SELECT * FROM connector_validation", maskFields: ["private_note"] }] : [];
const sqlserver = process.argv.includes("--sqlserver")
  ? [await prepareTarget("sqlserver", sqlServerFixtureTarget)] : [];
const oceanbase = process.argv.includes("--oceanbase")
  ? [await prepareTarget("oceanbase", () => mysqlFamilyTarget("oceanbase",
    { ...mysqlSettings, port: 12881, username: "root@test" }, { password: "Local-ObFixture-2026!" }))] : [];
const oracle = process.argv.includes("--oracle") ? [await prepareTarget("oracle", oracleFixtureTarget)] : [];
const targets = [
  serverTarget("postgresql", "PG", {
    schema: env("ODA_E2E_PG_SCHEMA") ?? "public",
    sql: env("ODA_E2E_PG_SQL") ?? "SELECT 1 AS value"
  }),
  serverTarget("mysql", "MYSQL", {
    sql: env("ODA_E2E_MYSQL_SQL") ?? "SELECT 1 AS value"
  }),
  serverTarget("clickhouse", "CLICKHOUSE", {
    secure: booleanEnv("ODA_E2E_CLICKHOUSE_SECURE"),
    sql: env("ODA_E2E_CLICKHOUSE_SQL") ?? "SELECT 1 AS value"
  })
].filter((target) => target.enabled).concat(local, search, warehouse, mysqlFixtures, presto, tlsOnly, access, spark, sqlserver, oceanbase, oracle, configured);

if (targets.length === 0 && !process.argv.includes("--require-all")) {
  console.log(
    "Server datasource E2E skipped: no connector targets configured."
  );
  process.exit(0);
}

const metadataStore = createMetadataStore({
  database_path: join(root, "metadata.sqlite"),
  secret_master_key: "server-datasources-e2e-master-key"
});
const taskStateRuntime = await createTaskStateRuntime(join(root, "task-state.sqlite"));
const dataGateway = new LocalDataGateway(metadataStore);
const types = new Set((await dataGateway.supportTypes()).filter(item => item.enabled).map(item => item.name));
const seen = new Set();
for (const target of targets) {
  assert(types.has(target.type) && !seen.has(target.type), "Each target must use a supported, unique connector type");
  assert(target.setupError || (target.settings && typeof target.settings === "object" && typeof target.sql === "string" && target.sql.trim()),
    `Missing settings or read-only probe for ${target.type}`);
  seen.add(target.type);
}
const pending = [...types].filter(type => !seen.has(type));
const server = await createApiServer({ metadataStore, taskStateRuntime });
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const address = server.address();
assert(address && typeof address === "object");
const baseUrl = `http://127.0.0.1:${address.port}`;
const client = createAuthenticatedTestClient({ baseUrl });
const identity = await client.registerAndLogin({ displayName: "Server Datasources E2E" });
const { userId, workspaceId } = identity;

try {
  const results = [];
  for (const target of targets) {
    const operations = [];
    if (target.setupError) {
      results.push({ type: target.type, status: "failed", stage: "fixture-setup", code: target.setupError, operations });
      continue;
    }
    try {
      await verifyTarget(target, operations);
      results.push({ type: target.type, status: "passed", operations });
    } catch {
      results.push({ type: target.type, status: "failed", operations });
    }
  }
  const withoutPreview = targets.filter(target => !target.setupError && !target.table).map(target => target.type);
  const report = { results, unconfigured: pending, withoutPreview };
  if (process.env.ODA_E2E_REPORT) writeFileSync(process.env.ODA_E2E_REPORT, JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
  if (results.some(target => target.status === "failed") ||
      (process.argv.includes("--require-all") && (pending.length || withoutPreview.length))) {
    process.exitCode = 1;
  }
} finally {
  await closeHttpServer(server);
  await taskStateRuntime.close();
}

async function prepareTarget(type, seed) {
  try { return await seed(); }
  catch (error) {
    const code = typeof error?.code === "string" && /^[A-Z0-9_]{1,60}$/u.test(error.code) ? error.code : "SETUP_FAILED";
    return { type, setupError: code };
  }
}

async function verifyTarget(target, operations) {
  const datasourceId = `e2e-${target.type}`;
  const created = await requestJson("/api/v1/datasources", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      id: datasourceId,
      name: `E2E ${target.type}`,
      type: target.type,
      settings: target.settings,
      credentials: target.credentials ?? {},
      ...(target.maskFields ? { maskFields: target.maskFields } : {}),
      ...(target.fixture && target.table ? { introspection: { tableAllowlist: [target.table] } } : {})
    })
  });
  assert.equal(created.response.status, 201, JSON.stringify(created.body));
  if (target.hasSecret !== undefined) assert.equal(created.body.data.hasSecret, target.hasSecret);
  operations.push("register");

  const test = await requestJson(`/api/v1/datasources/${datasourceId}/test`, { method: "POST" });
  assert.equal(test.response.status, 200, JSON.stringify(test.body));
  assert.equal(test.body.data.ok, true);
  operations.push("connect");

  const introspect = await requestJson(`/api/v1/datasources/${datasourceId}/introspect`, { method: "POST" });
  assert.equal(introspect.response.status, 202, JSON.stringify(introspect.body));
  assert.equal(introspect.body.data.status, "completed");

  const schemaResponse = await requestJson(`/api/v1/datasources/${datasourceId}/schema`);
  assert.equal(schemaResponse.response.status, 200, JSON.stringify(schemaResponse.body));
  assert(Array.isArray(schemaResponse.body.data.tables), `${target.type} schema tables missing`);

  const schema = await dataGateway.inspectSchema({ user_id: userId, workspace_id: workspaceId, datasource_id: datasourceId });
  assert(Array.isArray(schema.tables), `${target.type} inspectSchema failed`);
  if (target.table) assert(schema.tables.some(table => table.name === target.table));
  operations.push("catalog");

  const source = { user_id: userId, workspace_id: workspaceId, datasource_id: datasourceId };
  if (target.table) {
    const preview = await dataGateway.previewTable({ ...source, table: target.table, limit: 1 });
    assert.equal(preview.row_count, 1);
    assertMasked(preview, target.maskFields);
    operations.push("preview");
  }
  if (target.fixture && target.table) {
    const denied = await dataGateway.inspectSchema({ ...source, table_names: ["unlisted_fixture_table"] });
    assert.deepEqual(denied.tables, []);
    operations.push("catalog-allowlist");
  }

  const result = await dataGateway.runSqlReadonly({
    user_id: userId,
    workspace_id: workspaceId,
    datasource_id: datasourceId,
    sql: target.fixture ? target.explicitLimitSql ?? `${target.sql} LIMIT 100` : target.sql,
    limit: 1
  });
  assert.equal(result.row_count, 1);
  assertMasked(result, target.maskFields);
  const audit = metadataStore.sqlAuditLogs.get({ user_id: userId, audit_log_id: result.audit_log_id });
  assert.equal(audit.status, "succeeded");
  assert.equal(audit.row_count, 1);
  operations.push("query-limit-audit");
  await assert.rejects(dataGateway.runSqlReadonly({ ...source, sql: "DELETE FROM connector_validation WHERE 1=0" }), /SQL_BLOCKED/u);
  assert(metadataStore.sqlAuditLogs.listByDataSource(source).some(item => item.status === "blocked"));
  operations.push("readonly-policy");
  if (target.tlsProbe) {
    const { tlsCa: _ca, ...untrusted } = target.settings;
    const id = "e2e-postgresql-untrusted";
    await dataGateway.registerDataSource({ user_id: userId, id, name: "Untrusted TLS fixture", type: "postgresql",
      config: { ...untrusted, ...target.credentials } });
    await assert.rejects(dataGateway.runSqlReadonly({ ...source, datasource_id: id, sql: "SELECT 1" }),
      error => ["DEPTH_ZERO_SELF_SIGNED_CERT", "SELF_SIGNED_CERT_IN_CHAIN", "UNABLE_TO_VERIFY_LEAF_SIGNATURE"].includes(error?.code));
    operations.push("tls-rejects-untrusted-certificate");
  }
  if (target.fixture && target.type === "redis") {
    const fields = await dataGateway.runSqlReadonly({ ...source, sql: "SELECT value, key FROM redis_keys", limit: 1 });
    assert.deepEqual(fields.columns, ["value", "key"]);
    assert.equal(fields.rows[0][0], "[MASKED]");
    operations.push("redis-projection");
  }
}

function assertMasked(result, fields = []) {
  for (const field of fields) {
    const index = result.columns.indexOf(field);
    assert(index >= 0 && result.rows.every(row => row[index] === "[MASKED]"));
  }
}

async function oracleFixtureTarget() {
  const oracle = (await import("oracledb")).default;
  const connectString = "127.0.0.1:11521/FREEPDB1";
  const owner = await oracle.getConnection({ connectString, user: "CONNECTOR_CHECK", password: "LocalOraOwner2026" });
  try {
    await owner.execute("CREATE TABLE connector_validation (id NUMBER PRIMARY KEY, private_note VARCHAR2(40))")
      .catch(error => { if (error.errorNum !== 955) throw error; });
    await owner.execute("MERGE INTO connector_validation dst USING (SELECT 1 id FROM dual UNION ALL SELECT 2 FROM dual) src ON (dst.id = src.id) WHEN NOT MATCHED THEN INSERT (id, private_note) VALUES (src.id, 'fixture')", [], { autoCommit: true });
  } finally { await owner.close(); }
  const password = "LocalOraReader2026";
  const admin = await oracle.getConnection({ connectString, user: "SYSTEM", password: "LocalOraFixture2026" });
  try {
    await admin.execute(`CREATE USER connector_reader IDENTIFIED BY "${password}"`)
      .catch(error => { if (error.errorNum !== 1920) throw error; });
    await admin.execute("GRANT CREATE SESSION TO connector_reader");
    await admin.execute("GRANT SELECT ON CONNECTOR_CHECK.connector_validation TO connector_reader");
  } finally { await admin.close(); }
  const reader = await oracle.getConnection({ connectString, user: "CONNECTOR_READER", password });
  try {
    await assert.rejects(reader.execute("INSERT INTO CONNECTOR_CHECK.connector_validation SELECT 3,'fixture' FROM dual WHERE 1=0"),
      error => error.errorNum === 1031);
  } finally { await reader.close(); }
  return { type: "oracle", fixture: true, settings: { connectString, username: "CONNECTOR_READER", schema: "CONNECTOR_CHECK" },
    credentials: { password }, table: "CONNECTOR_VALIDATION", sql: "SELECT * FROM CONNECTOR_CHECK.connector_validation",
    explicitLimitSql: "SELECT * FROM CONNECTOR_CHECK.connector_validation WHERE ROWNUM <= 100", maskFields: ["PRIVATE_NOTE"] };
}

async function sqlServerFixtureTarget() {
  const mssql = (await import("mssql")).default;
  const options = { server: "127.0.0.1", port: 11433, options: { encrypt: true, trustServerCertificate: true } };
  const password = "Local-SqlReader-2026!";
  const admin = new mssql.ConnectionPool({ ...options, user: "sa", password: "Local-SqlFixture-2026!" });
  try {
    await admin.connect();
    await admin.request().batch("IF DB_ID(N'connector_check') IS NULL CREATE DATABASE connector_check;");
    await admin.request().batch(`
      IF SUSER_ID(N'connector_reader') IS NULL
        CREATE LOGIN connector_reader WITH PASSWORD = '${password}';
      USE connector_check;
      IF OBJECT_ID(N'dbo.connector_validation', N'U') IS NULL
      BEGIN
        CREATE TABLE dbo.connector_validation (id INT PRIMARY KEY, private_note VARCHAR(40));
        INSERT INTO dbo.connector_validation VALUES (1,'fixture'),(2,'fixture');
      END;
      IF USER_ID(N'connector_reader') IS NULL CREATE USER connector_reader FOR LOGIN connector_reader;
      GRANT SELECT ON dbo.connector_validation TO connector_reader;
    `);
  } finally {
    await admin.close();
  }
  const reader = new mssql.ConnectionPool({ ...options, database: "connector_check", user: "connector_reader", password });
  try {
    await reader.connect();
    await assert.rejects(reader.request().query("INSERT INTO dbo.connector_validation SELECT 3,'fixture' WHERE 1=0"),
      (error) => error.number === 229);
  } finally {
    await reader.close();
  }
  return { type: "sqlserver", fixture: true,
    settings: { host: options.server, port: options.port, database: "connector_check", schema: "dbo",
      username: "connector_reader", trustServerCertificate: true }, credentials: { password },
    table: "connector_validation", sql: "SELECT * FROM dbo.connector_validation",
    explicitLimitSql: "SELECT TOP (100) * FROM dbo.connector_validation", maskFields: ["private_note"] };
}

async function localTargets(includeExtra) {
  const common = { host: "127.0.0.1", database: "connector_check", username: "connector_check" };
  const credentials = { password: "local-fixture-only" };
  const probe = { table: "connector_validation", sql: "SELECT * FROM connector_validation", maskFields: ["private_note"] };
  const pg = await import("pg");
  const postgres = new pg.Client({ ...common, user: common.username, port: 15438, ...credentials });
  await postgres.connect();
  try {
    await postgres.query("CREATE TABLE IF NOT EXISTS connector_validation (id INTEGER PRIMARY KEY, private_note VARCHAR(40))");
    await postgres.query("INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture') ON CONFLICT DO NOTHING");
  } finally { await postgres.end(); }
  const mysql = await import("mysql2/promise");
  const connection = await mysql.createConnection({ host: common.host, database: common.database, user: common.username, port: 13318, ...credentials });
  try {
    await connection.query("CREATE TABLE IF NOT EXISTS connector_validation (id INTEGER PRIMARY KEY, private_note VARCHAR(40))");
    await connection.query("INSERT IGNORE INTO connector_validation VALUES (1,'fixture'),(2,'fixture')");
  } finally { await connection.end(); }
  const redisUrl = "redis://127.0.0.1:16388";
  const redis = (await import("redis")).createClient({ url: redisUrl });
  await redis.connect();
  try { await redis.mSet({ "connector-validation:1": "fixture", "connector-validation:2": "fixture" }); }
  finally { await redis.quit(); }
  const tuples = [[1, "fixture"], [2, "fixture"]];
  const columns = ["id", "private_note"];
  const sqlite = new (await import("node:sqlite")).DatabaseSync(join(root, "fixture.sqlite"));
  sqlite.exec("CREATE TABLE connector_validation (id INTEGER, private_note VARCHAR); INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture')");
  sqlite.close();
  const duckdb = (await import("duckdb")).default;
  const duck = new duckdb.Database(join(root, "fixture.duckdb"));
  try {
    await new Promise((resolve, reject) => duck.exec(
      "CREATE TABLE connector_validation (id INTEGER, private_note VARCHAR); INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture')",
      error => error ? reject(error) : resolve()));
  } finally {
    await new Promise((resolve, reject) => duck.close(error => error ? reject(error) : resolve()));
  }
  writeFileSync(join(root, "fixture.csv"), [columns, ...tuples].map(row => row.join(",")).join("\n"));
  const writeXlsx = (await import("write-excel-file/node")).default;
  await writeXlsx([columns, ...tuples].map(row => row.map(value => ({ value })))).toFile(join(root, "fixture.xlsx"));
  const targets = [
    { type: "sqlite", settings: { path: join(root, "fixture.sqlite") }, ...probe },
    { type: "duckdb", settings: { path: join(root, "fixture.duckdb") }, ...probe },
    { type: "csv", settings: { file_path: join(root, "fixture.csv"), table_name: probe.table }, ...probe },
    { type: "xlsx", settings: { file_path: join(root, "fixture.xlsx"), table_name: probe.table }, ...probe },
    { type: "postgresql", settings: { ...common, port: 15438, schema: "public" }, credentials, ...probe },
    { type: "mysql", settings: { ...common, port: 13318 }, credentials, ...probe },
    { type: "redis", settings: { keyPattern: "connector-validation:*" }, credentials: { url: redisUrl },
      table: "redis_keys", sql: "SELECT * FROM redis_keys", maskFields: ["value"] },
  ];
  if (includeExtra) {
    for (const query of ["CREATE TABLE IF NOT EXISTS connector_validation (id UInt32, private_note String) ENGINE=ReplacingMergeTree ORDER BY id",
      "TRUNCATE TABLE connector_validation",
      "INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture')"]) {
      const response = await fetch("http://127.0.0.1:18128/?database=connector_check", { method: "POST", body: query,
        headers: { "X-ClickHouse-User": common.username, "X-ClickHouse-Key": credentials.password } });
      assert(response.ok, "ClickHouse fixture seed failed");
      await response.text();
    }
    const uri = "mongodb://127.0.0.1:27028";
    const mongo = new (await import("mongodb")).MongoClient(uri);
    try {
      const records = mongo.db(common.database).collection(probe.table);
      await records.updateOne({ id: 1 }, { $set: { private_note: "fixture" } }, { upsert: true });
      await records.updateOne({ id: 2 }, { $set: { private_note: "fixture" } }, { upsert: true });
    } finally { await mongo.close(); }
    targets.push({ type: "clickhouse", settings: { ...common, port: 18128, secure: false }, credentials, ...probe },
      { type: "mongodb", settings: { database: common.database }, credentials: { uri }, ...probe });
  }
  return targets.map(target => ({ ...target, fixture: true }));
}

async function searchTargets() {
  const table = "connector_validation";
  const targets = [];
  for (const [type, port] of [["elasticsearch", 19238], ["opensearch", 19239]]) {
    const node = `http://127.0.0.1:${port}`;
    for (const id of [1, 2]) {
      const response = await fetch(`${node}/${table}/_doc/${id}?refresh=true`, {
        method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ id, private_note: "fixture" }),
        signal: AbortSignal.timeout(10000),
      });
      assert(response.ok, `${type} fixture seed failed`);
      await response.text();
    }
    targets.push({ type, settings: { indexPattern: table }, credentials: { node },
      table, sql: `SELECT * FROM ${table}`, maskFields: ["private_note"] });
  }
  return targets.map(target => ({ ...target, fixture: true }));
}

async function trinoTarget() {
  const host = "127.0.0.1", port = 18088, catalog = "connector_check", schema = "default", username = "connector_check";
  const origin = `http://${host}:${port}`;
  const headers = { "X-Trino-User": username, "X-Trino-Catalog": catalog, "X-Trino-Schema": schema };
  const table = "connector_validation";
  for (const statement of [`DROP TABLE IF EXISTS ${table}`, `CREATE TABLE ${table} (id INTEGER, private_note VARCHAR)`,
    `INSERT INTO ${table} VALUES (1,'fixture'),(2,'fixture')`]) {
    const signal = AbortSignal.timeout(20000);
    let response = await fetch(`${origin}/v1/statement`, { method: "POST", headers, body: statement, signal });
    for (;;) {
      assert(response.ok, "Trino fixture seed failed");
      const page = await response.json();
      assert(!page.error, "Trino fixture statement failed");
      if (!page.nextUri) break;
      const next = new URL(page.nextUri);
      assert.equal(next.origin, origin);
      response = await fetch(next, { headers, signal });
    }
  }
  return { type: "trino", fixture: true, settings: { host, port, catalog, schema, username }, table,
    sql: `SELECT * FROM ${table}`, maskFields: ["private_note"] };
}

async function mysqlFamilyTarget(type, settings, credentials = {}) {
  const mysql = await import("mysql2/promise");
  const connection = await mysql.createConnection({ host: settings.host, port: settings.port,
    user: settings.username, connectTimeout: 10000, ...credentials });
  try {
    if (type !== "mariadb") await connection.query("CREATE DATABASE IF NOT EXISTS connector_check");
    await connection.query("USE connector_check");
    if (type === "doris" || type === "starrocks") {
      await connection.query("CREATE TABLE IF NOT EXISTS connector_validation (id INT, private_note VARCHAR(40)) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
      await connection.query("TRUNCATE TABLE connector_validation");
      await connection.query("INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture')");
    } else {
      await connection.query("CREATE TABLE IF NOT EXISTS connector_validation (id INTEGER PRIMARY KEY, private_note VARCHAR(40))");
      await connection.query("INSERT IGNORE INTO connector_validation VALUES (1,'fixture'),(2,'fixture')");
    }
  } finally { await connection.end(); }
  if (type !== "mariadb") {
    const admin = await mysql.createConnection({ host: settings.host, port: settings.port, user: settings.username, ...credentials });
    try {
      await admin.query("CREATE USER IF NOT EXISTS 'connector_reader'@'%' IDENTIFIED BY 'local-fixture-only'");
      const grants = {
        doris: "GRANT SELECT_PRIV ON connector_check.* TO 'connector_reader'@'%'",
        starrocks: "GRANT SELECT ON TABLE connector_check.connector_validation TO USER 'connector_reader'@'%'",
        tidb: "GRANT SELECT ON connector_check.* TO 'connector_reader'@'%'",
        oceanbase: "GRANT SELECT ON connector_check.* TO 'connector_reader'@'%'",
      };
      await admin.query(grants[type]);
    } finally { await admin.end(); }
    settings = { ...settings, username: type === "oceanbase" ? "connector_reader@test" : "connector_reader" };
    credentials = { password: "local-fixture-only" };
    const reader = await mysql.createConnection({ host: settings.host, port: settings.port, user: settings.username,
      database: settings.database, ...credentials });
    try {
      await assert.rejects(reader.query("INSERT INTO connector_validation SELECT 44,'fixture' WHERE 1=0"),
        error => /denied|privilege|unauthorized/iu.test(String(error.sqlMessage ?? error.message)));
    } finally { await reader.end(); }
  }
  return { type, settings, credentials, fixture: true, table: "connector_validation",
    sql: "SELECT * FROM connector_validation", maskFields: ["private_note"] };
}

async function postgresTlsTarget() {
  assert(process.env.ODA_E2E_PG_CA_FILE, "Set the TLS fixture's public certificate path");
  const tlsCa = readFileSync(process.env.ODA_E2E_PG_CA_FILE, "utf8");
  const settings = { host: "localhost", port: 15439, database: "connector_check", username: "connector_check", tls: true, tlsCa };
  const credentials = { password: "local-fixture-only" };
  const pg = await import("pg");
  const connection = new pg.Client({ ...settings, user: settings.username, ...credentials,
    ssl: { ca: tlsCa, rejectUnauthorized: true }, connectionTimeoutMillis: 10000 });
  try {
    await connection.connect();
    await connection.query("CREATE TABLE IF NOT EXISTS connector_validation (id INTEGER PRIMARY KEY, private_note VARCHAR(40))");
    await connection.query("INSERT INTO connector_validation VALUES (1,'fixture'),(2,'fixture') ON CONFLICT DO NOTHING");
  } finally { await connection.end(); }
  return { type: "postgresql", settings, credentials, fixture: true, tlsProbe: true, table: "connector_validation",
    sql: "SELECT * FROM connector_validation", maskFields: ["private_note"] };
}

function serverTarget(type, prefix, overrides = {}) {
  const host = env(`ODA_E2E_${prefix}_HOST`);
  const database = env(`ODA_E2E_${prefix}_DATABASE`);
  const username = env(`ODA_E2E_${prefix}_USERNAME`);
  const password = env(`ODA_E2E_${prefix}_PASSWORD`);
  const port = numberEnv(`ODA_E2E_${prefix}_PORT`);
  if (!host || !database || (type !== "clickhouse" && !username)) {
    return { enabled: false, type };
  }
  return {
    credentials: password ? { password } : {},
    enabled: true,
    hasSecret: Boolean(password),
    settings: {
      host,
      database,
      ...(port ? { port } : {}),
      ...(username ? { username } : {}),
      ...(overrides.schema ? { schema: overrides.schema } : {}),
      ...(overrides.secure !== undefined ? { secure: overrides.secure } : {})
    },
    sql: overrides.sql,
    type
  };
}

async function requestJson(path, init = {}) {
  const response = await client.fetch(path, init);
  const body = await response.json();
  return { body, response };
}

function env(name) {
  const value = process.env[name]?.trim();
  return value || undefined;
}

function numberEnv(name) {
  const value = env(name);
  if (!value) {
    return undefined;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function booleanEnv(name) {
  const value = env(name);
  if (!value) {
    return undefined;
  }
  return value === "true" || value === "1";
}

async function closeHttpServer(httpServer) {
  await new Promise((resolve, reject) => {
    httpServer.close((error) => error ? reject(error) : resolve());
    setImmediate(() => httpServer.closeAllConnections?.());
  });
  httpServer.unref?.();
}
