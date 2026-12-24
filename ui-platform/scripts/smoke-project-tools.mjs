import assert from "node:assert/strict";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

const requests = [];
const fixture = createServer(async (request, response) => {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  assert.equal(request.headers.authorization, "Bearer fixture-token");
  const url = new URL(request.url, "http://127.0.0.1");
  requests.push({ method: request.method, path: url.pathname, dataset: url.searchParams.get("dataset"),
    body: chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : null });
  response.setHeader("content-type", "application/json");
  response.end(JSON.stringify({ fixture: true }));
});
await new Promise(resolve => fixture.listen(0, "127.0.0.1", resolve));
const client = new Client({ name: "project-tool-test", version: "1.0.0" });
try {
  await client.connect(new StdioClientTransport({ command: process.execPath,
    args: [fileURLToPath(new URL("../apps/api/dist/local-workbench-connector.js", import.meta.url))],
    env: { ...process.env, PLATFORM_API_TOKEN: "fixture-token", LOCAL_WORKBENCH_PORT: String(fixture.address().port) } }));
  const { tools } = await client.listTools();
  assert.equal(tools.length, 7);
  const source = { dataset: "dispatch", schema_name: "main", table: "stops", date_column: "dispatch_date" };
  const attribution = { ...source, dimension: "region", baseline: "2026-01-01", comparison: "2026-02-01" };
  for (const [name, args] of [["inspect_local_dataset", { dataset: "dispatch & routes" }],
    ["list_attribution_periods", source], ["explain_metric_change", attribution]]) {
    assert.equal((await client.callTool({ name, arguments: args })).isError, false);
  }
  assert.deepEqual(requests, [
    { method: "GET", path: "/v1/contract-runner/catalog", dataset: "dispatch & routes", body: null },
    { method: "POST", path: "/v1/contract-runner/attribution/periods", dataset: null, body: source },
    { method: "POST", path: "/v1/contract-runner/attribution", dataset: null, body: attribution },
  ]);
  console.log("Project MCP tools passed stdio discovery and request forwarding.");
} finally {
  await client.close();
  await new Promise(resolve => fixture.close(resolve));
}
