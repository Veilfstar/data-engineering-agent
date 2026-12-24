import assert from "node:assert/strict";

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const url = process.env.DATALINK_MCP_URL;
if (!url) {
  console.log("DataLink live validation unconfigured: DATALINK_MCP_URL");
  process.exit(process.argv.includes("--require") ? 1 : 0);
}
const endpoint = new URL(url);
assert(["http:", "https:"].includes(endpoint.protocol) && !endpoint.username && !endpoint.password,
  "Use an HTTP(S) endpoint and configure credentials separately");
const query = process.env.DATALINK_PROBE_QUERY;
const expected = process.env.DATALINK_PROBE_EXPECT;
assert(query && expected, "Set an approved business question and an expected entity, field or JOIN fragment");
const token = process.env.DATALINK_MCP_TOKEN;
const requestOptions = token ? { requestInit: { headers: { Authorization: `Bearer ${token}` } } } : {};
const timeout = 15000;
const client = new Client({ name: "datafoundry-semantic-contract-smoke", version: "0.1.0" });

try {
  await client.connect(new StreamableHTTPClientTransport(endpoint, requestOptions), { timeout });
  const listed = await client.listTools(undefined, { timeout });
  const explore = listed.tools.find((tool) => ["datalink_explore", "datagraph_explore"].includes(tool.name));
  assert.ok(explore, "datalink_explore must be exposed");
  assert.deepEqual(explore.inputSchema.required, ["query"]);
  assert.equal(Object.hasOwn(explore.inputSchema.properties ?? {}, "dataset"), false);
  assert.equal(Object.hasOwn(explore.inputSchema.properties ?? {}, "mask_credential"), true);

  const result = await client.callTool({
    name: explore.name,
    arguments: {
      query,
      max_nodes: 10,
      focus: process.env.DATALINK_PROBE_FOCUS ?? "join_paths",
      mask_credential: true
    }
  }, undefined, { timeout });
  assert(result.isError !== true, "DataLink reported a query failure");
  assert(JSON.stringify(result.structuredContent ?? result.content).toLowerCase().includes(expected.toLowerCase()),
    "DataLink response did not contain the expected relationship fragment");
  console.log("DataLink live validation OK: expected business relationship matched.");
} catch (error) {
  console.error(error instanceof assert.AssertionError ? error.message : "DataLink live validation failed to connect or query.");
  process.exitCode = 1;
} finally {
  await client.close().catch(() => undefined);
}
