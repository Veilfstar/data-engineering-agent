import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { config as loadDotenv } from "dotenv";
import { fileURLToPath } from "node:url";

loadDotenv({ path: fileURLToPath(new URL("../../../../.env", import.meta.url)), quiet: true });

const port = Number(process.env.LOCAL_WORKBENCH_PORT ?? "8011");
if (!Number.isInteger(port) || port < 1 || port > 65_535) throw new Error("Invalid local workbench port.");
const backend = `http://127.0.0.1:${port}`;
const server = new Server({ name: "local-data-workbench", version: "1.0.0" }, { capabilities: { tools: {} } });

async function call(path: string, body?: Record<string, unknown>) {
  const token = process.env.PLATFORM_API_TOKEN;
  if (!token) {
    return { isError: true, content: [{ type: "text" as const, text: "The local workbench token is unavailable." }] };
  }
  try {
    const response = await fetch(backend + path, {
      method: body === undefined ? "GET" : "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json",
        ...(process.env.LOCAL_WORKBENCH_OWNER ? { "X-Workspace-Owner": process.env.LOCAL_WORKBENCH_OWNER } : {}) },
      body: body === undefined ? null : JSON.stringify(body),
      signal: AbortSignal.timeout(60_000),
    });
    const text = JSON.stringify(await response.json());
    return { isError: !response.ok, content: [{ type: "text" as const, text }] };
  } catch {
    return { isError: true, content: [{ type: "text" as const, text: "The local workbench API is unavailable." }] };
  }
}

const properties = {
  dataset: { type: "string" }, right_dataset: { type: "string" },
  contract: { type: "object" }, candidate: { type: "string" },
};
const attributionSource = {
  dataset: { type: "string" }, schema_name: { type: "string" }, table: { type: "string" },
  date_column: { type: "string" }, period: { enum: ["week", "month", "quarter"] },
  filters: { type: "array", maxItems: 4, items: { type: "object", required: ["column", "value"],
    properties: { column: { type: "string" }, value: { type: ["string", "null"] } } } },
};
const attributionRequired = ["dataset", "schema_name", "table", "date_column"];
const tools = [
  { name: "list_local_datasets", method: "GET", description: "List registered DuckDB files.",
    path: "/v1/contract-runner/datasets", inputSchema: { type: "object" as const } },
  { name: "inspect_local_dataset", method: "GET", description: "Inspect the table and column catalog of a registered dataset.",
    path: "/v1/contract-runner/catalog", inputSchema: { type: "object" as const, required: ["dataset"],
      properties: { dataset: { type: "string", minLength: 1, maxLength: 180 } } } },
  { name: "list_verified_repairs", method: "GET", description: "List verification and review status for local SQL repairs.",
    path: "/v1/knowledge/repair-patterns", inputSchema: { type: "object" as const } },
  { name: "preflight_data_contract", method: "POST", description: "Diagnose input and candidate SQL before running the output query.",
    path: "/v1/contract-runner/preflight", inputSchema: { type: "object" as const, properties, required: ["dataset", "contract"] } },
  { name: "run_data_contract", method: "POST", description: "Run a declared modeling or reconciliation contract against read-only datasets.",
    path: "/v1/contract-runner/run", inputSchema: { type: "object" as const, required: ["dataset", "contract"],
      properties: { ...properties, input_revision: { type: "string" }, preview_limit: { type: "integer", minimum: 0, maximum: 50 } } } },
  { name: "list_attribution_periods", method: "POST", description: "List comparison periods available for a metric analysis.",
    path: "/v1/contract-runner/attribution/periods", inputSchema: { type: "object" as const, required: attributionRequired,
      properties: { ...attributionSource, before: { type: "string", format: "date" } } } },
  { name: "explain_metric_change", method: "POST", description: "Decompose a metric change between two periods by dimension. Returns contribution evidence.",
    path: "/v1/contract-runner/attribution", inputSchema: { type: "object" as const,
      required: [...attributionRequired, "dimension", "baseline", "comparison"], properties: { ...attributionSource,
        dimension: { type: "string" }, value_column: { type: "string" }, denominator_column: { type: "string" },
        discover_dimensions: { type: "boolean" },
        check_history: { type: "boolean" },
        baseline: { type: "string", format: "date" }, comparison: { type: "string", format: "date" } } } },
];

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: tools.map(({ path: _path, method: _method, ...tool }) => tool),
}));
server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
  const tool = tools.find(({ name }) => name === params.name);
  if (!tool) {
    return { isError: true, content: [{ type: "text", text: "Unknown local workbench tool." }] };
  }
  const args = params.arguments ?? {};
  if (tool.name === "inspect_local_dataset") {
    if (typeof args.dataset !== "string" || !args.dataset.trim() || args.dataset.length > 180) {
      return { isError: true, content: [{ type: "text" as const, text: "A registered dataset ID is required." }] };
    }
    return call(`${tool.path}?${new URLSearchParams({ dataset: args.dataset })}`);
  }
  return call(tool.path, tool.method === "POST" ? args : undefined);
});

await server.connect(new StdioServerTransport());
