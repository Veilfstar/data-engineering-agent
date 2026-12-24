import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { config as loadDotenv } from "dotenv";
import { fileURLToPath } from "node:url";

loadDotenv({ path: fileURLToPath(new URL("../../../../.env", import.meta.url)), quiet: true });

const backend = "http://127.0.0.1:8011";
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
const tools = [
  { name: "list_local_datasets", description: "List registered DuckDB files.",
    path: "/v1/contract-runner/datasets", inputSchema: { type: "object" as const } },
  { name: "list_verified_repairs", description: "List verification and review status for local SQL repairs.",
    path: "/v1/knowledge/repair-patterns", inputSchema: { type: "object" as const } },
  { name: "preflight_data_contract", description: "Diagnose input and candidate SQL before running the output query.",
    path: "/v1/contract-runner/preflight", inputSchema: { type: "object" as const, properties, required: ["dataset", "contract"] } },
  { name: "run_data_contract", description: "Run a declared modeling or reconciliation contract against read-only datasets.",
    path: "/v1/contract-runner/run", inputSchema: { type: "object" as const, required: ["dataset", "contract"],
      properties: { ...properties, input_revision: { type: "string" }, preview_limit: { type: "integer", minimum: 0, maximum: 50 } } } },
];

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: tools.map(({ path: _path, ...tool }) => tool),
}));
server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
  const tool = tools.find(({ name }) => name === params.name);
  if (!tool) {
    return { isError: true, content: [{ type: "text", text: "Unknown local workbench tool." }] };
  }
  return call(tool.path, "required" in tool.inputSchema ? params.arguments ?? {} : undefined);
});

await server.connect(new StdioServerTransport());
