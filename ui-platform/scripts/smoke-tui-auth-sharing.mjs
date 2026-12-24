import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createServer as createApiServer } from "../apps/api/dist/server.js";
import { createMetadataStore } from "../packages/metadata/dist/index.js";
import { createAuthenticatedTestClient } from "./lib/authenticated-test-client.mjs";
import { ConfigClient } from "../apps/tui/dist/config/config-client.js";
import { configureResource, editResourcesInteractively } from "../apps/tui/dist/config/configure-resource.js";

const tuiAuthUrl = pathToFileURL(
  join(process.cwd(), "apps/tui/dist/auth/index.js")
).href;
const {
  AuthenticatedTransport,
  TuiAuthClient,
  TuiCookieJar,
} = await import(tuiAuthUrl);

const root = mkdtempSync(join(tmpdir(), "datafoundry-tui-auth-share-"));
process.env.AUTH_SESSION_SECRET = "tui-share-session-secret-with-32-bytes!";
process.env.AUTH_PUBLIC_BASE_URL = "http://127.0.0.1";
process.env.AUTH_EMAIL_DELIVERY = "test";
process.env.AUTH_REGISTRATION_MODE = "open";
process.env.EMBEDDING_API_KEY = "";
process.env.MASTRA_STORAGE_PATH = join(root, "mastra.sqlite");
process.env.STORAGE_ROOT_DIR = root;

const metadataStore = createMetadataStore({
  database_path: join(root, "metadata.sqlite"),
  secret_master_key: "tui-share-secret-master-key",
});
const server = await createApiServer({ metadataStore });
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const address = server.address();
assert(address && typeof address === "object");
const baseUrl = `http://127.0.0.1:${address.port}`;

const closeServer = async () => {
  await new Promise((resolve, reject) => {
    server.close((error) => (error ? reject(error) : resolve()));
    setImmediate(() => server.closeAllConnections?.());
  });
};

try {
  const web = createAuthenticatedTestClient({ baseUrl });
  const webIdentity = await web.registerAndLogin({
    email: "share@example.com",
    password: "correct horse battery staple",
    displayName: "Share User",
    client: "web",
  });

  const webSessionId = "web-created-session";
  const webCreate = await web.fetchJson(`/api/v1/sessions/${webSessionId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ title: "Created by Web" }),
  });
  assert.equal(webCreate.response.status, 200, JSON.stringify(webCreate.body));
  const owner = { user_id: webIdentity.userId, session_id: webSessionId, run_id: "shared-analysis-run" };
  metadataStore.runs.create({ ...owner, id: owner.run_id, status: "completed", user_input: "Compare dispatch times" });
  metadataStore.conversationMessages.append({ ...owner, id: "shared-message", role: "assistant", source: "agent",
    content_text: "Dispatch times were down 8 minutes." });
  metadataStore.runEvents.append({ ...owner, event: { type: "RUN_STARTED", threadId: webSessionId, runId: owner.run_id } });
  metadataStore.runEvents.append({ ...owner, event: { type: "RUN_FINISHED", threadId: webSessionId, runId: owner.run_id } });

  const tuiJar = new TuiCookieJar();
  const tuiAuth = new TuiAuthClient({
    apiBaseUrl: baseUrl,
    cookieJar: tuiJar,
  });
  const tuiSession = await tuiAuth.login("share@example.com", "correct horse battery staple");
  assert.equal(tuiSession.user.id, webIdentity.userId);
  assert.equal(tuiSession.workspace.id, webIdentity.workspaceId);
  assert.ok(tuiSession.expiresAt);

  const transport = new AuthenticatedTransport({
    cookieJar: tuiJar,
    refreshCsrf: () => tuiAuth.refreshCsrf(),
    onSessionInvalid: async () => {
      tuiJar.clear();
    },
  });

  const meResponse = await transport.fetch(`${baseUrl}/api/v1/me`);
  const meBody = await meResponse.json();
  assert.equal(meResponse.status, 200);
  assert.equal(meBody.data.user.id, webIdentity.userId);
  assert.equal(meBody.data.workspace.id, webIdentity.workspaceId);

  const followups = `/api/v1/sessions/${webSessionId}/followups`;
  const change = (operation, fields) => ({ method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ operation, ...fields }) });
  assert.equal((await web.fetchJson(followups, change("enqueue", { id: "draft", text: "Compare rail dispatch routes" }))).response.status, 200);
  const queue = await transport.fetch(`${baseUrl}${followups}`);
  assert.equal((await queue.json()).data.prompts[0].text, "Compare rail dispatch routes");
  const claims = await Promise.all([
    web.fetchJson(followups, change("claim", { token: "web" })).then(({ body }) => body.data.prompt),
    transport.fetch(`${baseUrl}${followups}`, change("claim", { token: "tui" })).then(response => response.json()).then(body => body.data.prompt),
  ]);
  assert.equal(claims.filter(Boolean).length, 1);
  const winner = claims[0] ? "web" : "tui";
  const loser = winner === "web" ? "tui" : "web";
  assert.equal((await web.fetchJson(followups, change("complete", { id: "draft", token: loser }))).body.data.changed, false);
  assert.equal((await web.fetchJson(followups, change("release", { id: "draft", token: winner }))).body.data.changed, true);
  assert.equal((await web.fetchJson(followups, change("claim", { token: loser }))).body.data.prompt.id, "draft");
  assert.equal((await web.fetchJson(followups, change("complete", { id: "draft", token: loser }))).body.data.changed, true);
  assert.deepEqual((await web.fetchJson(followups)).body.data.prompts, []);
  const payload = {
    attachments: [
      { type: "document", source: { type: "url", value: "uploads/dispatch.csv", mimeType: "text/csv" } },
      { type: "image", source: { type: "data", value: "YWJj", mimeType: "image/png" } },
    ],
    forwardedProps: { datasourceId: "dispatch", run_config: { activeLlmProfileId: "fixture-model",
      enabledDatasourceIds: ["dispatch"], evidenceRefs: [{ kind: "artifact", artifactId: "dispatch-rows" }],
      mentioned: { datasourceIds: ["dispatch"] }, fileIds: ["dispatcher-notes"] } },
  };
  assert.equal((await web.fetchJson(followups, change("enqueue", { id: "rich", text: "Use these dispatch records", payload }))).response.status, 200);
  assert.equal((await web.fetchJson(followups)).body.data.prompts[0].rich, 1);
  const rich = await transport.fetch(`${baseUrl}${followups}`, change("claim", { token: "tui" }));
  assert.deepEqual((await rich.json()).data.prompt.payload, payload);
  await assert.rejects(web.fetchJson(followups, change("enqueue", { id: "invalid", text: "External URL", payload: {
    ...payload, attachments: [{ type: "document", source: { type: "url", value: "https://example.invalid/file" } }],
  } })), error => error.status === 400);
  const otherUser = createAuthenticatedTestClient({ baseUrl });
  await otherUser.registerAndLogin({ email: "isolated@example.com" });
  await assert.rejects(otherUser.fetchJson(followups), error => error.status === 404);

  const nativeConfig = new ConfigClient({ baseUrl, fetchImpl: transport.fetch.bind(transport) });
  const resources = [
    ["model", "model.json", { id: "cli-model", name: "Terminal model", provider: "openai-compatible",
      modelName: "fixture-model", baseUrl: "http://127.0.0.1:1" }, "/api/v1/model-profiles", "Terminal model"],
    ["skill", "SKILL.md", "---\nname: Terminal skill\ndescription: Inspect the dispatch data\n---\nInspect the schema first.\n",
      "/api/v1/skills", "Terminal skill"],
    ["mcp", "mcp.json", { id: "cli-mcp", name: "Terminal MCP", transport: "streamable-http",
      serverUrl: "http://127.0.0.1:1/mcp", enabled: false }, "/api/v1/mcp-servers", "Terminal MCP"],
    ["knowledge", "knowledge.json", { id: "cli-kb", name: "Terminal knowledge", connectorType: "local" },
      "/api/v1/knowledge-bases", "Terminal knowledge"],
  ];
  for (const [kind, name, content, endpoint, expected] of resources) {
    const file = join(root, name);
    writeFileSync(file, typeof content === "string" ? content : JSON.stringify(content));
    await configureResource(nativeConfig, kind, file);
    const resources = await web.fetchJson(endpoint);
    assert.equal(resources.response.status, 200);
    const resource = resources.body.data.find(item => item.name === expected);
    assert.ok(resource, expected);
    const updatedName = `${expected} updated`;
    const answers = [kind, "edit", resource.id, updatedName, kind === "model" ? '{"temperature":0.2}' : ""];
    let editorClosed = false;
    await editResourcesInteractively(nativeConfig, {
      question: async () => answers.shift(), password: async () => "", close: () => { editorClosed = true; },
    }, { write: () => true });
    const edited = (await web.fetchJson(endpoint)).body.data.find(item => item.id === resource.id);
    assert.equal(edited.name, updatedName);
    if (kind === "model") assert.equal(edited.temperature, 0.2);
    assert.equal(editorClosed, true);
  }
  if (process.argv.includes("--live-datalink")) {
    const fixture = new URL("../config/semantic-connection.local.json", import.meta.url);
    const file = join(root, "local-datalink.json");
    writeFileSync(file, readFileSync(fixture));
    await configureResource(nativeConfig, "mcp", file);
    const graph = await web.fetchJson("/api/v1/datalink/local-datalink/graph");
    const edges = graph.body.data.graph.edges;
    assert.ok(edges.some(edge => edge.type === "foreign_key" &&
      edge.source_id.endsWith(":dispatches:route_id") && edge.target_id.endsWith(":routes:id")));
    const explored = await web.fetchJson("/api/v1/datalink/local-datalink/explore", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: "dispatches route_id routes", focus: "join_paths", maxNodes: 10 }),
    });
    assert.match(explored.body.data.result, /dispatches.*route_id/iu);
    assert.match(explored.body.data.result, /routes.*id/iu);
  }

  const resumeList = await transport.fetch(`${baseUrl}/api/v1/sessions?limit=20`);
  const resumeBody = await resumeList.json();
  assert.equal(resumeList.status, 200, JSON.stringify(resumeBody));
  assert.ok(
    resumeBody.data.sessions.some((session) => session.id === webSessionId),
    "TUI should see the Web-created session",
  );

  const conversation = await transport.fetch(
    `${baseUrl}/api/v1/sessions/${webSessionId}/conversation`,
  );
  assert.equal(conversation.status, 200);
  const nativeHistory = await conversation.json();
  const browserHistory = await web.fetchJson(`/api/v1/sessions/${webSessionId}/conversation`);
  assert.deepEqual(nativeHistory.data.messages, browserHistory.body.data.messages);
  assert.ok(JSON.stringify(nativeHistory.data.messages).includes("Dispatch times were down 8 minutes."));
  assert.deepEqual(nativeHistory.data.runEventRefs, browserHistory.body.data.runEventRefs);
  assert.ok(nativeHistory.data.runEventRefs.some(item => item.runId === owner.run_id && item.eventCount === 2));

  const tuiSessionId = "tui-created-session";
  const tuiCreate = await transport.fetch(`${baseUrl}/api/v1/sessions/${tuiSessionId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ title: "Created by TUI" }),
  });
  const tuiCreateBody = await tuiCreate.json();
  assert.equal(tuiCreate.status, 200, JSON.stringify(tuiCreateBody));

  const webList = await web.fetchJson("/api/v1/sessions?limit=20");
  assert.equal(webList.response.status, 200);
  assert.ok(
    webList.body.data.sessions.some((session) => session.id === tuiSessionId),
    "Web should see the TUI-created session",
  );

  const anonymousAgui = await fetch(`${baseUrl}/api/copilotkit`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({}),
  });
  assert.equal(anonymousAgui.status, 401);

  const authenticatedAgui = await transport.fetch(`${baseUrl}/api/copilotkit`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({}),
  });
  const aguiBody = await authenticatedAgui.json();
  const acceptedAuth =
    (authenticatedAgui.status === 503 && aguiBody?.error?.code === "PROVIDER_CONFIG_MISSING")
    || (authenticatedAgui.status === 400 && aguiBody?.message === "Missing method field")
    || authenticatedAgui.status !== 401;
  assert.ok(
    acceptedAuth,
    `AG-UI should accept authenticated Cookie/CSRF, got ${authenticatedAgui.status} ${JSON.stringify(aguiBody)}`,
  );
  assert.notEqual(authenticatedAgui.status, 401);

  console.log("TUI/Web auth sharing smoke OK");
} finally {
  await closeServer();
}
