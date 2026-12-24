import { readFile } from "node:fs/promises";
import { basename } from "node:path";
import type { ConfigClient } from "./config-client.js";
import type { PromptFn } from "../auth/interactive-login.js";
import { stripVTControlCharacters } from "node:util";

export const resourceKinds = ["model", "skill", "mcp", "knowledge"] as const;
export type ResourceKind = typeof resourceKinds[number];

export async function configureResource(
  client: ConfigClient,
  kind: ResourceKind,
  file: string,
): Promise<void> {
  const input = await readFile(file);
  if (kind === "skill") {
    await client.uploadSkill(new Blob([input]), basename(file));
    return;
  }

  const payload: unknown = JSON.parse(input.toString("utf8").replace(/^\uFEFF/u, ""));
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    throw new Error("Configuration must be a JSON object.");
  }
  await createResource(client, kind, payload);
}

async function createResource(client: ConfigClient, kind: Exclude<ResourceKind, "skill">, payload: object) {
  switch (kind) {
    case "model":
      await client.createModel(payload as Parameters<ConfigClient["createModel"]>[0]);
      break;
    case "mcp":
      await client.createMcpServer(payload as Parameters<ConfigClient["createMcpServer"]>[0]);
      break;
    case "knowledge":
      await client.createKnowledgeBase(payload as Parameters<ConfigClient["createKnowledgeBase"]>[0]);
      break;
  }
}

export async function editResourcesInteractively(client: ConfigClient, prompt: PromptFn, output: NodeJS.WritableStream) {
  try {
    const answer = (await prompt.question("Resource (model / skill / mcp / knowledge): ")).trim().toLowerCase();
    const kind = resourceKinds.find(value => value === answer);
    if (!kind) throw new Error("RESOURCE_KIND_INVALID");
    const action = (await prompt.question("Action (list / create / edit / delete): ")).trim().toLowerCase();
    if (action === "create") {
      if (kind === "skill") {
        await configureResource(client, "skill", (await prompt.question("Path to SKILL.md or ZIP: ")).trim());
      } else {
        const name = (await prompt.question("Name: ")).trim();
        const fields: Record<string, unknown> = { name };
        if (kind === "model") {
          fields.provider = (await prompt.question("Provider [openai-compatible]: ")).trim() || "openai-compatible";
          fields.modelName = (await prompt.question("Model name: ")).trim();
          const baseUrl = (await prompt.question("Base URL (optional): ")).trim();
          if (baseUrl) fields.baseUrl = baseUrl;
        } else if (kind === "mcp") {
          fields.transport = (await prompt.question("Transport [streamable-http] (streamable-http / sse / stdio): ")).trim() || "streamable-http";
          const local = fields.transport === "stdio";
          fields[local ? "command" : "serverUrl"] = (await prompt.question(local ? "Command: " : "Server URL: ")).trim();
        }
        Object.assign(fields, await readResourceOptions(prompt, kind));
        await createResource(client, kind, fields);
      }
      output.write("Resource created.\n");
      return;
    }
    if (!["list", "edit", "delete"].includes(action)) throw new Error("RESOURCE_ACTION_INVALID");
    const resources = await (kind === "model" ? client.listModels() : kind === "skill" ? client.listSkills() :
      kind === "mcp" ? client.listMcpServers() : client.listKnowledgeBases());
    resources.forEach(resource => output.write(`${stripVTControlCharacters(resource.id)}  ${stripVTControlCharacters(resource.name)}\n`));
    if (action === "list" || !resources.length) return;
    const id = (await prompt.question("Resource ID: ")).trim();
    const resource = resources.find(item => item.id === id);
    if (!resource) throw new Error("RESOURCE_ID_INVALID");
    if (action === "delete") {
      if (await prompt.question("Type the resource ID again to delete: ") !== id) return;
      await (kind === "model" ? client.deleteModel(id) : kind === "skill" ? client.deleteSkill(id) :
        kind === "mcp" ? client.deleteMcpServer(id) : client.deleteKnowledgeBase(id));
      output.write("Resource deleted.\n");
      return;
    }
    const name = (await prompt.question(`Name [${stripVTControlCharacters(resource.name)}]: `)).trim();
    const fields = { ...await readResourceOptions(prompt, kind), ...(name ? { name } : {}),
      ...(resource.revision !== undefined ? { revision: resource.revision } : {}) };
    await (kind === "model" ? client.updateModel(id, fields) : kind === "skill" ? client.updateSkill(id, fields) :
      kind === "mcp" ? client.updateMcpServer(id, fields) : client.updateKnowledgeBase(id, fields));
    output.write("Resource updated.\n");
  } finally { await prompt.close(); }
}

async function readResourceOptions(prompt: PromptFn, kind: ResourceKind): Promise<Record<string, unknown>> {
  const raw = (await prompt.question("Additional settings as JSON (no secrets, Enter to skip): ")).trim();
  const options: unknown = raw ? JSON.parse(raw) : {};
  if (!options || typeof options !== "object" || Array.isArray(options) || "credentials" in options) throw new Error("RESOURCE_OPTIONS_INVALID");
  if (kind === "skill") return { ...options };
  const secret = await prompt.password("API key or bearer token (hidden, Enter to skip): ");
  if (!secret) return { ...options };
  return kind === "mcp" ? { ...options, authType: "bearer", credentials: { bearerToken: secret } }
    : { ...options, credentials: { apiKey: secret } };
}
