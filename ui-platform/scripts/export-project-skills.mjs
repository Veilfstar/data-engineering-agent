import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { unzipSync } from "fflate";
import yaml from "js-yaml";
import { parseSkillPackage } from "../packages/skills/dist/index.js";
import { packWorkspaceSkill, workspaceSkillSources } from "../apps/api/dist/workspace-skill-library.js";

const root = fileURLToPath(new URL("../../", import.meta.url));
const library = join(root, "workspaces", "project-skill-library");
const builtin = join(root, "ui-platform", "packages", "skills", "builtin", "data-analysis");
const skills = [{ id: "data-analysis", directory: builtin }, ...workspaceSkillSources(root)];

for (const skill of skills) {
  const content = packWorkspaceSkill(skill);
  const parsed = await parseSkillPackage({ filename: `${skill.id}.zip`, content });
  const entries = unzipSync(content);
  if (!/^[a-z0-9][a-z0-9-]*$/u.test(parsed.name)) throw new Error(`Invalid native skill name: ${parsed.name}`);
  for (const relative of parsed.manifest.files) {
    const destination = join(library, parsed.name, relative);
    mkdirSync(dirname(destination), { recursive: true });
    const data = relative === parsed.manifest.entry ? nativeEntry(skill.id, entries[relative]) : entries[relative];
    writeFileSync(destination, data);
  }
}
console.log(`Prepared ${skills.length} project skills in ${library}`);

function nativeEntry(id, bytes) {
  const text = Buffer.from(bytes).toString("utf8");
  const parts = /^\s*---\r?\n([\s\S]*?)\r?\n---\r?\n([\s\S]*)$/u.exec(text);
  if (!parts) throw new Error(`Invalid skill frontmatter: ${id}`);
  const metadata = yaml.load(parts[1]);
  const compatibility = metadata.compatibility;
  let nativeText = text;
  if (typeof compatibility === "string") {
    delete metadata.compatibility;
    nativeText = `---\n${yaml.dump(metadata)}---\n${parts[2]}\n\n## Compatibility\n\n${compatibility}\n`;
  }
  return id === "data-analysis" ? nativeText + nativeAnalysisToolNotes() : nativeText;
}

function nativeAnalysisToolNotes() {
  return `\n\n## Project-native tool mapping\n\nWhen using the project's native Agent, use the tools actually exposed in the session.\n`
    + `Use \`list_tables\` and \`describe_table\` for discovery and schema inspection. Use \`read_query\` for bounded read-only SQL and table previews.\n`
    + `Use \`search_metrics\`, \`search_reference_sql\`, or \`search_semantic_objects\` when those native tools are available.\n`
    + `Use the existing workspace file tools to read or save artifacts. If the workbench MCP is configured, schema, contract and attribution tools can also be used directly.\n`;
}
