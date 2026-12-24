import { existsSync, readFileSync, readdirSync } from "node:fs";
import { basename, join } from "node:path";
import { zipSync, type Zippable } from "fflate";

const airflowProjectSkills = ["authoring-dags", "debugging-dags", "deploying-airflow", "testing-dags",
  "tracing-downstream-lineage", "tracing-upstream-lineage"];

// Vendor roots are optional local reference archives. Only data-engineering workflows are registered.
const referenceCatalog = [
  { root: "agents-main", folder: "skills", names: ["airflow", "airflow-hitl", "airflow-plugins",
    "airflow-state-store", "analyzing-data", "annotating-task-lineage", "checking-freshness",
    "configuring-airflow-language-sdks", "cosmos-dbt-core", "cosmos-dbt-fusion", "creating-openlineage-extractors",
    "dag-factory", "migrating-airflow-2-to-3", "migrating-dagster-to-airflow", "profiling-tables", "warehouse-init",
    "authoring-language-sdk-tasks", "authoring-go-sdk-tasks", "authoring-java-sdk-tasks"] },
  { root: "dbt-agent-skills-main", folder: "skills/dbt/skills", names: ["adding-dbt-unit-test",
    "answering-natural-language-questions-with-dbt", "building-dbt-semantic-layer", "configuring-dbt-mcp-server",
    "fetching-dbt-docs", "maintaining-dbt-documentation", "querying-the-dbt-information-schema",
    "running-dbt-commands", "troubleshooting-dbt-job-errors", "using-dbt-for-analytics-engineering",
    "using-dbt-state", "working-with-dbt-mesh"] },
  { root: "dbt-agent-skills-main", folder: "skills/dbt-migration/skills", names: ["migrating-dbt-core-to-v2",
    "migrating-dbt-project-across-platforms", "upgrading-dbt"] },
  { root: "dbt-agent-skills-main", folder: "skills/dbt-extras/skills", names: ["creating-mermaid-dbt-dag"] },
  { root: "Datus-agent-main", folder: "datus/resources/skills", names: ["airflow-workflow", "build-kb", "data-migration",
    "dosi-semantic-authoring", "extract-knowledge", "gen-datasource", "gen-table", "scheduler-validation",
    "table-validation", "transfer-reconciliation", "bi-validation", "superset-dashboard", "dashboard-bootstrap"] },
  { root: "Datus-Plugins-b4bf2c70c2647cf878a00dc04306b45d6a0b18e6",
    folder: "datus-flink-plugin/datus_flink_plugin/skills", names: ["flink-sql", "flink-local-dev", "flink-k8s-operator"] },
];

type LibrarySource = { id: string; directory: string; license?: string };

export function workspaceSkillSources(root: string): LibrarySource[] {
  const projectAirflowRoot = join(root, "projects/recruitment/agent-config/skills");
  const project = [
    { id: "requirement-intake", directory: join(root, "projects/shared/skills/requirement-intake") },
    ...airflowProjectSkills.map(id => ({ id, directory: join(projectAirflowRoot, id),
      license: join(projectAirflowRoot, "ASTRONOMER-LICENSE") })),
  ];
  return project.concat(referenceCatalog.flatMap(({ root: archive, folder, names }) => {
    const source = join(root, "vendor", archive);
    const license = join(source, "LICENSE");
    if (!existsSync(license)) return [];
    return names.flatMap(id => {
      const directory = join(source, folder, id);
      return existsSync(join(directory, "SKILL.md")) ? [{ id, directory, license }] : [];
    });
  }));
}

export function packWorkspaceSkill(source: LibrarySource): Buffer {
  const entries: Zippable = Object.create(null) as Zippable;
  collectFiles(source.directory, "", entries, source.id === "upgrading-dbt" ? "kb" : undefined);
  if (source.license && !entries.LICENSE && !entries["LICENSE.txt"]) {
    entries[basename(source.license)] = readFileSync(source.license);
  }
  return Buffer.from(zipSync(entries, { level: 6, mtime: new Date(2000, 0, 1) }));
}

function collectFiles(directory: string, prefix: string, entries: Zippable, excludedEntry?: string): void {
  const children = readdirSync(directory, { withFileTypes: true }).sort((left, right) => left.name.localeCompare(right.name, "en"));
  for (const child of children) {
    if (child.name.startsWith(".") || ["__pycache__", "node_modules"].includes(child.name)) continue;
    const entry = `${prefix}${child.name}`;
    // The dbt upgrade skill consumes compiled references; its raw corpus is build-time only.
    if (entry === excludedEntry) continue;
    const path = join(directory, child.name);
    if (child.isDirectory()) collectFiles(path, `${entry}/`, entries);
    else if (child.isFile() && (entry === "SKILL.md" || child.name !== "SKILL.md")) entries[entry] = readFileSync(path);
  }
}
