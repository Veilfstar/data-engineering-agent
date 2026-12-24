import { copyFileSync } from "node:fs";

copyFileSync(
  new URL("../web/src/app/data-tasks/workspace-layout.ts", import.meta.url),
  new URL("./src/state/workspace-layout.ts", import.meta.url),
);
