"""Verify the four official Harbor tasks with their Oracle, without a model or a formal score."""

import argparse
import json
import os
import subprocess
from pathlib import Path
from uuid import uuid4

from platform_app.evaluation_queue import primary_suite
from platform_app.evaluation_records import harbor_cases
from platform_app.lever import ROOT, sha256
from platform_app.measure import HARBOR_DATUS_IMAGE, harbor_base_image, prepare_harbor_task


def adapt_reference(task):
    if task.name != "dbt-fix-division-by-zero":
        return None
    script = task / "solution/solve.sh"
    before = sha256(script)
    source = script.read_text(encoding="utf-8")
    old = "    group by customer_id\n"
    new = "    group by customer_id, ref.ref_date\n"
    if source.count(old) != 1 or "cross join ref_date ref" not in source:
        raise ValueError("The upstream reference changed. Review its group-by compatibility first.")
    with script.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write(source.replace(old, new, 1))
    return {"file": "solution/solve.sh", "before": before, "after": sha256(script)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    config = primary_suite()
    parser.add_argument("--task", choices=config["tasks"], action="append")
    selected = list(dict.fromkeys(parser.parse_args().task or config["tasks"]))
    tasks = ROOT / "vendor/data-eng-bench/tasks"
    harness = ROOT / ".venv-eval/Scripts/harbor.exe"
    output = ROOT / "workspaces/harbor-preflight" / uuid4().hex
    output.mkdir(parents=True)
    base_image = harbor_base_image()
    runtime = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", HARBOR_DATUS_IMAGE],
        encoding="utf-8", timeout=15,
    ).strip()
    prepared = [
        prepare_harbor_task(tasks / name, output, datus_image=HARBOR_DATUS_IMAGE) for name in selected
    ]
    if any(path.parent != output / "task" for path in prepared):
        raise ValueError("All preflight tasks must use isolated copies of the published task files")
    adaptations = {path.name: result for path in prepared if (result := adapt_reference(path))}
    env = {name: value for name, value in os.environ.items()
           if not name.endswith(("_API_KEY", "_AUTH_TOKEN", "_PROJECT_KEY"))}
    env.update(DB_TYPE="duckdb", TEST_DIR="/tests", DO_NOT_TRACK="1", PYTHONUTF8="1")
    command = [
        str(harness), "run", "--path", str(output / "task"), "--agent", "oracle",
        "--n-attempts", "1", "--n-concurrent", "1", "--jobs-dir", str(output / "harbor"),
        "--ae", "DB_TYPE=duckdb",
    ]
    print(output, flush=True)
    with (output / "native.log").open("wb") as log:
        try:
            run = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                                 check=False, timeout=2400)
            returncode = run.returncode
        except subprocess.TimeoutExpired:
            returncode = 124
    cases = [harbor_cases(output, name, 1)[0] for name in selected]
    summary = {
        "kind": "offline-oracle-preflight",
        "model_calls": 0,
        "returncode": returncode,
        "base_image": base_image,
        "datus_image_id": runtime,
        "plan_sha256": sha256(ROOT / "evaluation/plan.yaml"),
        "reference_adaptations": adaptations,
        "cases": cases,
    }
    (output / "preflight.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary), flush=True)
    return returncode or (0 if all(case["passed"] is True for case in cases) else 1)


if __name__ == "__main__":
    raise SystemExit(main())
