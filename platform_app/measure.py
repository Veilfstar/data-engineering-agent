"""Launch the pinned native BIRD baseline or Harbor dataset evaluation."""

import argparse
import json
import os
import shutil
import subprocess
import time
import tomllib
from pathlib import Path
from uuid import UUID, uuid4

import yaml
from psycopg import OperationalError

from platform_app import store
from platform_app.evaluation_records import bird_cases, harbor_cases, harbor_evidence_sha256, record
from platform_app.experiments import (
    GROUPS, HARBOR_CONTINUATION_STEPS, HARBOR_EXECUTION_PROTOCOL, HARBOR_OUTPUT_TOKENS, MAX_STEPS,
)
from platform_app.free_models import BASE_URL, EXHAUSTED_SETTING, earliest_free_chat, require_free_model
from platform_app.lever import ROOT, sha256
from platform_app.harbor_contract import harness_sha256, local_task_sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.store import setting

HARBOR_DATUS_IMAGE = "data-agent-datus:0.4.3"


def harbor_base_image():
    pin = next(line for line in (ROOT / "locks/retail-source.txt").read_text(encoding="utf-8").splitlines()
               if line.startswith("ghcr.io/") and "@sha256:" in line)
    image, digest = pin.rsplit("@", 1)
    available = subprocess.check_output(["docker", "image", "inspect", "--format", "{{json .RepoDigests}}", image],
                                        encoding="utf-8", timeout=15)
    repository = image.rsplit(":", 1)[0]
    if f"{repository}@{digest}" not in (json.loads(available) or []):
        raise ValueError("The local Data-Eng-Bench base image does not match its pinned digest")
    return pin


def prepare_harbor_task(task, output, *, datus_image=None):
    relative = Path("environment/docker-compose.yaml")
    original = task / relative
    if not original.is_file():
        return task
    config = yaml.safe_load(original.read_text(encoding="utf-8"))
    legacy = {
        "${HOST_VERIFIER_LOGS_PATH}:${ENV_VERIFIER_LOGS_PATH}",
        "${HOST_AGENT_LOGS_PATH}:${ENV_AGENT_LOGS_PATH}",
    }
    modified = False
    for service in config.get("services", {}).values():
        if "volumes" in service:
            old = service["volumes"]
            volumes = [volume for volume in old if not isinstance(volume, str) or volume not in legacy]
            if len(volumes) != len(old):
                service["volumes"] = volumes
                modified = True
    if not modified and not datus_image:
        return task
    # Harbor 0.25 already mounts or copies its own log directories.
    prepared = output / "task" / task.name
    shutil.copytree(task, prepared)
    if modified:
        (prepared / relative).write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    if datus_image:
        dockerfile = prepared / "environment/Dockerfile"
        with dockerfile.open("a", encoding="utf-8") as stream:
            stream.write(f"\nCOPY --from={datus_image} /opt/datus /opt/datus\n")
    return prepared


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("bird", "harbor"))
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--task", nargs="+", required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 6), default=3)
    parser.add_argument("--model")
    parser.add_argument("--deepseek", action="store_true", help="Use authorized DeepSeek account billing for Harbor")
    parser.add_argument("--group", choices=GROUPS, default="native_datus")
    parser.add_argument("--data-sha256")
    parser.add_argument("--harness-sha256")
    parser.add_argument("--acceptance-sha256")
    parser.add_argument("--local-task-sha256")
    parser.add_argument("--run-id", type=UUID, help="Reserved ID supplied by the evaluation runner")
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if args.acceptance_sha256 and sha256(args.acceptance) != args.acceptance_sha256:
        parser.error("The acceptance record changed before execution")
    frozen_harness = harness_sha256(ROOT) if args.suite == "harbor" else None
    if args.harness_sha256 and args.harness_sha256 != frozen_harness:
        parser.error("The queued Harbor harness changed before execution")
    if len(args.task) != len(set(args.task)):
        parser.error("The evaluation task list contains duplicates")
    exhausted = setting(EXHAUSTED_SETTING, "")
    if args.deepseek and (args.suite != "harbor" or args.model not in {None, "deepseek-flash"}):
        parser.error("Direct DeepSeek billing supports Harbor with deepseek-flash only")
    if not args.deepseek and args.model and args.model in {name.strip() for name in exhausted.split(",")}:
        parser.error("The requested model's free quota is already exhausted")
    model = "deepseek-flash" if args.deepseek else require_free_model(
        args.model or earliest_free_chat(exhausted=exhausted), "chat")
    if args.suite == "bird" and args.group != "native_datus":
        parser.error("Use bird_prediction for platform BIRD experiment groups")
    if args.suite == "harbor":
        store.migrate()
    output = ROOT / "workspaces/evaluations" / (args.run_id or uuid4()).hex
    output.mkdir(parents=True)
    executable = str(args.executable.resolve())
    if args.suite == "bird":
        if not args.config or not all(item.isdecimal() for item in args.task):
            parser.error("BIRD requires a prepared isolated config and numeric task IDs")
        if any(int(item) in {0, 1} for item in args.task):
            parser.error("BIRD question IDs 0 and 1 are reserved for development validation")
        cwd = output
        base = yaml.safe_load(args.config.read_text(encoding="utf-8"))
        agent = base["agent"]
        agent["home"] = (output / "agent-home").as_posix()
        agent["filesystem"] = {"strict": True}
        agent["providers"] = {}
        agent["target"] = "bailian_free"
        agent["models"] = {"bailian_free": {
            "type": "openai", "base_url": BASE_URL, "api_key": "${BAILIAN_PROJECT_KEY}",
            "model": model, "enable_thinking": False,
        }}
        config_path = output / "agent.yml"
        config_path.write_text(yaml.safe_dump(base), encoding="utf-8")
        command = [
            executable, "multi-round-benchmark", "--config", str(config_path),
            "--datasource", "bird_sqlite", "--benchmark", "bird_dev", "--workflow", "chat_agentic",
            "--round", str(args.rounds), "--workers", "1", "--task_ids", *args.task,
            "--summary_report_file", str(output / "native_summary.json"),
        ]
    else:
        base_image = harbor_base_image()
        if len(args.task) != 1 or not args.task[0].replace("-", "").isalnum():
            parser.error("Harbor requires one local Data-Eng-Bench task identifier per run")
        cwd = ROOT / "vendor/data-eng-bench"
        task = cwd / "tasks" / args.task[0]
        if not (task / "task.toml").is_file():
            parser.error("Harbor task is missing from the pinned dataset")
        dataset = tomllib.loads((cwd / "dataset.toml").read_text(encoding="utf-8"))
        identity = next((item for item in dataset["tasks"] if item["name"] == f"snowflake-labs/{task.name}"), None)
        if not identity:
            parser.error("Harbor task is not registered in the pinned dataset")
        pinned = identity["digest"].removeprefix("sha256:")
        if args.data_sha256 and args.data_sha256 != pinned:
            parser.error("Supplied data hash does not match the official task digest")
        args.data_sha256 = pinned
        local_digest = local_task_sha256(task)
        if args.local_task_sha256 and args.local_task_sha256 != local_digest:
            parser.error("The sampled Harbor task changed before execution")
        datus_image_id = subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", HARBOR_DATUS_IMAGE],
            encoding="utf-8", timeout=15,
        ).strip()
        prepared_task = prepare_harbor_task(task, output, datus_image=HARBOR_DATUS_IMAGE)
        command = [
            executable, "run", "--path", str(prepared_task), "--agent", "platform_app.harbor_adapter:DatusHarborAgent",
            "--model", f"openai/{model}", "--n-attempts", str(args.rounds), "--n-concurrent", "1",
            "--jobs-dir", str(output / "harbor"),
            "--ae", "DB_TYPE=duckdb", "--ak", f"experiment_group={args.group}",
        ]
        if args.deepseek:
            command.extend(["--ak", "provider=deepseek"])
    env = {name: value for name, value in os.environ.items() if not name.endswith(("_API_KEY", "_AUTH_TOKEN"))}
    key_name = "DEEPSEEK_API_KEY" if args.deepseek else "DASHSCOPE_API_KEY"
    key = setting(key_name)
    if not key:
        parser.error(f"The selected provider requires {key_name}")
    env["HARBOR_DEEPSEEK_KEY" if args.deepseek else "BAILIAN_PROJECT_KEY"] = key
    env["PYTHONPATH"] = str(ROOT)
    env["DO_NOT_TRACK"] = "1"
    env["PYTHONUTF8"] = "1"
    if args.suite == "harbor":
        env["DB_TYPE"] = "duckdb"
        env["TEST_DIR"] = "/tests"
    with (output / "native.log").open("wb") as log:
        process = subprocess.run(command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT, check=False)
    upstream_revisions = dict(
        line.split() for line in (ROOT / "locks/upstream-commits.txt").read_text(encoding="utf-8").splitlines() if line
    )
    metadata = {
        "suite": args.suite, "tasks": args.task, "model": model, "rounds": args.rounds,
        "agent_revision": upstream_revisions["Datus-agent"], "experiment_group": args.group,
        "evaluator_revision": upstream_revisions["Datus-agent" if args.suite == "bird" else "data-eng-bench"],
        "budget": {"rounds": args.rounds, "provider": "deepseek" if args.deepseek else "bailian"},
        "data_sha256": args.data_sha256,
        "returncode": process.returncode, "native_log": "native.log",
        "native_report": "native_summary.json" if (output / "native_summary.json").is_file() else None,
    }
    if args.suite == "harbor":
        metadata["budget"].update(max_steps=MAX_STEPS, max_output_tokens=HARBOR_OUTPUT_TOKENS,
                                  continuation_max_steps=HARBOR_CONTINUATION_STEPS if args.deepseek else 0,
                                  base_image=base_image, datus_image_id=datus_image_id,
                                  execution_protocol=HARBOR_EXECUTION_PROTOCOL, harness_sha256=frozen_harness,
                                  local_task_sha256=local_digest)
    cases = bird_cases(output, args.task, args.rounds) if args.suite == "bird" else harbor_cases(
        output, args.task[0], args.rounds, expected_group=args.group,
    )
    completion_check = any if args.suite == "harbor" else all
    if completion_check(case["status"] != "COMPLETED" for case in cases):
        metadata["returncode"] = metadata["returncode"] or 1
    if frozen_harness:
        metadata["evidence_sha256"] = harbor_evidence_sha256(output, cases)
    integrity_error = None
    try:
        if frozen_harness and (harness_sha256(ROOT) != frozen_harness or local_task_sha256(task) != local_digest):
            integrity_error = "HARNESS_REVISION_MISMATCH"
        if args.acceptance_sha256 and sha256(args.acceptance) != args.acceptance_sha256:
            integrity_error = "ACCEPTANCE_REVISION_MISMATCH"
    except (OSError, ValueError):
        integrity_error = "EVALUATION_INPUT_UNAVAILABLE"
    if integrity_error:
        metadata["integrity_error"] = integrity_error
        metadata["returncode"] = 1
        for case in cases:
            case.update(status="FAILED", native_score=None, passed=None, error_category=integrity_error)
    if args.suite == "harbor":
        metadata["attribution"] = []
        for case in cases:
            items = [item for item in case["attribution"]
                     if not integrity_error or item["phase"] != "verification"]
            if integrity_error:
                items.append({"category": integrity_error, "phase": "integrity", "action": "observed"})
            if items:
                metadata["attribution"].append({"task_id": case["task_id"], "round": case["round"], "items": items})
    receipt = output / "run.json"
    staged_receipt = receipt.with_suffix(".tmp")
    staged_receipt.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    staged_receipt.replace(receipt)
    # Keep the native evidence discoverable if PostgreSQL is down during indexing.
    print(output, flush=True)
    for attempt in range(6):
        try:
            record(output, metadata, cases)
            break
        except OperationalError:
            if attempt == 5:
                raise
            time.sleep(5)
    raise SystemExit(metadata["returncode"])


if __name__ == "__main__":
    main()
