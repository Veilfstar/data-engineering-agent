"""Run native evaluation commands after integration acceptance."""

import argparse
import json
import os
import re
import shutil
import subprocess
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import duckdb
import yaml
from sqlglot import exp, parse_one

from platform_app.free_models import VISION_JUDGE_MODEL, earliest_free_chat, require_free_model
from platform_app.evaluation_records import dacomp_case, record
from platform_app.experiments import GROUPS
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.import_dacomp_gold import GOLD_ROOT, registered_database
from platform_app.runtime.import_dacomp_tasks import registered_source
from platform_app.runtime.prepare_dacomp import registered_analysis_gold
from platform_app.store import setting


NATIVE_BUILD = """
import runpy

import duckdb

# DuckDB 1.5.2 can change DATE to TIMESTAMP while eliminating a ROW_NUMBER
# window over a cast date partition. Preserve the ordinary window plan.
if duckdb.__version__ == "1.5.2":
    connect = duckdb.connect
    def connect_without_window_elimination(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.execute("SET disabled_optimizers = 'top_n_window_elimination'")
        return db
    duckdb.connect = connect_without_window_elimination

runpy.run_path("run.py", run_name="__main__")
"""


class IncompleteBuild(ValueError):
    pass


def native_model_sql(sql):
    if not re.search(r'\bsource"?\s*\.\s*"?raw"?\s*\.', sql, re.IGNORECASE):
        return sql
    query = parse_one(sql, read="duckdb")
    changed = False
    for reference in query.find_all(exp.Table, exp.Column):
        if reference.catalog.casefold() == "source" and reference.db.casefold() == "raw":
            # Datus connects to source.duckdb. The official runner imports these tables into raw.
            reference.set("catalog", None)
            changed = True
    return query.sql(dialect="duckdb") + "\n" if changed else sql


def verify_built_models(database, config_path, contract_path):
    from platform_app.dacomp_prediction import contract_tables, model_entries

    config = yaml.safe_load(config_path.read_text(encoding="utf-8-sig"))
    models = model_entries(config, contract_tables(contract_path))
    expected = {
        (name.split("/")[1].casefold(), table.casefold())
        for name, table in models.items()
    }
    with closing(duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"})) as db:
        rows = db.execute("SELECT lower(table_schema), lower(table_name) FROM information_schema.tables").fetchall()
    missing = sorted(expected - set(rows))
    if missing:
        raise IncompleteBuild("Missing built models: " + ", ".join(f"{layer}.{table}" for layer, table in missing))


def dacomp_de(python, suite_root, args, output):
    if not args.task:
        raise ValueError("DAComp DE requires a task ID")
    starting = registered_source(args.task) if args.source is None else None
    source = starting.parent if starting else args.source.resolve()
    official_runner = None
    if "-evol-" in args.task:
        official = starting or registered_source(args.task)
        official_runner = official.parent / "run.py"
        if starting is None:
            candidate = (source / official.name).resolve()
            if (not candidate.is_relative_to(source) or not candidate.is_file()
                    or sha256(candidate) != sha256(official)):
                raise ValueError("DAComp Evol requires the official starting database")
            starting = candidate
    if starting is not None:
        actual = sha256(starting)
        if args.data_sha256 is not None and args.data_sha256 != actual:
            raise ValueError("The requested source hash differs from the registered start database")
        args.data_sha256 = actual
    predictions, gold = args.predictions.resolve(), (args.gold or GOLD_ROOT).resolve()
    for directory in (predictions, source):
        if gold.is_relative_to(directory) or directory.is_relative_to(gold):
            raise ValueError("The Gold directory must be isolated from all build inputs")
    if not (predictions / args.task / "run.py").is_file() or not gold.is_dir():
        raise ValueError("Missing DAComp run.py or Gold directory")
    config_path = suite_root / "evaluation_config_compare.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))["examples"]
    database_file = config[args.task]["database_file"]
    if Path(database_file).name != database_file or not database_file.endswith(".duckdb"):
        raise ValueError("Invalid database filename in the official evaluation configuration")
    if args.gold is None:
        registered_database(args.task, gold)
    elif not (gold / args.task / database_file).is_file():
        raise ValueError("Gold directory does not contain the selected task's reference database")
    sandbox = output / "isolated_build"
    origin = predictions / args.task
    if not origin.resolve().is_relative_to(predictions) or any(path.is_symlink() for path in origin.rglob("*")):
        raise ValueError("Prediction directory contains links")
    provenance = origin / "provenance.json"
    exported = {}
    if provenance.is_file():
        exported = json.loads(provenance.read_text(encoding="utf-8"))
        if "files" in exported:
            hashes = {
                path.relative_to(origin).as_posix(): sha256(path) for path in origin.rglob("*")
                if path.is_file() and path != provenance
            }
            if exported["files"] != hashes or exported["task"] != args.task:
                raise ValueError("Prediction files do not match the frozen export")
            if starting is not None and exported["source_sha256"] != args.data_sha256:
                raise ValueError("Prediction was exported for a different starting database")
    if official_runner is not None and sha256(origin / "run.py") != sha256(official_runner):
        raise ValueError("DAComp Evol requires the original task run.py")
    shutil.copytree(origin, sandbox, ignore=shutil.ignore_patterns("*.duckdb", "*.duckdb.wal"))
    if exported.get("experiment_group"):
        adapted = {}
        for file in (sandbox / "sql").rglob("*.sql"):
            sql = file.read_text(encoding="utf-8-sig")
            executable_sql = native_model_sql(sql)
            if executable_sql != sql:
                original_hash = sha256(file)
                file.write_text(executable_sql, encoding="utf-8")
                adapted[file.relative_to(sandbox).as_posix()] = {"original": original_hash, "build": sha256(file)}
        if adapted:
            (output / "build_sql_adaptations.json").write_text(json.dumps(adapted, indent=2) + "\n", encoding="utf-8")
    if starting is not None:
        shutil.copyfile(starting, sandbox / starting.name)
        public_rows = source / "raw_data"
        if public_rows.is_dir() and not (sandbox / "raw_data").exists():
            shutil.copytree(public_rows, sandbox / "raw_data")
    handle = f"data-agent-dacomp-build-{output.name}"
    # The official runner commits rows individually. Keep its writes on the Linux
    # filesystem and copy back the finished database once on Docker Desktop.
    build = (
        'directory=$(mktemp -d); cp -a /prediction/. "$directory/"; '
        'cd "$directory"; python -c "$2"; '
        'if [ -f "$1" ]; then cp -- "$1" "/prediction/$1"; fi'
    )
    with (output / "isolated_build.log").open("wb") as log:
        try:
            subprocess.run([
                "docker", "run", "--rm", "--name", handle, "--network", "none", "--read-only", "--tmpfs", "/tmp",
                "--mount", f"type=bind,source={sandbox},target=/prediction",
                "--mount", f"type=bind,source={source},target=/source,readonly",
                "--env", "DACOMP_SOURCE=/source", "--entrypoint", "sh", args.builder_image,
                "-euc", build, "dacomp-build", database_file, NATIVE_BUILD,
            ], stdout=log, stderr=subprocess.STDOUT, check=True, timeout=300)
        except subprocess.TimeoutExpired:
            try:
                subprocess.run(["docker", "stop", "--time", "4", handle], stdout=log, stderr=subprocess.STDOUT,
                               check=False, timeout=15)
            except (OSError, subprocess.SubprocessError):
                pass
            raise
    database = sandbox / database_file
    if not database.is_file() or database.is_symlink():
        raise IncompleteBuild("Isolated prediction build did not produce the requested database")
    if "-impl-" in args.task and exported.get("experiment_group"):
        verify_built_models(database, sandbox / "config/layer_dependencies.yaml", source / "docs/data_contract.yaml")
    scoring = output / "scoring_predictions" / args.task
    scoring.mkdir(parents=True)
    shutil.copyfile(database, scoring / database_file)
    # The upstream evaluator always executes run.py. Build was already executed in isolation.
    (scoring / "run.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    return [
        python, str(suite_root / "evaluate.py"), "single", "--pred_dir", str(scoring.parent),
        "--example_id", args.task, "--gold_dir", str(gold),
        "--config", str(config_path),
        "--mode", "cfs", "--output", str(output / "native_report.json"),
    ]


def prediction_metadata(suite, task, path):
    directory = path / task if suite in {"dacomp-de-impl", "dacomp-de-evol"} else path
    if path.is_file():
        directory = path.parent
    manifest = directory / "provenance.json"
    if not manifest.is_file():
        return {}
    data = json.loads(manifest.read_text(encoding="utf-8"))
    if "experiment_group" not in data:
        return {}  # Exports of checked workflow artifacts predate experiment metadata.
    if data.get("task") != task or data["experiment_group"] not in GROUPS:
        raise ValueError("Unexpected prediction task or experiment group")
    expected = data["files"]
    actual = {}
    for file in directory.rglob("*"):
        if file.is_symlink():
            raise ValueError("Prediction directory contains links")
        if file.is_file() and file != manifest:
            actual[file.relative_to(directory).as_posix()] = sha256(file)
    if expected != actual:
        raise ValueError("Prediction contents differ from the frozen experiment artifacts")
    return data


def preserve_prediction_trace(prediction_path, metadata, output):
    if not metadata.get("trace_sha256"):
        return None
    directory = prediction_path.parent if prediction_path.is_file() else prediction_path
    origin = directory.parent
    trace = origin / "prediction-trace.jsonl"
    if (not origin.is_relative_to((ROOT / "workspaces/evaluation-predictions").resolve())
            or trace.is_symlink() or not trace.is_file() or sha256(trace) != metadata["trace_sha256"]):
        raise ValueError("The prediction trace does not match the frozen experiment artifacts")
    shutil.copyfile(trace, output / trace.name)
    return trace.name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("dacomp-de-impl", "dacomp-de-evol", "dacomp-de-arch", "dacomp-da"))
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--gold", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--builder-image", default="data-agent-datus:0.4.3")
    parser.add_argument("--task")
    parser.add_argument("--evaluator-python", type=Path, required=True)
    parser.add_argument("--judge-model")
    parser.add_argument("--language", choices=("en", "zh"), default="en")
    parser.add_argument("--max-judge-calls", type=int, choices=range(1, 65), default=32)
    parser.add_argument("--data-sha256")
    parser.add_argument("--agent-revision")
    parser.add_argument("--round", type=int, choices=range(1, 6), default=1)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if args.task and (not args.task.startswith("dacomp-") or not args.task.replace("-", "").isalnum()):
        parser.error("Invalid DAComp instance ID")
    if not args.task:
        parser.error("DAComp scoring requires one task ID")
    if args.suite != "dacomp-da" and not args.task.startswith(f"{args.suite}-"):
        parser.error("The task ID does not belong to the selected DAComp suite")
    prediction = prediction_metadata(args.suite, args.task, args.predictions.resolve())
    if prediction:
        if args.data_sha256 and args.data_sha256 != prediction["source_sha256"]:
            parser.error("The source hash differs from the frozen prediction")
        args.data_sha256 = prediction["source_sha256"]
    suite = ROOT / "vendor/DAComp"
    python = str(args.evaluator_python.resolve())
    output = ROOT / "workspaces/evaluations" / uuid4().hex
    output.mkdir(parents=True)
    trace_ref = preserve_prediction_trace(args.predictions.resolve(), prediction, output)
    build_error = None
    if args.suite in {"dacomp-de-impl", "dacomp-de-evol"}:
        cwd = suite / "dacomp-de/evaluation_suite"
        try:
            command = dacomp_de(python, cwd, args, output)
        except (OSError, ValueError, duckdb.Error, subprocess.SubprocessError) as error:
            command = None
            build_error = (
                "ISOLATED_BUILD_INCOMPLETE" if isinstance(error, IncompleteBuild) else
                "SUBMISSION_REJECTED" if isinstance(error, ValueError) else
                "ISOLATED_BUILD_TIMEOUT" if isinstance(error, subprocess.TimeoutExpired) else
                "ISOLATED_BUILD_FAILED"
            )
            with (output / "isolated_build.log").open("a", encoding="utf-8") as log:
                log.write(f"\n{build_error}: {error}\n")
    else:
        architecture = args.suite == "dacomp-de-arch"
        default_arch_gold = suite / "dacomp-de/evaluation_suite_arch/gold"
        gold = (args.gold or (default_arch_gold if architecture else registered_analysis_gold(args.task))).resolve()
        predictions = args.predictions.resolve()
        prediction_workspace = predictions if predictions.is_dir() else predictions.parent
        if prediction_workspace.is_relative_to(gold) or gold.is_relative_to(prediction_workspace):
            parser.error("Gold must be separate from the prediction workspace")
        if architecture:
            if not predictions.is_dir() or not all((gold / name).is_file()
                                                   for name in ("dacomp-arch-gold.jsonl", "dacomp-arch-zh-gold.jsonl")):
                parser.error("DE-Arch requires an official prediction directory and both upstream Gold files")
        else:
            if predictions.suffix != ".jsonl" or not predictions.is_file() or not gold.is_dir():
                parser.error("DA requires a prepared prediction JSONL and separate native metadata")
            require_free_model(VISION_JUDGE_MODEL, "vision")
        args.judge_model = require_free_model(args.judge_model or earliest_free_chat(), "chat")
        cwd = output
        command = [python, "-X", "utf8", "-m", "platform_app.runtime.dacomp_judge", "arch" if architecture else "da",
                   "--acceptance", str(args.acceptance.resolve()),
                   "--predictions", str(predictions), "--task", args.task, "--model", args.judge_model,
                   "--gold", str(gold), "--output", str(output), "--language", args.language,
                   "--max-calls", str(args.max_judge_calls)]
    env = {name: value for name, value in os.environ.items() if not name.endswith(("_API_KEY", "_AUTH_TOKEN"))}
    if args.suite in {"dacomp-de-arch", "dacomp-da"}:
        key = setting("DASHSCOPE_API_KEY")
        if not key:
            parser.error("DAComp rubric scoring requires DASHSCOPE_API_KEY")
        env["BAILIAN_PROJECT_KEY"] = key
        env["PYTHONPATH"] = str(ROOT)
    native_log = output / "native.log"
    if build_error:
        isolated_log = output / "isolated_build.log"
        if isolated_log.is_file():
            shutil.copyfile(isolated_log, native_log)
        else:
            native_log.write_text(build_error + "\n", encoding="utf-8")
        returncode = 1
    else:
        with native_log.open("wb") as log:
            completed = subprocess.run(command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT, check=False)
        returncode = completed.returncode
    metadata = {
        "suite": args.suite, "task": args.task, "round": args.round, "judge_model": args.judge_model,
        "experiment_group": prediction.get("experiment_group"), "model": prediction.get("model"),
        "vision_judge_model": VISION_JUDGE_MODEL if args.suite == "dacomp-da" else None,
        "evaluator_revision": "027ccaf20f0d3743d9291fd575d9bc785a5fe3db",
        "agent_revision": args.agent_revision, "data_sha256": args.data_sha256,
        "budget": {**prediction.get("budget", {}),
                   **({"max_judge_calls": args.max_judge_calls} if args.judge_model else {})},
        "returncode": returncode, "native_log": "native.log",
        "error_category": build_error,
        "native_report": "native_report.json" if (output / "native_report.json").is_file() else None,
    }
    if prediction.get("resumed_from"):
        metadata["resumed_from"] = prediction["resumed_from"]
    if (output / "build_sql_adaptations.json").is_file():
        metadata["build_sql_adaptations"] = "build_sql_adaptations.json"
    cases = dacomp_case(output, metadata)
    cases[0].update(trace_ref=trace_ref, **{
        key: prediction.get(key) for key in ("elapsed_ms", "tokens", "tool_calls")
    })
    if cases[0]["status"] != "COMPLETED" and metadata["returncode"] == 0:
        metadata["returncode"] = 1
    (output / "run.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    record(output, metadata, cases)
    print(output)
    raise SystemExit(metadata["returncode"])


if __name__ == "__main__":
    main()
