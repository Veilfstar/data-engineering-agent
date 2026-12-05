"""Export the checked platform SQL artifact in the official DAComp DE directory format."""

import argparse
import json
import re
import shutil
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from uuid import UUID

import yaml
from sqlglot import exp, parse

from platform_app import store
from platform_app.lever import ROOT, SOURCE_HASH, sha256
from platform_app.retail import RETAIL_SOURCE_SHA
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.import_dacomp_tasks import registered_source


MODEL_PATH = re.compile(r"sql/(?:[A-Za-z0-9_-]+/)+[A-Za-z0-9_-]+\.sql")


def checked_artifact(artifact_id, owner, suffix):
    with store.connect() as db:
        item = db.execute("""
            SELECT f.*,w.project_id FROM artifact f JOIN task_attempt a ON a.id=f.attempt_id
            JOIN task t ON t.id=a.task_id JOIN workflow w ON w.id=t.workflow_id
            WHERE f.id=%s AND w.owner=%s AND a.status='SUCCESS' AND f.validation_status='PASSED'
        """, (artifact_id, owner)).fetchone()
    if item is None or not item["logical_name"].endswith(suffix) or not store.artifact_matches(item):
        raise ValueError("The checked workflow artifact is unavailable")
    artifact = store.artifact_path(item["relative_path"])
    manifest = store.artifact_path("/".join(item["relative_path"].split("/")[:4] + ["manifest.json"]))
    evidence = json.loads(manifest.read_text(encoding="utf-8"))
    if not any(entry.get("artifact_id") == str(artifact_id) and entry.get("sha256") == item["sha256"]
               for entry in evidence["files"]):
        raise ValueError("The producer manifest does not bind the requested pipeline")
    return artifact, evidence


def write_native_prediction(target, source, models, *, dependencies=None):
    target = target.resolve()
    source = source.resolve()
    if target.is_relative_to(source) or source.is_relative_to(target):
        raise ValueError("Prediction and official inputs must use separate directories")
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    dependency_path = dependencies or source / "config/layer_dependencies.yaml"
    configuration = yaml.safe_load(dependency_path.read_text(encoding="utf-8-sig"))
    layers = configuration.get("layers", configuration.get("data_layers")) if isinstance(configuration, dict) else None
    if not isinstance(layers, dict):
        raise ValueError("Invalid layer dependency configuration")
    for name, file in models.items():
        if not MODEL_PATH.fullmatch(name):
            raise ValueError(f"Invalid model path: {name}")
        relative = PurePosixPath(name)
        layer = layers.get(relative.parts[1])
        if (not (source / name).is_file()
                and (not isinstance(layer, dict) or ("tables" in layer and relative.stem not in layer["tables"]))):
            raise ValueError(f"New model is missing from the task's layer dependencies: {name}")
        statements = parse(file.read_text(encoding="utf-8-sig"), read="duckdb")
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError(f"The native runner expects one model query at {name}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".prediction-", dir=target.parent) as temporary:
        staging = Path(temporary) / "prediction"
        shutil.copytree(source, staging, ignore=shutil.ignore_patterns("*.duckdb", "*.duckdb.wal", "raw_data"))
        if dependencies is not None:
            shutil.copyfile(dependencies, staging / "config/layer_dependencies.yaml")
        for name, file in models.items():
            destination = staging / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(file, destination)
        staging.rename(target)


def write_prediction(target, pipeline, source_name, source_hash, database):
    relative = PurePosixPath(source_name)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts or "\\" in source_name:
        raise ValueError("Source filename must be relative to the isolated task input")
    if PurePosixPath(database).name != database or "\\" in database or not database.endswith(".duckdb"):
        raise ValueError("Unsafe database filename in upstream scoring configuration")
    target.mkdir(parents=True, exist_ok=False)
    (target / "sql").mkdir()
    payload = pipeline.read_bytes()
    pipeline_hash = sha256(pipeline)
    (target / "sql/pipeline.sql").write_bytes(payload)
    script = f'''"""Rebuild the official DAComp database from the locked source and platform SQL."""
from hashlib import file_digest, sha256
from pathlib import Path
from shutil import copyfile
import os

import duckdb

root = Path(__file__).resolve().parent
source_root = Path(os.environ["DACOMP_SOURCE"]).resolve()
source = (source_root / {str(relative)!r}).resolve()
if not source.is_relative_to(source_root):
    raise ValueError("Source escaped the isolated task input")
with source.open("rb") as stream:
    if file_digest(stream, "sha256").hexdigest() != {source_hash!r}:
        raise ValueError("Source does not match the checked workflow")
payload = (root / "sql/pipeline.sql").read_bytes()
if sha256(payload).hexdigest() != {pipeline_hash!r}:
    raise ValueError("SQL does not match the checked workflow")
target = root / {database!r}
if target.exists() or target.is_symlink():
    raise FileExistsError(target)
copyfile(source, target)
with duckdb.connect(str(target), config={{"enable_external_access": "false"}}) as connection:
    connection.execute("BEGIN TRANSACTION")
    connection.execute(payload.decode("utf-8"))
    connection.execute("COMMIT")
'''
    (target / "run.py").write_text(script, encoding="utf-8")
    return pipeline_hash


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--artifact", type=UUID)
    parser.add_argument("--model", action="append", default=[], metavar="SQL_PATH=ARTIFACT_ID")
    parser.add_argument("--dependencies", type=UUID)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--source-file")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    configuration = ROOT / "vendor/DAComp/dacomp-de/evaluation_suite/evaluation_config_compare.yaml"
    examples = yaml.safe_load(configuration.read_text(encoding="utf-8"))["examples"]
    if args.task not in examples:
        parser.error("Unknown DAComp DE task")
    if bool(args.artifact) == bool(args.model):
        parser.error("Supply a pipeline artifact or individual model artifacts")
    if "-evol-" in args.task and args.artifact:
        parser.error("DAComp Evol uses the official build script and individual model artifacts")
    if args.dependencies and not args.model:
        parser.error("A dependency artifact must accompany individual model artifacts")
    if (args.source is None) != (args.source_file is None):
        parser.error("Provide both --source and --source-file or use the registered task source")
    if args.source is None:
        source = registered_source(args.task)
        root, source_name = source.parent, source.name
    else:
        root, source_name = args.source.resolve(), args.source_file
        source = (root / source_name).resolve()
    if not source.is_relative_to(root) or not source.is_file():
        parser.error("Invalid input snapshot path")
    checksum = sha256(source)
    if checksum in {SOURCE_HASH, RETAIL_SOURCE_SHA}:
        parser.error("Development snapshots cannot be used for the formal task")
    destination = args.output.resolve() / args.task
    if destination.is_relative_to(root) or root.is_relative_to(destination):
        parser.error("Use a prediction directory separate from the source snapshot")
    provenance = {"task": args.task, "source_sha256": checksum, "evaluator_config_sha256": sha256(configuration)}

    def checked(artifact_id, suffix):
        file, evidence = checked_artifact(artifact_id, "local-operator", suffix)
        if evidence.get("source_schema_version") != checksum:
            raise ValueError("The checked artifact was produced from a different source snapshot")
        return file

    if args.artifact:
        pipeline = checked(args.artifact, "pipeline.sql")
        exported = write_prediction(destination, pipeline, source_name, checksum, examples[args.task]["database_file"])
        provenance.update(pipeline_artifact=str(args.artifact), pipeline_sha256=exported)
    else:
        official = registered_source(args.task)
        if sha256(official) != checksum:
            parser.error("Native model predictions require the registered official task snapshot")
        models = {}
        records = {}
        for edit in args.model:
            name, separator, identifier = edit.partition("=")
            if not separator or not MODEL_PATH.fullmatch(name) or name in models:
                parser.error(f"Invalid or duplicate model mapping {name}")
            models[name] = checked(UUID(identifier), ".sql")
            records[name] = {"artifact": identifier, "sha256": sha256(models[name])}
        dependencies = checked(args.dependencies, ".yaml") if args.dependencies else None
        write_native_prediction(destination, official.parent, models, dependencies=dependencies)
        provenance.update(models=records, native_runner_sha256=sha256(official.parent / "run.py"))
        if args.dependencies:
            provenance["dependencies"] = {"artifact": str(args.dependencies), "sha256": sha256(dependencies)}
    provenance["files"] = {
        path.relative_to(destination).as_posix(): sha256(path)
        for path in destination.rglob("*") if path.is_file()
    }
    (destination / "provenance.json").write_text(json.dumps(provenance, indent=2), encoding="utf-8")
    print(destination)


if __name__ == "__main__":
    main()
