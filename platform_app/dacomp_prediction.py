"""Generate DAComp predictions from one isolated official task."""

import argparse
import asyncio
import json
import re
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

import duckdb
import httpx
import yaml
from sqlglot import exp, parse_one

from platform_app.bird_prediction import native_prediction, serving_case
from platform_app.dacomp_charts import add_charts
from platform_app.experiments import GROUPS, MAX_OUTPUT_TOKENS, MAX_STEPS, scheduled_stages
from platform_app.export_dacomp import MODEL_PATH, write_native_prediction
from platform_app.export_dacomp_report import write_analysis, write_blueprint
from platform_app.free_models import earliest_free_chat, require_free_model
from platform_app.lever import ROOT, sha256
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.agent_client import assistant_markdown, assistant_sql, prediction_failure_category, trace_usage
from platform_app.runtime.import_dacomp_tasks import TASK_ROOT, formal_source
from platform_app.runtime.prepare_dacomp import registered_analysis


SOURCE = "dacomp_task"
TASK_ID = re.compile(r"dacomp-(?:de-(?:impl|evol|arch)-|(?:zh-)?)\d{3}")
MAX_MODELS = 120
ENGINEERING_OUTPUT_TOKENS = 8192
ENGINEERING_TIMEOUT = 180
ENGINEERING_PROTOCOL = "read-only-response-v7"
ENGINEERING_RESPONSE = (
    "Return one DuckDB SELECT in a SQL code block. The official runner materializes it. "
    "Use the supplied schema and contract first. If verification is necessary, make at most "
    "three read-only inspection calls and cap preview queries at 20 rows. Return the SQL "
    "in the response; the runner saves the artifact from that response. Use compact SQL "
    "and factor repeated expressions into a CTE. Omit explanation outside the code block."
)


def engineering_budget(protocol=ENGINEERING_PROTOCOL):
    return {"max_steps": MAX_STEPS, "max_output_tokens": ENGINEERING_OUTPUT_TOKENS, "max_models": MAX_MODELS,
            "seconds_per_model": ENGINEERING_TIMEOUT, "prediction_protocol": protocol}


def model_entries(config, contracts):
    layers = config.get("layers", config.get("data_layers"))
    order = config.get("execution_order", {})
    entries = {}
    for layer, spec in layers.items():
        tables = order.get(layer, spec.get("tables", [])) if isinstance(order, dict) else spec.get("tables", [])
        if not tables:
            tables = [name for name, (source_layer, _) in contracts.items() if source_layer == layer]
        if isinstance(tables, dict):
            tables = list(tables)
        for table in tables:
            name = table.get("name") if isinstance(table, dict) else table
            path = f"sql/{layer}/{name}.sql"
            if not MODEL_PATH.fullmatch(path) or path in entries:
                raise ValueError(f"Invalid or duplicate configured model {path}")
            entries[path] = name
    return entries


def contract_tables(path):
    if not path.is_file():
        return {}
    raw = path.read_text(encoding="utf-8-sig")
    try:
        spec = yaml.safe_load(raw)
    except yaml.scanner.ScannerError as error:
        if "unknown escape character" not in error.problem:
            raise
        # Some public contract strings contain regex escapes written inside YAML double quotes.
        spec = yaml.safe_load(re.sub(r'(?<!\\)\\(?![0abtnvfre "/\\N_LPxuU])', r'\\\\', raw))
    tables = {}
    for phase_name, phase in spec.items():
        if not isinstance(phase, dict):
            continue
        for key, rows in phase.items():
            if not isinstance(rows, list) or (key != "tables" and not key.endswith("_models")):
                continue
            layer = phase_name.removesuffix("_contract") if key == "tables" else key.removesuffix("_models")
            for table in rows:
                if isinstance(table, dict) and isinstance(table.get("name"), str):
                    tables[table["name"]] = (layer, table)
    return tables


def fenced_result(answer, language):
    fenced = re.fullmatch(rf"```(?:{language})?\s*\n(.*?)\n```", answer.strip(), flags=re.DOTALL | re.IGNORECASE)
    return fenced[1] if fenced else answer


def source_catalog(database, ontology):
    with closing(duckdb.connect(str(database), read_only=True, config={"enable_external_access": "false"})) as db:
        rows = db.execute("""
            SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns
            ORDER BY table_schema, table_name, ordinal_position
        """).fetchall()
        tables = {}
        for schema, table, column, datatype in rows:
            tables.setdefault(f"{schema}.{table}", {})[column] = datatype
        result = {"tables": tables}
        if ontology:
            result["declared_keys"] = db.execute("""
                SELECT schema_name, table_name, constraint_type, constraint_column_names,
                       referenced_table, referenced_column_names
                FROM duckdb_constraints()
                WHERE constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY', 'UNIQUE')
                ORDER BY schema_name, table_name, constraint_index
            """).fetchall()
        return result


def evolve_plan(answer, root, config):
    data = json.loads(fenced_result(answer, "json"))
    paths = data.get("models") if isinstance(data, dict) else None
    if not isinstance(paths, list) or not paths or len(paths) > MAX_MODELS:
        raise ValueError("Evolution plan must contain a bounded list of model paths")
    layers = config.get("layers", config.get("data_layers"))
    mapping = {}
    for path in paths:
        if not isinstance(path, str) or not MODEL_PATH.fullmatch(path) or path in mapping:
            raise ValueError(f"Invalid or duplicate evolution model {path!r}")
        parts = Path(path).parts
        if parts[1] not in layers:
            raise ValueError(f"Evolution model uses an unsupported layer: {path}")
        name = Path(path).stem
        if not (root / path).is_file():
            spec = layers[parts[1]]
            tables = spec.get("tables")
            if tables is not None and (not isinstance(tables, list) or any(not isinstance(item, str) for item in tables)):
                raise ValueError(f"Cannot extend this task's layer configuration with {path}")
            if len(parts) != 3 or any((root / "sql" / parts[1]).rglob(f"{name}.sql")):
                raise ValueError(f"New model must have a unique file at sql/<layer>/<name>.sql: {path}")
            if tables is not None and name not in tables:
                tables.append(name)
                order = config.get("execution_order", {})
                layer_order = order.get(parts[1]) if isinstance(order, dict) else None
                if isinstance(layer_order, list) and name not in layer_order:
                    layer_order.append(name)
        mapping[path] = name
    return mapping


def check_columns(query, contract):
    expected = {col["name"].casefold() for col in contract.get("columns", [])
                if isinstance(col, dict) and isinstance(col.get("name"), str)}
    if not expected:
        return
    select = parse_one(query, read="duckdb")
    if any(item.is_star for item in select.selects):
        return
    missing = expected - {name.casefold() for name in select.named_selects}
    if missing:
        raise ValueError(f"SQL output is missing contract fields: {', '.join(sorted(missing))}")


def declared_inputs(contract, prepared_names, contracts):
    declared = contract.get("source_models") or []
    if isinstance(declared, str):
        declared = [declared]
    prepared = {}
    for name in prepared_names:
        _, layer, file = name.split("/")
        table = Path(file).stem
        relation = f"{layer}.{table}"
        if relation not in declared and table not in declared:
            continue
        _, upstream = contracts.get(table, (None, {}))
        prepared[relation] = {
            "grain": upstream.get("grain"),
            "columns": {col["name"]: col.get("data_type") for col in upstream.get("columns", [])
                        if isinstance(col, dict) and isinstance(col.get("name"), str)},
        }
    return prepared


def resolve_staging_source(name, contract, catalog):
    documented = contract.get("source_table")
    if not isinstance(documented, str) or documented in catalog or not name.startswith("sql/staging/"):
        return contract
    stem = Path(name).stem
    if not re.fullmatch(r"stg_\w+__\w+", stem):
        return contract
    physical_stem = stem.removeprefix("stg_").replace("__", "_", 1)
    candidates = [table for table in catalog if table in {f"raw.{physical_stem}", f"raw.{physical_stem}_data"}]
    if len(candidates) != 1:
        return contract
    return contract | {"source_table": candidates[0], "documented_source_alias": documented}


def save_checkpoint(output, experiment, files):
    records = {
        name: {"sql": sha256(path), "trace": sha256(path.with_suffix(".jsonl"))}
        for name, path in files.items()
    }
    temporary = output / "checkpoint.json.tmp"
    temporary.write_text(json.dumps({"experiment": experiment, "models": records}, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output / "checkpoint.json")


def read_checkpoint(previous):
    previous = previous.resolve()
    if not previous.is_relative_to((ROOT / "workspaces/evaluation-predictions").resolve()):
        raise ValueError("Resume directory is outside the prediction workspace")
    return json.loads((previous / "checkpoint.json").read_text(encoding="utf-8"))


def restore_checkpoint(previous, output, experiment, models):
    previous = previous.resolve()
    checkpoint = read_checkpoint(previous)
    records = checkpoint["models"]
    if checkpoint["experiment"] != experiment or list(records) != list(models)[:len(records)]:
        raise ValueError("Resume requires the same task, source, model, budget, and model order")
    restored = {}
    for index, name in enumerate(records, start=1):
        stem = f"model-{index:03d}"
        for extension, key in (("sql", "sql"), ("jsonl", "trace")):
            file = previous / "traces" / f"{stem}.{extension}"
            if file.is_symlink() or not file.is_file() or sha256(file) != records[name][key]:
                raise ValueError(f"Checkpoint file failed integrity verification: {name}")
            shutil.copyfile(file, output / "traces" / file.name)
        restored[name] = output / "traces" / f"{stem}.sql"
    return restored


def prediction_evidence(output, traces, started):
    bundle = output / "prediction-trace.jsonl"
    usage = []
    with bundle.open("xb") as combined:
        for trace in traces:
            usage.append(trace_usage(trace))
            with trace.open("rb") as stream:
                shutil.copyfileobj(stream, combined)
    totals = [tokens for tokens, _ in usage if tokens is not None]
    return {
        "trace_sha256": sha256(bundle), "elapsed_ms": int((monotonic() - started) * 1000),
        "tokens": sum(totals) if totals and len(totals) == len(usage) else None,
        "tool_calls": sum(count for _, count in usage),
    }


async def run_engineering(task, starting, output, model, group, *, resume=None, protocol=ENGINEERING_PROTOCOL):
    started = monotonic()
    root = starting.parent
    original_config = root / "config/layer_dependencies.yaml"
    config_text = original_config.read_text(encoding="utf-8-sig")
    config = yaml.safe_load(config_text)
    evol = "-evol-" in task
    features = GROUPS[group]
    evidence = output / "traces"
    evidence.mkdir()
    catalog = source_catalog(starting, "ontology" in features)
    contracts = contract_tables(root / "docs/data_contract.yaml")
    models = model_entries(config, contracts) if not evol else {}
    question = (root / "question.md").read_text(encoding="utf-8-sig") if evol else ""
    existing = {file.relative_to(root).as_posix(): file for file in (root / "sql").rglob("*.sql")}
    metadata = {
        "task": task, "model": model, "experiment_group": group, "features": sorted(features),
        "budget": engineering_budget(protocol),
        "source_sha256": sha256(starting),
    }
    experiment = metadata | {
        "task_contract_sha256": sha256(root / "docs/data_contract.yaml") if (root / "docs/data_contract.yaml").is_file() else None,
        "execution_order_sha256": sha256(original_config), "native_runner_sha256": sha256(root / "run.py"),
    }
    sql_files = restore_checkpoint(resume, output, experiment, models) if resume else {}
    if sql_files:
        metadata["resumed_from"] = {
            "prediction_id": resume.name,
            "restored_models": len(sql_files),
        }
        save_checkpoint(output, experiment, sql_files)
    extra = []
    if "memory" in features:
        extra.append("Reviewed practice: align join keys to the declared grain and guard undefined ratios.")
    if "contract" in features and protocol == "read-only-response-v4":
        extra.append("Check output names, grain and null handling against every declared constraint.")
    elif "contract" in features:
        extra.extend([
            "Apply the declared row removal, nullification, and correction actions independently. "
            "Preserve the argument list and semantics of any SQL functions specified verbatim.",
            "Check output aliases, types, grain, and joins against the contract. Preserve source timestamps "
            "unless the contract specifies a conversion. Use a fixed reporting date only when the "
            "public task provides one.",
        ])

    with TemporaryDirectory(prefix="case-", dir=output) as temporary:
        public = Path(temporary)
        shutil.copyfile(starting, public / "source.duckdb")
        if sha256(public / "source.duckdb") != metadata["source_sha256"]:
            raise ValueError("The isolated DuckDB copy failed integrity verification")
        with serving_case(public, model, MAX_STEPS, datasource=SOURCE, dialect="duckdb",
                          filename="source.duckdb", max_output_tokens=ENGINEERING_OUTPUT_TOKENS,
                          metadata_tools_only=protocol == ENGINEERING_PROTOCOL) as endpoint:
            async def plan():
                trace = evidence / "plan.jsonl"
                request = {
                    "task": question, "existing_models": sorted(existing), "layer_config": config,
                    "catalog": catalog, "reviewed_guidance": extra,
                    "output": 'Return one JSON block of the form {"models": ["sql/layer/table.sql"]}. '
                              "List changed or new models only and reuse the exact paths of existing models.",
                }
                await native_prediction(endpoint, model, json.dumps(request, ensure_ascii=False), trace,
                                        MAX_STEPS, subagent=None, datasource=SOURCE)
                models.update(evolve_plan(assistant_markdown(trace), root, config))

            async def generate_models():
                if not models or len(models) > MAX_MODELS:
                    raise ValueError("Task exceeds the model count budget or declares no models")
                for index, (name, table) in enumerate(models.items(), start=1):
                    if name in sql_files:
                        continue
                    trace = evidence / f"model-{index:03d}.jsonl"
                    _, spec = contracts.get(table, (None, {}))
                    if "contract" in features and protocol in {"read-only-response-v6", ENGINEERING_PROTOCOL}:
                        spec = resolve_staging_source(name, spec, catalog["tables"])
                    prompt = {
                        "target_model": name, "task": question, "model_contract": spec,
                        "source_catalog": catalog, "layer_config": config,
                        "prepared_model_names": list(sql_files),
                        "existing_sql": existing[name].read_text(encoding="utf-8-sig") if name in existing else None,
                        "reviewed_guidance": extra,
                        "output": (
                            "Return the completed single DuckDB SELECT inline in the native sql response field. "
                            "Use the provided catalog for SQL generation. The runner validates and executes it "
                            "afterward. Do not write a file or add a preview limit." if protocol == ENGINEERING_PROTOCOL
                            else ENGINEERING_RESPONSE
                        ),
                    }
                    if "contract" in features and protocol != "read-only-response-v4":
                        prompt["declared_prepared_inputs"] = declared_inputs(spec, sql_files, contracts)
                    await native_prediction(endpoint, model, json.dumps(prompt, ensure_ascii=False), trace,
                                            MAX_STEPS, subagent="gen_sql", datasource=SOURCE,
                                            timeout_seconds=ENGINEERING_TIMEOUT)
                    query = assistant_sql(trace)
                    if not query:
                        raise ValueError(f"Datus did not produce SQL for {name}")
                    if "contract" in features:
                        check_columns(query, spec)
                    file = evidence / f"model-{index:03d}.sql"
                    file.write_text(query, encoding="utf-8")
                    sql_files[name] = file
                    if not evol:
                        save_checkpoint(output, experiment, sql_files)

            stages = [("plan", plan, 140)] if evol else []
            stages.append(("predict", generate_models,
                           (ENGINEERING_TIMEOUT + 25) * max(len(models), MAX_MODELS if evol else 1)))
            if "scheduler" in features:
                await scheduled_stages("dacomp", stages, metadata)
            else:
                for _, action, timeout in stages:
                    async with asyncio.timeout(timeout):
                        await action()
    dependencies = evidence / "layer_dependencies.yaml"
    if sql_files.keys() != models.keys():
        raise ValueError("The official submission is missing configured model SQL")
    if config != yaml.safe_load(config_text):
        dependencies.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8")
    destination = output / "predictions" / task
    write_native_prediction(destination, root, sql_files, dependencies=dependencies if dependencies.is_file() else None)
    metadata.update(
        native_runner_sha256=sha256(root / "run.py"),
        files={file.relative_to(destination).as_posix(): sha256(file)
               for file in destination.rglob("*") if file.is_file()},
    )
    traces = sorted(evidence.glob("*.jsonl"), key=lambda path: (path.name != "plan.jsonl", path.name))
    metadata.update(prediction_evidence(output, traces, started))
    (destination / "provenance.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return destination


def analysis_question(task, database, checksum):
    if database is None or checksum is None or not re.fullmatch(r"[0-9a-fA-F]{64}", checksum):
        raise ValueError("DA requires one official task SQLite file and its SHA-256")
    if database.name != f"{task}.sqlite" or database.is_symlink() or sha256(database) != checksum.lower():
        raise ValueError("The DA database does not match the requested task and hash")
    language = "tasks_zh" if task.startswith("dacomp-zh-") else "tasks"
    question_file = ROOT / "vendor/DAComp/dacomp-da" / language / ("dacomp-da-zh.jsonl" if language == "tasks_zh" else "dacomp-da.jsonl")
    with question_file.open(encoding="utf-8-sig") as questions:
        question = next((item["instruction"] for item in map(json.loads, questions)
                         if item["instance_id"] == task), None)
    if not question:
        raise ValueError("DA task is absent from the fixed public question list")
    return question


async def run_document(task, output, model, group, *, database=None, checksum=None):
    started = monotonic()
    architecture = task.startswith("dacomp-de-arch-")
    features = GROUPS[group]
    if architecture:
        root = TASK_ROOT / task
        question_file = root / "question.md"
        question = question_file.read_text(encoding="utf-8-sig")
        contract = (root / "data_contract_raw.yaml").read_text(encoding="utf-8-sig")
        checksum = sha256(question_file)
    else:
        question = analysis_question(task, database, checksum)
        checksum = checksum.lower()
        contract = None
    trace = output / "trace.jsonl"
    metadata = {"task": task, "model": model, "experiment_group": group, "features": sorted(features),
                "source_sha256": checksum, "budget": {"max_steps": MAX_STEPS, "max_output_tokens": MAX_OUTPUT_TOKENS}}
    if architecture:
        metadata["contract_sha256"] = sha256(root / "data_contract_raw.yaml")
    prompt = {
        "instruction": question,
        "source_contract": contract,
        "output": "Return the blueprint as one YAML mapping in a yaml code block. Document entities, grain, "
                  "layered transformations, constraints and unknown inputs." if architecture else
                  "Query the official SQLite input in read-only mode and return an evidence-backed Markdown analysis. "
                  "When a chart is requested or useful, add up to three chart code blocks. Each block contains one "
                  'JSON object with type (bar, line or scatter), title and sql (one read-only SELECT returning x and y, '
                  "at most 80 rows, with numeric y). The platform renders each chart from the source query.",
    }
    if "ontology" in features:
        prompt["ontology"] = "Identify entity identifiers, business grain, relationship cardinalities and ambiguous mappings."
    if "contract" in features:
        prompt["contract_check"] = "Cross-check each output measure and relationship against the source fields and definitions."
    if "memory" in features:
        prompt["reviewed_practice"] = "State the denominator for each ratio and describe missing groups separately."
    with TemporaryDirectory(prefix="case-", dir=output) as temporary:
        public = Path(temporary)
        isolated = public / "source.sqlite"
        if architecture:
            with closing(sqlite3.connect(isolated)) as connection:
                connection.execute("VACUUM")
        else:
            shutil.copyfile(database, isolated)
            if sha256(isolated) != checksum:
                raise ValueError("The isolated SQLite copy failed integrity verification")
        with serving_case(public, model, MAX_STEPS, datasource=SOURCE, filename=isolated.name) as endpoint:
            async def generate():
                await native_prediction(endpoint, model, json.dumps(prompt, ensure_ascii=False), trace,
                                        MAX_STEPS, subagent=None, datasource=SOURCE)

            if "scheduler" in features:
                await scheduled_stages("dacomp", [("predict", generate, 140)], metadata)
            else:
                await generate()
        answer = assistant_markdown(trace)
        if not answer.strip():
            raise ValueError("The Datus session finished without a document result")
        images = {}
        if not architecture:
            answer, images = add_charts(answer, isolated, output)
    if architecture:
        draft = output / "draft.yaml"
        draft.write_text(fenced_result(answer, "yaml|yml"), encoding="utf-8")
        prediction = write_blueprint(task, draft, output / "predictions")
    else:
        draft = output / "draft.md"
        draft.write_text(answer, encoding="utf-8")
        prediction = write_analysis(task, draft, trace, images, output / "predictions")
    metadata["files"] = {file.name: sha256(file) for file in prediction.parent.iterdir() if file.is_file()}
    metadata.update(prediction_evidence(output, [trace], started))
    (prediction.parent / "provenance.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return prediction


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--acceptance", required=True, type=Path)
    parser.add_argument("--task", required=True)
    parser.add_argument("--group", choices=GROUPS, required=True)
    parser.add_argument("--model")
    parser.add_argument("--resume-from", type=Path, help="Resume the same official DE-Impl experiment from its verified checkpoint")
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if not TASK_ID.fullmatch(args.task):
        parser.error("Select one DAComp task ID")
    if args.resume_from and not args.task.startswith("dacomp-de-impl-"):
        parser.error("--resume-from currently supports DE-Impl tasks")
    model = require_free_model(args.model or earliest_free_chat(), "chat")
    started = monotonic()
    output = ROOT / "workspaces/evaluation-predictions" / uuid4().hex
    output.mkdir(parents=True)
    source_hash = None
    protocol = ENGINEERING_PROTOCOL
    try:
        if args.task.startswith(("dacomp-de-impl-", "dacomp-de-evol-")):
            source = formal_source(args.task)
            source_hash = sha256(source)
            if args.resume_from:
                saved = read_checkpoint(args.resume_from).get("experiment", {}).get("budget", {}).get("prediction_protocol")
                if saved not in {"read-only-response-v4", "read-only-response-v5", "read-only-response-v6", ENGINEERING_PROTOCOL}:
                    raise ValueError("Unsupported prediction protocol in checkpoint")
                protocol = saved
            result = asyncio.run(run_engineering(
                args.task, source, output, model, args.group, resume=args.resume_from, protocol=protocol,
            ))
        else:
            database, source_hash = (None, None) if args.task.startswith("dacomp-de-arch-") else registered_analysis(args.task)
            result = asyncio.run(run_document(args.task, output, model, args.group, database=database, checksum=source_hash))
    except (ValueError, RuntimeError, OSError, TimeoutError, httpx.HTTPError) as error:
        save_prediction_failure(output, args.task, model, args.group, source_hash, error, started, protocol=protocol)
        print(output)
        raise SystemExit(1) from None
    print(result)


def save_prediction_failure(output, task, model, group, source_hash, error, started, *, protocol=ENGINEERING_PROTOCOL):
    traces = sorted((output / "traces").glob("*.jsonl"))
    if (output / "trace.jsonl").is_file():
        traces.append(output / "trace.jsonl")
    evidence = prediction_evidence(output, traces, started) if traces and not (
        output / "prediction-trace.jsonl"
    ).exists() else {}
    category = prediction_failure_category(traces, error)
    (output / "failure.json").write_text(json.dumps({
        "task": task, "model": model, "experiment_group": group, "source_sha256": source_hash,
        "error_category": category, "exception_type": type(error).__name__,
        "budget": (engineering_budget(protocol) if task.startswith(("dacomp-de-impl-", "dacomp-de-evol-")) else
                   {"max_steps": MAX_STEPS, "max_output_tokens": MAX_OUTPUT_TOKENS}),
        **evidence,
    }, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
