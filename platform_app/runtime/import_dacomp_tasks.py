"""Stage DAComp task inputs with the official starting SQL and build scripts."""

import json
import re
import shutil
from collections import defaultdict
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from platform_app.lever import ROOT, SOURCE_HASH, sha256
from platform_app.runtime.import_dacomp_gold import official_examples
from platform_app.runtime.prepare_dacomp import RELEASES

TASK_ROOT = ROOT / "evaluation-data/dacomp/tasks/inputs"
ARCHIVE = TASK_ROOT.parent / "dacomp-de.zip"


def include(parts):
    if len(parts) == 1:
        name = parts[0]
        return name in {"question.md", "run.py", "test_single_sql.py", "requirements.txt", "data_contract_raw.yaml"} or name.endswith(
            ("_start.duckdb", "_start.yaml"),
        )
    return parts[0] in {"config", "docs", "raw_data", "sql"} and parts[-1].lower().endswith(
        (".yaml", ".yml", ".md", ".txt", ".csv", ".tsv", ".json", ".jsonl", ".parquet", ".sql"),
    )


def import_tasks(archive=ARCHIVE, destination=TASK_ROOT):
    if sha256(archive) != RELEASES["tasks"][2]:
        raise ValueError("Task archive failed its official SHA-256 check")
    if destination.is_dir():
        manifest = json.loads((destination / "manifest.json").read_text(encoding="utf-8"))
        if manifest["archive_sha256"] != RELEASES["tasks"][2]:
            raise ValueError("Task directory registers a different archive")
        return manifest
    with ZipFile(archive) as source:
        groups = defaultdict(dict)
        for item in source.infolist():
            path = PurePosixPath(item.filename)
            if (item.is_dir() or len(path.parts) < 2 or not re.fullmatch(r"dacomp-de-(impl|evol|arch)-\d{3}", path.parts[0])
                    or ".." in path.parts or "\\" in item.filename or ":" in item.filename):
                continue
            task, *parts = path.parts
            if include(parts):
                relative = "/".join(parts)
                if relative in groups[task]:
                    raise ValueError(f"Duplicate task input {item.filename}")
                groups[task][relative] = item

        engineering = set(official_examples())
        architecture = {f"dacomp-de-arch-{i:03d}" for i in range(1, 31)}
        if set(groups) != engineering | architecture:
            raise ValueError("Archive does not cover the expected task IDs")
        bytes_needed = sum(item.file_size for files in groups.values() for item in files.values())
        if shutil.disk_usage(destination.parent).free < bytes_needed:
            raise ValueError(f"Task inputs require {bytes_needed} free bytes")
        with TemporaryDirectory(prefix=".inputs-", dir=destination.parent) as temporary:
            staging = Path(temporary) / "inputs"
            staging.mkdir()
            metadata = {}
            for task, members in sorted(groups.items()):
                starts = [name for name in members if name.endswith("_start.duckdb")]
                required = {"question.md", "data_contract_raw.yaml"} if task in architecture else {
                    "run.py", "config/layer_dependencies.yaml",
                    "question.md" if task.startswith("dacomp-de-evol-") else "docs/data_contract.yaml",
                }
                if not required <= members.keys() or (task in engineering and len(starts) != 1):
                    raise ValueError(f"Incomplete official task {task}")
                if task.startswith("dacomp-de-evol-") and not any(name.startswith("sql/") for name in members):
                    raise ValueError(f"Missing starting SQL for {task}")
                for name, item in members.items():
                    target = staging / task / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with source.open(item) as stream, target.open("xb") as output:
                        shutil.copyfileobj(stream, output, length=1024 * 1024)
                metadata[task] = {"files": len(members), "starting_database": starts[0] if starts else None,
                                  "starting_sha256": sha256(staging / task / starts[0]) if starts else None}
            manifest = {"archive_sha256": RELEASES["tasks"][2], "tasks": metadata}
            (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            staging.rename(destination)
    return manifest


def registered_source(task, root=TASK_ROOT):
    if task not in official_examples():
        raise ValueError("Unknown DAComp engineering task")
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if manifest["archive_sha256"] != RELEASES["tasks"][2]:
        raise ValueError("The task manifest does not match its official version")
    entry = manifest["tasks"][task]
    database = (root / task / entry["starting_database"]).resolve()
    if (not database.is_relative_to(root.resolve() / task) or not database.is_file()
            or sha256(database) != entry["starting_sha256"]):
        raise ValueError("The registered starting database failed integrity verification")
    return database


def formal_source(task):
    from platform_app.retail import RETAIL_SOURCE_SHA

    database = registered_source(task)
    if sha256(database) in {SOURCE_HASH, RETAIL_SOURCE_SHA}:
        raise ValueError("该 DAComp 任务与开发快照重复，需要选择独立留出任务")
    return database


if __name__ == "__main__":
    result = import_tasks()
    print(f"Registered {len(result['tasks'])} DAComp inputs")
