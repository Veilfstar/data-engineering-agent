"""Register local DAComp reference databases for the independent evaluator."""

import argparse
import json
import shutil
from collections import Counter
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import yaml

from platform_app.lever import ROOT, sha256
from platform_app.runtime.prepare_dacomp import RELEASES

GOLD_ROOT = ROOT / "evaluation-data/dacomp/gold/scoring"
CONFIG = ROOT / "vendor/DAComp/dacomp-de/evaluation_suite/evaluation_config_compare.yaml"


def official_examples():
    return yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["examples"]


def import_archive(archive, destination=GOLD_ROOT):
    digest = sha256(archive)
    if digest != RELEASES["gold"][2]:
        raise ValueError("The supplied DAComp Gold archive differs from the pinned official release")
    layout = {task: config["database_file"] for task, config in official_examples().items()}
    configuration_digest = sha256(CONFIG)
    if destination.exists():
        registered = json.loads((destination / "manifest.json").read_text(encoding="utf-8"))
        if (registered["archive_sha256"] != digest or registered["configuration_sha256"] != configuration_digest
                or {task: entry["file"] for task, entry in registered["databases"].items()} != layout):
            raise ValueError("The scoring directory already registers another archive or configuration")
        for task, entry in registered["databases"].items():
            checked_database(destination, task, entry)
        return registered

    with ZipFile(archive) as source:
        entries = source.infolist()
        counts = Counter(item.filename for item in entries)
        by_name = {item.filename: item for item in entries}
        for task, filename in layout.items():
            if any(PurePosixPath(name).name != name or "\\" in name for name in (task, filename)):
                raise ValueError("Unexpected path in the official evaluator configuration")
            key = f"{task}/{filename}"
            if counts[key] != 1 or by_name[key].is_dir():
                raise ValueError(f"Gold must contain one evaluator database at {key}")
        total = sum(by_name[f"{task}/{name}"].file_size for task, name in layout.items())
        destination.parent.mkdir(parents=True, exist_ok=True)
        if shutil.disk_usage(destination.parent).free < total:
            raise ValueError(f"Gold databases require {total} free bytes")
        with TemporaryDirectory(prefix=".gold-import-", dir=destination.parent) as scratch:
            staging = Path(scratch) / "scoring"
            staging.mkdir()
            outputs = {}
            for task, name in layout.items():
                key = f"{task}/{name}"
                file = staging / task / name
                file.parent.mkdir()
                with source.open(by_name[key]) as member, file.open("xb") as output:
                    header = member.read(12)
                    if header[8:12] != b"DUCK":
                        raise ValueError(f"Gold member has an invalid DuckDB header: {key}")
                    output.write(header)
                    shutil.copyfileobj(member, output, length=1024 * 1024)
                outputs[task] = {"file": name, "bytes": file.stat().st_size, "sha256": sha256(file)}
            manifest = {
                "archive": archive.name,
                "archive_sha256": digest,
                "configuration_sha256": configuration_digest,
                "databases": outputs,
            }
            (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            staging.rename(destination)
    return manifest


def registered_database(task, root=GOLD_ROOT):
    if not (root / "manifest.json").is_file():
        raise ValueError("Import the local DAComp Gold archive or provide an explicit --gold directory")
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    configured = official_examples().get(task)
    entry = manifest["databases"].get(task)
    if (not configured or not entry or entry["file"] != configured["database_file"]
            or manifest["archive_sha256"] != RELEASES["gold"][2]
            or manifest["configuration_sha256"] != sha256(CONFIG)):
        raise ValueError("Registered Gold does not match the selected evaluator task")
    return checked_database(root, task, entry)


def checked_database(root, task, entry):
    target = (root / task / entry["file"]).resolve()
    if (not target.is_relative_to(root.resolve()) or not target.is_file()
            or target.stat().st_size != entry["bytes"] or sha256(target) != entry["sha256"]):
        raise ValueError("Registered Gold database failed integrity verification")
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    manifest = import_archive(args.archive.resolve())
    print(json.dumps({"path": str(GOLD_ROOT), "database_count": len(manifest["databases"]),
                      "archive_sha256": manifest["archive_sha256"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
