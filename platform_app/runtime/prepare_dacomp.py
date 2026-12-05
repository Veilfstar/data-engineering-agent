"""Download pinned DAComp engineering archives and individual analysis inputs."""

import argparse
import hashlib
import json
import re
import time
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.parse import quote

import requests

from platform_app.lever import ROOT, sha256

RELEASES = {
    "tasks": ("dacomp-de", "8c4a18983b0733256fffb593f7febb9ab6697854",
              "2fc7b2d7ad22873c8c67beef4e154cb423c1c302491169b0a0a0b6e3f4d538a6"),
    "gold": ("dacomp-de-gold", "11f04f026f67ae9dfaabdc0aa9a6f10f70661d08",
             "4066c3f7de1cd6e8d925ac1a14ddaebd1603aeb018186decdff5e7435310cb41"),
}
ANALYSIS_RELEASES = {
    "en": ("dacomp-da", "2cc22149cdfe16cec41851ccae791c2d2c873bb3"),
    "zh": ("dacomp-da-zh", "bf6f08f0764e703a817304a46446ec590f7df322"),
}
ANALYSIS_ROOT = ROOT / "evaluation-data/dacomp/analysis-inputs"
ANALYSIS_GOLD_ROOT = ROOT / "evaluation-data/dacomp/analysis-scoring"
ANALYSIS_GOLD_RELEASES = {
    "en": ("dacomp-da-eval", "30e915f58df21bd982b29814074c323f19fbe2d9"),
    "zh": ("dacomp-da-zh-eval", "579995f1e996ef7b4676296ab9b5d7e14d72cf83"),
}


def analysis_release(task):
    if not re.fullmatch(r"dacomp-(?:zh-)?\d{3}", task):
        raise ValueError("Invalid DAComp analysis task ID")
    return ANALYSIS_RELEASES["zh" if task.startswith("dacomp-zh-") else "en"]


def download_archive(session, url, partial, expected_size):
    failures = 0
    start = partial.stat().st_size if partial.is_file() else 0
    if start > expected_size:
        raise ValueError(f"{partial.name} exceeds the official file size")
    while start < expected_size:
        end = min(start + 128 * 1024 * 1024, expected_size) - 1
        try:
            with session.get(f"{url}?download=true", headers={"Range": f"bytes={start}-{end}"},
                             stream=True, timeout=(15, 45)) as download:
                download.raise_for_status()
                if (download.status_code != 206
                        or download.headers.get("Content-Range") != f"bytes {start}-{end}/{expected_size}"):
                    raise ValueError("The official server did not confirm the requested resume range")
                with partial.open("ab" if start else "wb") as stream:
                    for chunk in download.iter_content(chunk_size=1024 * 1024):
                        stream.write(chunk)
            if partial.stat().st_size != end + 1:
                raise requests.exceptions.ChunkedEncodingError("The archive response ended before its declared range")
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            failures += 1
            if failures == 3:
                raise
            time.sleep(2 ** (failures - 1))
        else:
            failures = 0
        start = partial.stat().st_size if partial.is_file() else 0
        if start > expected_size:
            raise ValueError(f"{partial.name} exceeds the official file size")


def prepare(session, name):
    repo, revision, published_checksum = RELEASES[name]
    url = f"https://huggingface.co/datasets/DAComp/{repo}/resolve/{revision}/{repo}.zip"
    # The repository returns the immutable LFS content hash before redirecting to the archive.
    response = session.head(url, allow_redirects=False, timeout=(10, 20))
    response.raise_for_status()
    declared = response.headers.get("x-linked-etag", "").strip('"').lower()
    if (response.headers.get("x-repo-commit") != revision or not re.fullmatch(r"[0-9a-f]{64}", declared)
            or (published_checksum is not None and declared != published_checksum)):
        raise ValueError(f"Official {name} metadata does not match its pinned release")
    expected_size = int(response.headers["x-linked-size"])
    directory = ROOT / "evaluation-data/dacomp" / name
    directory.mkdir(parents=True, exist_ok=True)
    archive = directory / f"{repo}.zip"
    if not archive.is_file():
        partial = archive.with_suffix(".zip.partial")
        download_archive(session, url, partial, expected_size)
        if sha256(partial) != declared:
            raise ValueError(f"Downloaded {name} archive failed its official size or SHA-256 check")
        partial.replace(archive)
    elif archive.stat().st_size != expected_size or sha256(archive) != declared:
        raise ValueError(f"Existing {name} archive differs from its official release")
    metadata = {"repository": f"DAComp/{repo}", "revision": revision, "sha256": declared,
                "bytes": expected_size, "archive": archive.name}
    (directory / "release.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return archive


def prepare_analysis(session, task):
    repo, revision = analysis_release(task)
    filename = f"{task}.sqlite"
    url = f"https://huggingface.co/datasets/DAComp/{repo}/resolve/{revision}/{task}/{filename}"
    response = session.head(url, allow_redirects=False, timeout=(10, 20))
    response.raise_for_status()
    checksum = response.headers.get("x-linked-etag", "").strip('"').lower()
    if response.headers.get("x-repo-commit") != revision or not re.fullmatch(r"[0-9a-f]{64}", checksum):
        raise ValueError("Official DA analysis file did not supply its pinned content hash")
    size = int(response.headers["x-linked-size"])
    directory = ANALYSIS_ROOT / task
    directory.mkdir(parents=True, exist_ok=True)
    database = directory / filename
    if not database.is_file():
        partial = database.with_suffix(".sqlite.partial")
        download_archive(session, url, partial, size)
        if sha256(partial) != checksum:
            raise ValueError("Analysis input failed its official SHA-256 verification")
        partial.replace(database)
    if database.stat().st_size != size or sha256(database) != checksum:
        raise ValueError("Existing analysis input differs from the official release")
    metadata = {"task": task, "repository": f"DAComp/{repo}", "revision": revision, "sha256": checksum, "bytes": size}
    pending = directory / "release.json.pending"
    pending.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    pending.replace(directory / "release.json")
    return database


def registered_analysis(task):
    repo, revision = analysis_release(task)
    directory = ANALYSIS_ROOT / task
    metadata = json.loads((directory / "release.json").read_text(encoding="utf-8"))
    database = directory / f"{task}.sqlite"
    if (metadata["repository"] != f"DAComp/{repo}" or metadata["revision"] != revision or metadata["task"] != task
            or not database.is_file() or database.is_symlink() or database.stat().st_size != metadata["bytes"]
            or sha256(database) != metadata["sha256"]):
        raise ValueError("The registered DA analysis input failed integrity verification")
    return database, metadata["sha256"]


def analysis_gold_release(task):
    analysis_release(task)
    return ANALYSIS_GOLD_RELEASES["zh" if task.startswith("dacomp-zh-") else "en"]


def registered_analysis_gold(task):
    repo, revision = analysis_gold_release(task)
    root = ANALYSIS_GOLD_ROOT / task
    manifest = json.loads((root / "release.json").read_text(encoding="utf-8"))
    source = root / task
    if manifest["repository"] != f"DAComp/{repo}" or manifest["revision"] != revision:
        raise ValueError("The registered DA scoring release does not match its pin")
    if any(path.is_symlink() for path in source.rglob("*")):
        raise ValueError("The DA scoring package contains links")
    files = {file.relative_to(root).as_posix(): sha256(file) for file in source.rglob("*") if file.is_file()}
    if files != manifest["files"] or f"{task}/rubric.txt" not in files:
        raise ValueError("The registered DA scoring package failed integrity verification")
    return root


def prepare_analysis_gold(session, task):
    repo, revision = analysis_gold_release(task)
    root = ANALYSIS_GOLD_ROOT / task
    if root.is_dir():
        return registered_analysis_gold(task)
    prefix = f"https://huggingface.co/datasets/DAComp/{repo}/resolve/{revision}/"
    listing = f"https://huggingface.co/api/datasets/DAComp/{repo}/tree/{revision}/{task}"
    response = session.get(listing, params={"recursive": "true"}, timeout=(10, 20))
    response.raise_for_status()
    entries = [item for item in response.json() if item["type"] == "file"]
    if response.links.get("next") or f"{task}/rubric.txt" not in {item["path"] for item in entries}:
        raise ValueError("Official scoring directory is incomplete")
    root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".scoring-", dir=root.parent) as temporary:
        staging = Path(temporary) / "package"
        staging.mkdir()
        files = {}
        for item in entries:
            name = item["path"]
            rel = PurePosixPath(name)
            if rel.parts[:1] != (task,) or len(rel.parts) < 2 or ".." in rel.parts or "\\" in name or ":" in name:
                raise ValueError("Unsafe official scoring file path")
            target = staging.joinpath(*rel.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            url = prefix + quote(name, safe="/")
            if item.get("lfs"):
                download_archive(session, url, target, item["size"])
                if sha256(target) != item["lfs"]["oid"]:
                    raise ValueError(f"Official scoring asset failed verification: {name}")
            else:
                blob = session.get(url, timeout=(10, 20))
                blob.raise_for_status()
                payload = blob.content
                identifier = hashlib.sha1(f"blob {len(payload)}\0".encode() + payload, usedforsecurity=False).hexdigest()
                if len(payload) != item["size"] or identifier != item["oid"]:
                    raise ValueError(f"Official scoring file failed verification: {name}")
                target.write_bytes(payload)
            files[name] = sha256(target)
        manifest = {"repository": f"DAComp/{repo}", "revision": revision, "files": files}
        (staging / "release.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        staging.rename(root)
    return registered_analysis_gold(task)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("assets", nargs="*", metavar="{tasks,gold}")
    parser.add_argument("--da-task", action="append", default=[])
    parser.add_argument("--da-scoring-task", action="append", default=[])
    args = parser.parse_args()
    if (not args.assets and not args.da_task and not args.da_scoring_task) or any(name not in RELEASES for name in args.assets):
        parser.error("Select a DE archive, --da-task or --da-scoring-task")
    with requests.Session() as session:
        for name in args.assets:
            print(prepare(session, name), flush=True)
        for task in args.da_task:
            print(prepare_analysis(session, task), flush=True)
        for task in args.da_scoring_task:
            print(prepare_analysis_gold(session, task), flush=True)


if __name__ == "__main__":
    main()
