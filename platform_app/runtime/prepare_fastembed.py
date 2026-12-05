"""Prepare the pinned native Datus FastEmbed snapshot for offline use."""

import hashlib
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

import requests

from platform_app.lever import ROOT


def matches(path, size, checksum):
    if not path.is_file() or path.stat().st_size != size:
        return False
    with path.open("rb") as stream:
        if len(checksum) == 64:
            return hashlib.file_digest(stream, "sha256").hexdigest() == checksum
        blob = hashlib.sha1(f"blob {size}\0".encode(), usedforsecurity=False)
        return hashlib.file_digest(stream, lambda: blob).hexdigest() == checksum


def download(client, url, destination, size, checksum):
    if matches(destination, size, checksum):
        return
    with NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            with client.get(url, timeout=(15, 60), stream=True) as response:
                response.raise_for_status()
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    stream.write(chunk)
            stream.close()
            if not matches(temporary, size, checksum):
                raise ValueError(f"Downloaded artifact failed integrity verification: {destination.name}")
            temporary.replace(destination)
        finally:
            stream.close()
            temporary.unlink(missing_ok=True)


def main():
    lock = json.loads((ROOT / "locks/fastembed-minilm.json").read_text(encoding="utf-8"))
    repository, revision = lock["repository"], lock["revision"]
    directory = ROOT / "workspaces/fastembed" / ("models--" + repository.replace("/", "--"))
    snapshot = directory / "snapshots" / revision
    snapshot.mkdir(parents=True, exist_ok=True)
    with requests.Session() as client:
        for name, (size, checksum) in lock["files"].items():
            download(client, f"https://huggingface.co/{repository}/resolve/{revision}/{name}",
                     snapshot / name, size, checksum)
    refs = directory / "refs"
    refs.mkdir(exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="ascii", dir=refs, delete=False) as stream:
        stream.write(revision)
    Path(stream.name).replace(refs / "main")
    print(snapshot)


if __name__ == "__main__":
    main()
