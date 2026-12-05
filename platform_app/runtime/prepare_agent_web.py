"""Materialize the pinned upstream Datus Web Chat and React assets."""

import base64
from hashlib import sha512
from io import BytesIO
import json
import tarfile
from pathlib import PurePosixPath

import requests

from platform_app.lever import ROOT


def main():
    lock = json.loads((ROOT / "locks/agent-web-assets.json").read_text(encoding="utf-8"))
    directory = ROOT / "workspaces/datus-web"
    output = directory / "dist"
    output.mkdir(parents=True, exist_ok=True)
    with requests.Session() as client:
        for name, package in lock.items():
            archive = directory / f"{name}.tgz"
            data = archive.read_bytes() if archive.is_file() else b""
            if sha512(data).digest() != base64.b64decode(package["sha512"]):
                response = client.get(package["url"], timeout=(10, 45))
                response.raise_for_status()
                data = response.content
                if sha512(data).digest() != base64.b64decode(package["sha512"]):
                    raise ValueError(f"Native web package integrity check failed: {name}")
                archive.write_bytes(data)
            with tarfile.open(fileobj=BytesIO(data), mode="r:gz") as files:
                for asset in package["files"]:
                    path = PurePosixPath(asset)
                    label = f"{name}-LICENSE" if path.name == "LICENSE" else path.name
                    entry = files.getmember(f"package/{asset}")
                    if not entry.isfile():
                        raise ValueError(f"Unexpected npm asset type: {asset}")
                    (output / label).write_bytes(files.extractfile(entry).read())
    print(output)


if __name__ == "__main__":
    main()
