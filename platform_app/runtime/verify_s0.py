"""Recheck S0 against live local services and pinned databases without a model."""

import argparse
import json
import shutil
from hashlib import sha256 as hash_bytes
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import sleep

import duckdb
import httpx

from platform_app import metrics
from platform_app.lever import ROOT, SOURCE, SOURCE_HASH, sha256
from platform_app.retail import RETAIL_SOURCE_SHA, pinned_source

LOCKS = ("upstream-commits.txt", "data-sha256.txt", "agent-openapi.json", "retail-source.txt")
HTTP_METHODS = {"get", "put", "post", "delete", "options", "head", "patch", "trace"}


def operation_set(openapi):
    return {(path, method) for path, handlers in openapi["paths"].items()
            for method in handlers if method in HTTP_METHODS}


def read_endpoint(client, url, *, params=None):
    for attempt in range(3):
        try:
            return client.get(url, params=params).raise_for_status()
        except httpx.TransportError as exc:
            if attempt == 2:
                raise ValueError(f"Local endpoint {url} failed: {exc}") from exc
            sleep(0.5 * (attempt + 1))
        except httpx.HTTPStatusError as exc:
            raise ValueError(f"Local endpoint {url} failed: {exc}") from exc


def check_source(source, expected_hash, schema, table, work_directory):
    if sha256(source) != expected_hash:
        raise ValueError(f"{schema}.{table}: source snapshot differs from its lock")
    with duckdb.connect(str(source), read_only=True, config={"enable_external_access": "false"}) as db:
        rows = db.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE lower(table_schema)=lower(?) AND lower(table_name)=lower(?) ORDER BY ordinal_position
        """, [schema, table]).fetchall()
    columns = [row[0].casefold() for row in rows]
    if not columns:
        raise ValueError(f"{schema}.{table}: pinned source table has no columns")
    with TemporaryDirectory(prefix="verify-s0-", dir=work_directory) as temporary:
        isolated = Path(temporary) / "candidate.duckdb"
        shutil.copyfile(source, isolated)
        with duckdb.connect(str(isolated), config={"enable_external_access": "false"}) as db:
            db.execute("CREATE TABLE s0_isolation_probe AS SELECT 1 AS proof")
            if db.execute("SELECT proof FROM s0_isolation_probe").fetchone() != (1,):
                raise ValueError(f"{schema}.{table}: isolated write failed")
        if sha256(isolated) == expected_hash:
            raise ValueError(f"{schema}.{table}: isolated write did not change the copy")
        shutil.copyfile(source, isolated)
        if sha256(isolated) != expected_hash:
            raise ValueError(f"{schema}.{table}: resetting the copy did not restore the pinned database")
    if sha256(source) != expected_hash:
        raise ValueError(f"{schema}.{table}: source changed during verification")
    return columns


def verify(workbench_url):
    lock_paths = [ROOT / "locks" / name for name in LOCKS]
    checksums = {path.relative_to(ROOT).as_posix(): sha256(path) for path in lock_paths}
    expected = operation_set(json.loads((ROOT / "locks/agent-openapi.json").read_text(encoding="utf-8")))
    if not expected:
        raise ValueError("The agent OpenAPI lock has no operations")
    lever_lock = {name: digest for digest, name in (
        line.split() for line in (ROOT / "locks/data-sha256.txt").read_text(encoding="utf-8").splitlines()
        if line.strip()
    )}
    retail_digest, _ = (ROOT / "locks/retail-source.txt").read_text(encoding="utf-8").splitlines()[0].split()
    if lever_lock.get("datus-de-lever-quickstart/lever_start.duckdb") != SOURCE_HASH or retail_digest != RETAIL_SOURCE_SHA:
        raise ValueError("Source lock values differ from the runtime snapshot pins")
    work_directory = ROOT / "workspaces"
    work_directory.mkdir(exist_ok=True)
    domains = (
        ("lever", SOURCE, SOURCE_HASH, "raw", "requisition"),
        ("retail", pinned_source(), RETAIL_SOURCE_SHA, "RAW_WMS", "WAREHOUSES"),
    )
    sources = {}
    with httpx.Client(timeout=15, trust_env=False) as client:
        home = read_endpoint(client, workbench_url.rstrip("/") + "/")
        health = read_endpoint(client, workbench_url.rstrip("/") + "/health")
        if "text/html" not in home.headers.get("content-type", "") or health.json().get("metadata") != "ready":
            raise ValueError("Workbench HTML or its metadata database is not ready")
        for project, source, digest, schema, table in domains:
            name = f"{schema}.{table}"
            url = metrics.endpoint(project).rstrip("/")
            actual = operation_set(read_endpoint(client, url + "/openapi.json").json())
            # Web Chat serves the root as HTML outside the upstream OpenAPI schema.
            chat = read_endpoint(client, url + "/")
            if "text/html" not in chat.headers.get("content-type", ""):
                raise ValueError(f"{project}: Agent Web Chat HTML is unavailable")
            for asset in ("datus-chatbot.css", "datus-chatbot.umd.js", "react.production.min.js"):
                asset_url = f"/chatbot-assets/{asset}"
                if asset_url not in chat.text:
                    raise ValueError(f"{project}: Agent Web Chat does not reference its local asset {asset}")
                if not read_endpoint(client, url + asset_url).content:
                    raise ValueError(f"{project}: Agent Web Chat asset {asset} is empty")
            verified = actual | {("/", "get")}
            if verified != (expected | {("/", "get")}):
                missing = [f"{method.upper()} {path}" for path, method in sorted(expected - verified)]
                extra = [f"{method.upper()} {path}" for path, method in sorted(verified - expected - {("/", "get")})]
                raise ValueError(f"{project}: OpenAPI lock differs; missing {missing}, additional {extra}")
            result = metrics.response_data(read_endpoint(client, url + "/api/v1/table/detail", params={
                "datasource": project, "table": name,
            }))
            remote_columns = [entry["name"].casefold() for entry in result["table"]["columns"]]
            local_columns = check_source(source, digest, schema, table, work_directory)
            if sorted(remote_columns) != sorted(local_columns):
                raise ValueError(f"{project}: catalog columns differ from the pinned source")
            sources[project] = {
                "source_sha256": digest, "api_paths_verified": len({path for path, _ in verified}),
                "api_operations_verified": len(verified), "chat_local_assets_verified": 3, "catalog_table": name,
                "columns": len(local_columns), "isolated_copy_reset": True,
            }
    if any(sha256(ROOT / path) != digest for path, digest in checksums.items()):
        raise ValueError("A lock file changed during verification")
    return {"manual_section": "4.4", "status": "PASSED", "lock_sha256": checksums,
            "sources": sources, "workbench_and_metadata_http": 200}


def register(path, evidence, original):
    data = (json.dumps(evidence, ensure_ascii=False, indent=2) + "\n").replace("\n", "\r\n").encode("utf-8")
    digest = hash_bytes(data).hexdigest()
    destination = path.parent / "evidence" / f"s0-{digest[:16]}.json"
    destination.parent.mkdir(exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, delete=False) as temp:
        temp.write(data)
    Path(temp.name).replace(destination)
    record = json.loads(original)
    record["S0"] = {"status": "PASSED", "evidence": destination.relative_to(path.parent).as_posix(),
                    "sha256": digest}
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write((json.dumps(record, ensure_ascii=False, indent=2) + "\n").replace("\n", "\r\n").encode("utf-8"))
    staged = Path(temp.name)
    try:
        if path.read_bytes() != original:
            raise ValueError("The acceptance record changed during verification")
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)
    return record["S0"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workbench-url", default="http://127.0.0.1:8010")
    parser.add_argument("--register", action="store_true", help="Register freshly verified S0 evidence")
    args = parser.parse_args()
    path = ROOT / "evaluation/acceptance.json"
    try:
        original = path.read_bytes() if args.register else None
        evidence = verify(args.workbench_url)
        print(json.dumps(register(path, evidence, original) if args.register else evidence, indent=2))
    except (OSError, ValueError, KeyError, httpx.HTTPError, duckdb.Error) as exc:
        parser.exit(1, f"S0 verification failed: {exc}\n")


if __name__ == "__main__":
    main()
