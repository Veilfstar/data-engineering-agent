"""Run two BIRD development questions on a real SQLite database with a free model."""

import argparse
import json
import shutil
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import httpx

from platform_app import store
from platform_app.free_models import BASE_URL, PRIMARY_CHAT, require_free_model
from platform_app.lever import ROOT, sha256
from platform_app.runtime.verify_bailian import check_response

ARCHIVE = ROOT / "evaluation-data/bird-dev.zip"
ARCHIVE_SHA256 = "cdd6d19faeb45a23970b98d3ef6c40a87987c95459c2cf12076897a60cf5a630"
DATABASE = "california_schools"
REPORT = ROOT / "workspaces/bird_development_interface.json"


def execute(connection, query):
    deadline = time.monotonic() + 4
    connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    return Counter(connection.execute(query).fetchall())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", default=PRIMARY_CHAT)
    parser.add_argument("--profile-values", action="store_true")
    parser.add_argument("--use-sql-contract", action="store_true")
    args = parser.parse_args()
    model = require_free_model(args.model, "chat")
    key = store.setting("DASHSCOPE_API_KEY")
    if not key:
        raise RuntimeError("DASHSCOPE_API_KEY is required")
    if sha256(ARCHIVE) != ARCHIVE_SHA256:
        raise ValueError("BIRD archive does not match its pinned SHA256")
    results = []
    with TemporaryDirectory(prefix="bird-interface-", dir=ROOT / "workspaces") as temp, ZipFile(ARCHIVE) as archive:
        scratch = Path(temp)
        examples = [
            item for item in json.loads(archive.read("dev_20240627/dev.json"))
            if item["db_id"] == DATABASE
        ][:2]
        if len(examples) != 2:
            raise ValueError("Expected two BIRD development cases")
        nested = scratch / "data.zip"
        with archive.open("dev_20240627/dev_databases.zip") as source, nested.open("wb") as destination:
            shutil.copyfileobj(source, destination)
        database = scratch / f"{DATABASE}.sqlite"
        with ZipFile(nested) as data:
            entry = next(item for item in data.namelist() if item.endswith(f"/{DATABASE}/{DATABASE}.sqlite"))
            with data.open(entry) as source, database.open("wb") as destination:
                shutil.copyfileobj(source, destination)
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro&immutable=1", uri=True)) as connection, httpx.Client(
            headers={"Authorization": f"Bearer {key}"}, timeout=60,
        ) as client:
            schema = [row[0] for row in connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL ORDER BY name"
            )]
            profiles = {}
            if args.profile_values:
                for table, selected in (("schools", ("EdOpsName", "SOC", "DOC", "StatusType")),
                                        ("frpm", ("Educational Option Type",))):
                    columns = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
                    for column in selected:
                        if column in columns:
                            profiles[f"{table}.{column}"] = [
                                row[0] for row in connection.execute(
                                    f'SELECT DISTINCT "{column}" FROM {table} WHERE "{column}" IS NOT NULL ORDER BY 1 LIMIT 30'
                                )
                            ]
            allowed = {sqlite3.SQLITE_READ, sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE}
            connection.set_authorizer(lambda action, *_: sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY)
            for example in examples:
                require_free_model(model, "chat")
                response = check_response(client.post(f"{BASE_URL}/chat/completions", json={
                    "model": model,
                    "enable_thinking": False,
                    "max_tokens": 500,
                    "messages": [
                        {"role": "system", "content": (
                            "Generate one SQLite SELECT query, without markdown or commentary. "
                            "Use exactly the columns requested by the question."
                            + (
                                " Prefer a single table if it already has the requested grain, values, and fields. "
                                "For lowest or highest top-N rates, exclude NULL computed rates before sorting; "
                                "division by a missing or zero denominator must not contribute a ranked row."
                                if args.use_sql_contract else ""
                            )
                        )},
                        {"role": "user", "content": json.dumps({
                            "schema": schema, "question": example["question"], "hint": example["evidence"],
                            **({"observed_enum_values": profiles} if args.profile_values else {}),
                        }, ensure_ascii=False)},
                    ],
                }), model)
                sql = response["choices"][0]["message"]["content"].strip()
                if sql.startswith("```") and sql.endswith("```"):
                    sql = sql.split("\n", 1)[-1][:-3].strip()
                record = {
                    "question_id": example["question_id"], "db_id": DATABASE,
                    "model": model, "usage": response.get("usage"), "mode": "development-interface",
                    "predicted_sql": sql,
                }
                try:
                    actual = execute(connection, sql)
                    gold = execute(connection, example["SQL"])
                    record["result_match"] = actual == gold
                    record["predicted_rows"] = sum(actual.values())
                    record["reference_rows"] = sum(gold.values())
                except sqlite3.Error as exc:
                    record.update(result_match=False, error=type(exc).__name__)
                results.append(record)
                print(json.dumps(record), flush=True)
    if args.use_sql_contract:
        output = REPORT.with_name(f"bird_development_{model}_sql_contract.json")
    elif args.profile_values:
        output = REPORT.with_name(f"bird_development_{model}_profiled.json")
    else:
        output = REPORT if model == PRIMARY_CHAT else REPORT.with_name(f"bird_development_{model}.json")
    output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    raise SystemExit(any(not item["result_match"] for item in results))


if __name__ == "__main__":
    main()
