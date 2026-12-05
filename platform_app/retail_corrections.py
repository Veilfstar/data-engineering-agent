"""Apply reviewed field corrections to an isolated Retail source copy."""

import json
from hashlib import sha256

import duckdb
from sqlglot import exp

REPLAY_IDENTITY = frozenset({"_source_system", "_batch_id", "_row_number", "_row_hash"})


def identifier(value):
    return exp.to_identifier(value, quoted=True).sql(dialect="duckdb")


def apply_source_corrections(database, corrections_path, review_path, snapshot_sha):
    correction_bytes = corrections_path.read_bytes()
    review_bytes = review_path.read_bytes()
    corrections = json.loads(correction_bytes)
    review = json.loads(review_bytes)
    correction_hash = sha256(correction_bytes).hexdigest()
    review_hash = sha256(review_bytes).hexdigest()
    if (corrections["snapshot_sha256"] != snapshot_sha or review["snapshot_sha256"] != snapshot_sha
            or corrections["review_sha256"] != review_hash):
        raise ValueError("Retail corrections and source review do not match the fixed snapshot")
    allowed = {(issue["source"].casefold(), issue["source_column"].casefold()) for issue in review["issues"]
               if issue["cause"] == "source_null_reproduced"}
    edits = corrections["corrections"]
    if not edits:
        raise ValueError("No source corrections supplied")
    affected = {}
    with duckdb.connect(str(database), config={"enable_external_access": "false"}) as db:
        db.execute("BEGIN TRANSACTION")
        for edit in edits:
            relation = edit["source"]
            column = edit["column"]
            selector = edit["identity"]
            evidence = edit["evidence"]
            value = edit["value"]
            parts = relation.split(".")
            if (len(parts) != 2 or parts[0].casefold() == "main"
                    or (relation.casefold(), column.casefold()) not in allowed):
                raise ValueError(f"Field is absent from reviewed source failures: {relation}.{column}")
            if (not isinstance(selector, dict) or not selector or any(value is None for value in selector.values())
                    or column.casefold() in {key.casefold() for key in selector}
                    or value is None or (isinstance(value, str) and not value.strip())
                    or not isinstance(evidence, str) or not evidence.strip()):
                raise ValueError("Each correction needs an independent row identity, evidence and non-null value")
            qualified = ".".join(map(identifier, parts))
            clauses = " AND ".join(f"{identifier(key)}=?" for key in selector)
            values = list(selector.values())
            expected_rows = edit.get("exact_replay_count", 1)
            if type(expected_rows) is not int or expected_rows < 1:
                raise ValueError("Invalid Retail replay count")
            count, missing = db.execute(f"""
                SELECT count(*), count(*) FILTER (WHERE {identifier(column)} IS NULL)
                FROM {qualified} WHERE {clauses}
            """, values).fetchone()
            if (count, missing) != (expected_rows, expected_rows):
                raise ValueError(f"Correction must match all expected still-missing fields: {relation}.{column}")
            if expected_rows > 1:
                if set(selector) != REPLAY_IDENTITY:
                    raise ValueError("Replay corrections require the complete capture identity")
                identical = db.execute(f"""
                    SELECT count(*) FROM (
                        SELECT DISTINCT * EXCLUDE (_loaded_at, _source_system, _batch_id, _row_number, _row_hash)
                        FROM {qualified} WHERE {clauses}
                    )
                """, values).fetchone()[0]
                if identical != 1:
                    raise ValueError(f"Conflicting replay payloads: {relation}.{column}")
            db.execute(f"UPDATE {qualified} SET {identifier(column)}=? WHERE {clauses}", [value, *values])
            key = f"{relation}.{column}"
            affected[key] = affected.get(key, 0) + expected_rows
        db.execute("COMMIT")
    return {"review_sha256": review_hash, "corrections_sha256": correction_hash,
            "updated_by_field": affected}
