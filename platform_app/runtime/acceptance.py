"""Verify implementation evidence before a formal evaluation can start."""

import hashlib
import json
from pathlib import Path


def integration_acceptance_status(path):
    path = path.resolve()
    try:
        acceptance = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {f"S{phase}": "missing" for phase in range(7)}
    except (OSError, ValueError):
        return {f"S{phase}": "invalid" for phase in range(7)}
    statuses = {}
    for phase in range(7):
        stage = f"S{phase}"
        gate = acceptance.get(stage, {}) if isinstance(acceptance, dict) else None
        if not isinstance(gate, dict):
            statuses[stage] = "invalid"
            continue
        if gate.get("status") != "PASSED":
            statuses[stage] = "pending" if gate else "missing"
            continue
        try:
            evidence = path.parent / Path(gate["evidence"])
            if not evidence.is_file():
                raise FileNotFoundError(evidence)
            with evidence.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            statuses[stage] = "passed" if actual == gate["sha256"] else "invalid"
        except (OSError, ValueError, TypeError, KeyError):
            statuses[stage] = "invalid"
    return statuses


def require_integration_acceptance(path):
    for stage, status in integration_acceptance_status(path).items():
        if status == "invalid":
            raise ValueError(f"Missing or modified acceptance evidence for {stage}")
        if status != "passed":
            raise ValueError(f"Formal evaluation blocked by integration gate {stage}")
