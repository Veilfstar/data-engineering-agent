"""Verify implementation evidence before a formal evaluation can start."""

import hashlib
import json
from pathlib import Path


def integration_acceptance_status(path):
    return {stage: row["status"] for stage, row in integration_acceptance_details(path).items()}


def integration_acceptance_details(path):
    path = path.resolve()
    try:
        acceptance = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {f"S{phase}": {"status": "missing", "reason": "record_missing"} for phase in range(7)}
    except (OSError, ValueError):
        return {f"S{phase}": {"status": "invalid", "reason": "record_unreadable"} for phase in range(7)}
    statuses = {}
    for phase in range(7):
        stage = f"S{phase}"
        gate = acceptance.get(stage, {}) if isinstance(acceptance, dict) else None
        if not isinstance(gate, dict):
            statuses[stage] = {"status": "invalid", "reason": "stage_invalid"}
            continue
        if gate.get("status") != "PASSED":
            statuses[stage] = {"status": "pending" if gate else "missing"}
            continue
        logical_path = None
        try:
            evidence = (path.parent / Path(gate["evidence"])).resolve()
            if not evidence.is_relative_to(path.parent):
                statuses[stage] = {"status": "invalid", "reason": "evidence_outside_record_directory"}
                continue
            logical_path = evidence.relative_to(path.parent).as_posix()
            with evidence.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            statuses[stage] = {"status": "passed", "evidence": logical_path}
            if actual != gate["sha256"]:
                statuses[stage].update(status="invalid", reason="checksum_mismatch")
        except FileNotFoundError:
            statuses[stage] = {"status": "invalid", "reason": "evidence_missing", "evidence": logical_path}
        except (OSError, RuntimeError, ValueError, TypeError, KeyError):
            statuses[stage] = {"status": "invalid", "reason": "evidence_unreadable"}
    return statuses


def require_integration_acceptance(path):
    for stage, details in integration_acceptance_details(path).items():
        status = details["status"]
        if status == "invalid":
            evidence = details.get("evidence", path.name)
            raise ValueError(f"Missing or modified acceptance evidence for {stage} ({evidence}, {details['reason']})")
        if status != "passed":
            raise ValueError(f"Formal evaluation blocked by integration gate {stage}")
