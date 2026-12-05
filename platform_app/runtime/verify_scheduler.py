"""Check claim fencing and dependent-task blocking using PostgreSQL."""

import json
from concurrent.futures import ThreadPoolExecutor

from platform_app import store
from platform_app.contracts import TaskContract
from platform_app.lever import WORKSPACE


def main():
    store.migrate()
    goal = "Verify atomic claim, lease fencing and dependency blocking"
    first = TaskContract(key="claim", capability="requirement", goal=goal, outputs=[])
    child = TaskContract(key="dependent", capability="quality", goal=goal, depends_on=["claim"], outputs=[])
    workflow = store.create_workflow("lever", goal, "candidate", "integration-verifier", [first, child])
    with ThreadPoolExecutor(2) as executors:
        proposals = list(executors.map(lambda worker: store.claim(worker, workflow), ["lease-check-a", "lease-check-b"]))
    matches = [row for row in proposals if row and row["workflow_id"] == workflow]
    if len(matches) != 1:
        raise RuntimeError("A ready test task must be claimed by exactly one worker")
    claimed = matches[0]
    with store.connect() as db:
        db.execute("UPDATE task_attempt SET lease_until=now()-interval '1 second' WHERE id=%s", (claimed["attempt"],))
    store.claim("lease-recovery-check", workflow)
    accepted = store.complete(claimed, "SUCCESS", [])
    with store.connect() as db:
        statuses = dict((row["logical_key"], row["status"]) for row in db.execute(
            "SELECT logical_key,status FROM task WHERE workflow_id=%s", (workflow,),
        ).fetchall())
    passed = not accepted and statuses == {"claim": "UNKNOWN", "dependent": "BLOCKED"}
    report = {
        "workflow_id": str(workflow), "atomic_claim_count": len(matches),
        "expired_worker_commit": accepted, "task_statuses": statuses, "passed": passed,
    }
    (WORKSPACE / "scheduler_lease_verification.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))
    raise SystemExit(not passed)


if __name__ == "__main__":
    main()
