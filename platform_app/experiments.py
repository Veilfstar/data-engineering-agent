"""Shared experiment treatments and isolated platform scheduling."""

import asyncio
from contextlib import contextmanager
from uuid import uuid4

MAX_STEPS = 12
MAX_OUTPUT_TOKENS = 4096
HARBOR_EXECUTION_PROTOCOL = "filesystem-dbt-v64"
HARBOR_OUTPUT_TOKENS = 8192
HARBOR_CONTINUATION_STEPS = 4
HARBOR_CONTINUATION_EVENT = "harbor_output_continuation"
HARBOR_OUTPUT_LIMIT_MESSAGE = "chat interaction failed: Model output was truncated at the output token limit"

GROUPS = {
    "native_datus": frozenset(),
    "full_platform": frozenset({"ontology", "contract", "scheduler", "memory"}),
    "ablation_ontology": frozenset({"contract", "scheduler", "memory"}),
    "ablation_contract": frozenset({"ontology", "scheduler", "memory"}),
    "ablation_scheduler": frozenset({"ontology", "contract", "memory"}),
    "ablation_memory": frozenset({"ontology", "contract", "scheduler"}),
}


@contextmanager
def evaluation_schema(prefix="bird"):
    from psycopg import sql
    from platform_app import store

    name = f"{prefix}_{uuid4().hex}"
    with store.connect() as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    with store.use_schema(name):
        store.migrate()
        yield name


async def scheduled_stages(project, stages, metadata):
    from platform_app import store
    from platform_app.contracts import TaskContract

    with evaluation_schema(project) as schema:
        owner = f"{project}-experiment"
        contracts = []
        for name, _, _ in stages:
            prior = contracts[-1:]
            contracts.append(TaskContract(key=name, capability="requirement", goal=f"Run {name}",
                                          depends_on=[item.key for item in prior], outputs=[]))
        workflow = store.create_workflow(project, project, "benchmark", owner, contracts)
        metadata.update(scheduler_schema=schema, workflow_id=str(workflow))
        for name, action, timeout in stages:
            row = store.claim(owner, workflow)
            if row is None or row["logical_key"] != name:
                raise RuntimeError(f"Scheduler did not issue a lease for {name}")

            async def heartbeat():
                while True:
                    await asyncio.sleep(10)
                    if not await asyncio.to_thread(store.heartbeat, row):
                        return

            watch = asyncio.create_task(heartbeat())
            try:
                async with asyncio.timeout(timeout):
                    await action()
            except BaseException as error:
                store.complete(row, "UNKNOWN" if isinstance(error, (TimeoutError, asyncio.CancelledError)) else "FAILED",
                               [], error=type(error).__name__)
                raise
            finally:
                watch.cancel()
                await asyncio.gather(watch, return_exceptions=True)
            if not store.complete(row, "SUCCESS", []):
                raise RuntimeError(f"The lease expired during {name}")
