"""Published tool inventory and Scheduler capability checks."""

TOOLS = {
    "requirement": ("READ", "platform", None),
    "explore": ("READ", "datus", "explore"),
    "semantic": ("READ", "dosi", None),
    "build": ("WORKSPACE_WRITE", "duckdb", None),
    "quality": ("READ", "duckdb", None),
    "lineage": ("READ", "dbt/sqlglot", None),
    "lever_model": ("WORKSPACE_WRITE", "datus", "gen_sql"),
    "retail_model": ("READ", "datus", "gen_sql"),
    "retail_catalog": ("READ", "duckdb", None),
    "retail_dbt": ("WORKSPACE_WRITE", "dbt", None),
    "semantic_query": ("READ", "dosi", None),
    "wren_plan": ("READ", "wren", None),
    "airflow_status": ("READ", "datus-airflow", None),
    "release": ("PUBLISH", "approval-gateway", None),
}

NATIVE_AGENTS = (
    "explore", "gen_sql", "gen_table", "gen_job", "semantic_modeling", "ask_metrics", "ontology_analyst",
)


def task_agent(capability, access):
    try:
        expected, _, agent = TOOLS[capability]
    except KeyError as error:
        raise ValueError("Unknown tool capability") from error
    if expected != access or expected in {"PUBLISH", "DESTRUCTIVE"}:
        raise PermissionError("Tool access does not match the Scheduler contract")
    return agent


def inventory():
    return [{"key": name, "access": access, "provider": provider, "native_agent": agent}
            for name, (access, provider, agent) in TOOLS.items()]
