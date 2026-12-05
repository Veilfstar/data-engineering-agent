---
name: authoring-dags
description: 编写和维护项目的 Airflow 2.10 DAG。
---

# authoring-dags

使用 deploy/airflow/dags 下的 TaskFlow 模板。保留稳定 dag_id 和明确的工作目录。发布作业调用已固化的 SQL 和门禁，候选 DAG 写到独立副本。作者规范见 reference/best-practices.md。

上游工作流保存在 reference/upstream.md。采用其中的诊断、设计和核实步骤，执行命令以本项目接入说明为准。许可证见 ../ASTRONOMER-LICENSE。
