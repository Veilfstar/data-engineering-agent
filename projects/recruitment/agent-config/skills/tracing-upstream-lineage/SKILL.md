---
name: tracing-upstream-lineage
description: 追踪任务和数据资产的上游。
---

# tracing-upstream-lineage

作业依赖查询 Datus Airflow 插件的 DAG 和任务实例。Lever 使用 build_report 的表和字段血缘；Retail 使用 dbt manifest 的 depends_on。按 workflow revision 和 artifact hash 记录证据。

上游工作流保存在 reference/upstream.md。采用其中的诊断、设计和核实步骤，执行命令以本项目接入说明为准。许可证见 ../ASTRONOMER-LICENSE。
