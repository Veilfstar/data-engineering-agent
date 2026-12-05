---
name: tracing-downstream-lineage
description: 分析数据资产的下游影响。
---

# tracing-downstream-lineage

工作台的资产页通过 /v1/lineage/impact 查询影响。Lever 支持字段追踪，Retail 以 dbt manifest 表级依赖为依据。使用 Airflow 插件核实受影响作业，记录无法证明的字段来源。

上游工作流保存在 reference/upstream.md。采用其中的诊断、设计和核实步骤，执行命令以本项目接入说明为准。许可证见 ../ASTRONOMER-LICENSE。
