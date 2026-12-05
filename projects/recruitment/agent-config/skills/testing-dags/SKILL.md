---
name: testing-dags
description: 在隔离环境验证候选 DAG。
---

# testing-dags

工作台调度页面或 platform_app.operations --project lever、--project retail 通过 Datus Airflow 插件提交候选。CLI DAG 测试只在隔离 Airflow 容器中执行。记录 run ID、任务终态和数据质量报告。

上游工作流保存在 reference/upstream.md。采用其中的诊断、设计和核实步骤，执行命令以本项目接入说明为准。许可证见 ../ASTRONOMER-LICENSE。
