---
name: debugging-dags
description: 诊断 Airflow 作业与依赖失败。
---

# debugging-dags

先使用已登记的运行 ID 刷新状态。区分依赖缺失、SQL 失败、质量门禁与外部服务超时。核对 task instance 和日志，UNKNOWN 时继续核对该运行 ID。修复在候选副本复现，再走发布网关。

上游工作流保存在 reference/upstream.md。采用其中的诊断、设计和核实步骤，执行命令以本项目接入说明为准。许可证见 ../ASTRONOMER-LICENSE。
