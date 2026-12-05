# 零售仓库

- `RAW_WMS.WAREHOUSES` 的 `WAREHOUSE_ID` 是仓库标识。固定快照 5 行且仓库 ID 互异。证据来自源库查询和原生 Dosi 对账。
- 仓库类型、国家代码按上游 dbt staging 规则去除首尾空格。源层 Dosi 模型定义见 `subject/semantic_models/retail/warehouses.yaml`。
- 完整构建的质量和血缘依据为原生 dbt `run_results.json` 和 `manifest.json`。
