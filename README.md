# Data Engineering Agent

面向数据工程的交互式工作台。项目复用上游 Agent 的对话与工具调用，将业务需求澄清、SQL/dbt 建模、质量验证和证据追踪接到同一个可操作界面。现有两个工作区是 **Lever 招聘**和 **Retail 零售**。

## 工作台能做什么

| 功能 | 在工作台中完成的操作 |
| --- | --- |
| Agent 对话 | 选择业务域，在原生 Agent 对话界面 中澄清指标、数据粒度和验收口径 |
| 工作流 | 查看任务和实时事件，答复 Agent 的澄清问题，重试失败任务，查看产物 |
| 数据资产与语义 | 浏览 dbt 模型、血缘和质量结果，审核语义与参考 SQL 后同步到知识库 |
| 调度与展示 | 使用 Airflow 重放经验证的 SQL，通过 Superset 查看候选或已发布数据 |
| 评测 | 使用原版评分器记录任务级结果、执行证据和可取得的 Token 用量 |

```mermaid
flowchart LR
    UI["动态工作台"] --> API["FastAPI"]
    UI --> Chat["Agent Web Chat"]
    API --> PG[("PostgreSQL")]
    Worker["工作流 Worker"] --> PG
    Worker --> Agent["数据开发 Agent"]
    Chat --> Agent
    Worker --> DBT["dbt + 隔离 DuckDB 副本"]
    DBT --> Evidence["质量、血缘与产物"]
    Evidence --> Airflow["Airflow 重放"]
    Airflow --> BI["Serving / Superset"]
```

## Harbor 评测结果

在一套预先固定的 **30 题样本**上，完整平台组使用 DeepSeek `deepseek-flash`，由 Data-Eng-Bench 原版 Harbor 评分器逐题判定，累计 **30/30 题正式通过**。

| 题型 | 正式通过 / 样本数 |
| --- | ---: |
| 数据分析 | 19 / 19 |
| 开发与 Bug 修复 | 5 / 5 |
| 数据工程 | 4 / 4 |
| 维度建模与快照 | 2 / 2 |

样本参照官方 Fast-30 的规模，按类别自建。累计成绩包含失败后修复再正式复测的题目。DAComp、BIRD 与原生 Agent 对照属于独立实验。 [固定样本](evaluation/harbor-sample-fast30-scale.json) · [逐题得分](evaluation/harbor-results.json) · [评测和修复记录](projects/retail/knowledge/harbor-evaluation-recovery.md)

## 本地启动

已验证环境为 Windows PowerShell、Python 3.12、`uv` 和 Docker Desktop Linux 容器。先准备锁定版本的上游源码和所用业务域的源数据。Lever 与 Retail 的源数据、安装目录和校验值见运行手册与锁文件。 [本地运行手册](docs/operations.md) · [源码版本](locks/upstream-commits.txt) · [Lever 数据](locks/data-sha256.txt) · [Retail 数据](locks/retail-source.txt)

在项目根目录创建本地配置。如果已有 `.env`，沿用现有文件。填写 `PLATFORM_DB_PASSWORD`、`PLATFORM_API_TOKEN`，并为启用的对话或评测提供对应模型的密钥。工作台对话使用 `DASHSCOPE_API_KEY`，DeepSeek 正式评测读取 `DEEPSEEK_API_KEY`。 [配置模板](.env.example)

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
uv venv --python 3.12
uv pip sync requirements.lock
.venv/Scripts/python.exe -m platform_app.lever --agent
.venv/Scripts/python.exe -m platform_app.runtime.prepare_fastembed
.venv/Scripts/python.exe -m platform_app.runtime.prepare_agent_web
docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --build --wait
.venv/Scripts/python.exe -m uvicorn platform_app.api:app --host 127.0.0.1 --port 8010
```

另开终端启动 Worker，再用 `PLATFORM_API_TOKEN` 登录。 [打开本地工作台](http://127.0.0.1:8010/)

```powershell
.venv/Scripts/python.exe -m platform_app.worker --workers 2
```

## 目录与验证

| 目录 | 内容 |
| --- | --- |
| `platform_app/` | API、Worker、dbt 验证与评测适配 |
| `web/` | 工作台前端 |
| `projects/` | Lever、Retail 和共享需求契约与业务知识 |
| `deploy/` | Agent、PostgreSQL、Airflow、Superset 的本地部署 |
| `evaluation/` | 固定样本、实验计划和评测入口 |
| `locks/` | 依赖版本、上游提交及数据校验值 |

```powershell
.venv/Scripts/python.exe -m pytest -q
```

数据和运行证据由本地流程生成。上游源码、源数据库、DAComp Gold、模型密钥和运行日志保存在本地。 [验证记录](docs/verification.md) · [第三方声明](THIRD_PARTY_NOTICES.md)
