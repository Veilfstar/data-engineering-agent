# Data Engineering Agent

面向数据工程的交互式工作台。用户可以在浏览器内提出数据需求，确认指标和粒度，生成 SQL/dbt 模型，查看质量和血缘，并将通过验证的产物提交调度或发布。项目以**招聘需求分析**和**零售仓库分析**两条业务链路验证这些能力。

## 工作台能做什么

| 功能 | 在工作台中完成的操作 |
| --- | --- |
| Agent 对话 | 选择业务域，澄清指标、数据粒度和验收口径 |
| Web 与终端协作 | 恢复同一会话和运行历史，共享含附件、证据和运行配置的追问队列，并在终端管理模型、技能、工具和知识库 |
| 工作流 | 查看任务和实时事件，答复 Agent 的澄清问题，重试失败任务，查看产物 |
| 数据源连接 | 配置 28 类连接器，通过只读策略、查询限行、超时、字段脱敏和 SQL 审计控制访问。已有 21 类通过本机实机联调 |
| 数据资产与语义 | 浏览 dbt 模型、血缘和质量结果，审核语义与参考 SQL 后同步到知识库 |
| 技能与工具 | Web、终端和原生 Agent 共用项目技能库。独立 MCP 客户端也可调用数据集目录、契约核对和归因工具 |
| 业务数据分析 | 执行指标归因、对账与数据契约核对，将结果保存为可复查的工作台产物 |
| 调度与展示 | 使用 Airflow 重放经验证的 SQL，通过 Superset 查看候选或已发布数据 |
| 评测 | 使用原版评分器记录任务级结果、执行证据和可取得的 Token 用量 |

[功能清单与联调状态](docs/workbench-implementation-gaps.md) · [操作说明](docs/operations.md)

## 技能与工具

项目提供 7 项自有技能，覆盖需求澄清、Airflow DAG 编写、调试、测试、部署和上下游血缘。工作台另带 1 项只读数据分析技能。当本机的参考包齐备时，会再加载 51 项数据工程技能，覆盖 dbt、数据质量、语义层、对账、BI 和 Flink。已在招聘和零售的原生 Agent 中分别验证这套 **59 项技能**可以加载。技能涉及的实际操作由对应工具和环境权限决定。

在 Web 的「技能与工具」面板按需启用技能，或在原生 Agent 的终端输入 `/skill list` 查看。执行 `npm run skills:export` 可生成两个原生 Agent 共用的技能目录。项目同时提供独立的 MCP 工具入口，包含数据集列表和字段目录、SQL 修复经验、契约预检和执行、归因期间及指标变化归因，共 **7 项工具**。 [技能和工具接入说明](docs/operations.md#主项目-agentcli-和工具)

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

## 预期交付与实际产出

| 阶段 | 预期交付 | 已交付与验证 |
| --- | --- | --- |
| 环境与数据 | 固定依赖和数据版本，可重复初始化，保证源数据安全 | 提供部署配置、版本锁和数据校验值。写入型 dbt 任务使用隔离的项目和数据库副本 |
| 工具与资产 | 统一工具调用、权限和结果契约，登记数据资产 | 接入 Agent 对话、流式事件、执行轨迹和资产索引，记录源版本、模型版本与质量结果 |
| 语义与知识 | 可执行的业务指标、可追溯的上下文和审核过的经验 | 两个业务域的来源指标均完成只读查询与对账。语义版本和参考 SQL 可经审核登记，并已在后续建模中复用 |
| 建模与治理 | 分层模型、可重跑 SQL、质量规则、血缘和影响分析 | 招聘发布候选构建 54 个模型并通过 136 项检查，重复执行的行级差异为零。零售全仓准备成功构建 2,332 个模型，仓库开发案例验证了建模、质量和血缘 |
| 工作流编排 | 可视 DAG、任务契约、产物版本、并发控制和故障恢复 | FastAPI、PostgreSQL 和 Worker 支持依赖调度、任务租约、澄清后续跑、失败重试和局部重规划。双 Worker 实测同一任务只被领取一次 |
| 发布与运维 | 审批、定时调度、运行日志、故障定位和业务看板 | 隔离环境通过实际 Airflow DAG 写入 146 行招聘数据，Superset 读回 146 行。零售候选 SQL 经 Airflow 重放验证。主环境正式发布仍需审批 |
| 动态工作台 | 统一入口连接需求、开发、治理、运维和评测 | 提供两个业务工作区，页面实时显示任务状态，可查看 SQL、质量报告、血缘、调度记录和评测证据 |
| 评测 | 隔离任务与评分环境，记录逐题结果和实验配置 | 固定 30 题主评测累计全部通过，另有单题和联调记录。各组结果按实际覆盖范围报告 |

业务门禁、阶段验收和历史联调结果见 [阶段验收登记](evaluation/acceptance.json) 与 [工程验证记录](docs/verification.md)。零售全仓准备、业务发布审批和基准测评各自有独立的验收记录。

## 已完成的评测

**主评测**　完整平台组使用 DeepSeek `deepseek-flash`，在预先固定的 30 题样本上由 Harbor 原版评分器逐题判定，累计 **30/30 题正式通过**。

| 题型 | 正式通过 / 样本数 |
| --- | ---: |
| 数据分析 | 19 / 19 |
| 开发与 Bug 修复 | 5 / 5 |
| 数据工程 | 4 / 4 |
| 维度建模与快照 | 2 / 2 |

样本参照官方 Fast-30 的规模，按类别固定抽样。**30/30 是累计通过数，包含修复后复测通过的题目，不代表首次通过率或全量题库通过率。** 各题运行版本见逐题记录。 [固定样本](evaluation/harbor-sample-fast30-scale.json) · [逐题得分](evaluation/harbor-results.json) · [评测与修复记录](projects/retail/knowledge/harbor-evaluation-recovery.md)

| 其他评测 | 已取得的结果 | 覆盖范围 |
| --- | --- | --- |
| BIRD | 完整平台组在留出第 2 题的 3 轮执行均与参考结果匹配 | 单题、3 轮 |
| DAComp DE-Impl | 第 004 题正式 CFS **20.00/100**，10 张表中 3 张严格匹配。辅助排查并修订后，隔离复核达到 **100.00/100、10/10** | 单题工程成绩。正式分与辅助修订结果独立记录 |
| 工程回归 | **85 项本地测试通过** | 覆盖工具契约、工作流状态、模型验证、发布与评测记录等核心模块 |

## 本地启动

从 GitHub 克隆后，在 Windows 上准备 Python 3.12、`uv`、Node.js 22 或更高版本，以及运行中的 Docker Desktop Linux 引擎。在项目根目录运行下列命令。安装脚本会下载锁定的运行依赖、源库和资产，准备 dbt 环境并生成本地招聘数据库。 [复现说明](docs/reproduce.md)

在项目根目录创建本地配置。如果已有 `.env`，沿用现有文件。填写 `PLATFORM_DB_PASSWORD`、`PLATFORM_API_TOKEN`，并为启用的对话或评测提供对应模型的密钥。工作台对话使用 `DASHSCOPE_API_KEY`，DeepSeek 正式评测读取 `DEEPSEEK_API_KEY`。 [配置模板](.env.example)

```powershell
uv run --no-project --python 3.12 python scripts/bootstrap.py
```

本地配置填好后，构建工作台并生成原生 Agent 的技能目录，再启动所需容器。

```powershell
Push-Location ui-platform
npm.cmd ci --ignore-scripts
npm.cmd rebuild duckdb
npm.cmd run skills:export
Pop-Location
docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --build --wait postgres datus datus-retail
```

在三个终端分别运行以下三个命令。浏览器工作台使用邮箱和密码登录，本机 Python 数据 API 使用项目访问令牌。 [打开本地工作台](http://127.0.0.1:8010/)

```powershell
./scripts/Start-WorkspaceUI.ps1 -Service api
./scripts/Start-WorkspaceUI.ps1 -Service data
./scripts/Start-WorkspaceUI.ps1 -Service web
```

需要执行后台工作流时，再打开一个终端启动 Worker。

```powershell
.venv/Scripts/python.exe -m platform_app.worker --workers 2
```

## 目录与验证

| 目录 | 内容 |
| --- | --- |
| `platform_app/` | API、Worker、dbt 验证与评测适配 |
| `ui-platform/` | Web 工作台、终端客户端、网关、技能库和 MCP 工具入口 |
| `web/` | 主项目的旧版工程控制台 |
| `projects/recruitment/`、`projects/retail/` | 招聘和零售的业务契约、模型与知识记录 |
| `projects/shared/` | 两个工作区共用的需求澄清规则 |
| `deploy/` | Agent、PostgreSQL、Airflow、Superset 的本地部署 |
| `evaluation/` | 固定样本、实验计划和评测入口 |
| `scripts/` | 干净克隆后的依赖与数据准备入口 |
| `locks/` | 依赖版本、上游提交及数据校验值 |

```powershell
.venv/Scripts/python.exe -m pytest -q
```

源数据库、评分参考数据、模型密钥和运行日志保存在本地。 [验证记录](docs/verification.md)
