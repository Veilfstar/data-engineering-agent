# Data Engineering Agent

**把业务问题变成可验证的 SQL、dbt 模型和分析结果。**

Data Engineering Agent 是一个可本地部署的数据开发与分析工作台。数据工程师可以从一句需求出发，和 Agent 确认指标、统计粒度与关联条件，再生成候选模型，在隔离数据副本上运行质量检查。分析人员可以直接查数、核对两份结果，或按维度解释指标变化。每次执行都保留 SQL、运行事件和产物，方便复查、继续修改和提交发布。

[使用示例](#使用示例) · [快速开始](#快速开始) · [交付与验证](#交付与验证) · [评测成绩](#评测成绩)

## 一次任务怎么走

| 步骤 | 在工作台里做什么 | 可复查的结果 |
| --- | --- | --- |
| 1. 明确需求 | 选择数据源，检查表和字段，确认指标、过滤条件、关联键、输出粒度和验收规则 | 业务口径、任务契约、待确认事项 |
| 2. 开发或分析 | 生成候选 SQL 和 dbt 模型，或直接执行只读查询、数据对账、分组归因 | SQL、模型、表格、图表、分析报告 |
| 3. 验证 | 对候选模型执行 dbt 检查，核对唯一性、非空、行数和重跑差异，查看源到结果的血缘 | 质量报告、差异明细、血缘、运行轨迹 |
| 4. 审核与发布 | 审核通过后提交调度或发布。已验证的语义定义和修复经验也可进入知识库 | 审批记录、调度运行日志、可查询的数据和可复用知识 |

```mermaid
flowchart LR
    Q["业务问题"] --> C["数据源检查与口径确认"]
    C --> R["只读 SQL、对账与归因"]
    C --> M["候选 SQL 与 dbt 模型"]
    M --> V["隔离执行、质量验证与血缘"]
    R --> E["分析产物与运行证据"]
    V --> E
    V --> A["人工审批"]
    A --> S["Airflow 重放与发布"]
    E --> K["审核后写入知识库"]
```

## 使用示例

### 招聘需求建模

> 以招聘机会为粒度，每个机会取最新申请，关联 Offer，并保留没有申请的机会。给出模型和验收结果。

工作台先确认「最新」的排序和同时间记录的处理规则，再按已确认的业务口径生成或核对 SQL。验收时可以检查机会粒度是否唯一、关联后是否丢行、重跑是否得到相同结果。交付包括分层模型、可重跑 SQL 和质量报告。

[招聘业务口径](projects/recruitment/knowledge/lever-recruiting.md) · [项目 SQL](projects/recruitment/jobs/daily_lever_requisition_enhanced.sql)

### 追踪零售指标变化

> 上月零售订单总额变化了多少？哪些分组对变化贡献最大？

在「数据建模与对账」的业务归因入口选择数据、指标、分组维度、基期和对比期。结果会列出各期数值、总变化以及每个分组的贡献，供用户回查原表和导出。归因结果可以保存到分析会话，后续也能引用结果继续追问。分组贡献解释的是数值变化的构成。

同一个工作台还支持建模和发布。项目用 WMS 仓库案例实测了从源字段、SQL、dbt 检查与血缘，到 Airflow 重放的链路。 [零售业务口径](projects/retail/knowledge/retail-warehousing.md) · [跨域联调记录](docs/verification.md#s6-零售跨域开发案例)

### 在自己的数据上使用

招聘与零售是随项目验证的两个样例。可以在工作台连接自己的数据，也可以用本地 DuckDB 文件运行通用任务契约。例如，下方契约要求车辆检查结果以资产为唯一粒度，`result` 去掉首尾空格且必须有值。

```json
{
  "schema_name": "fleet",
  "table": "inspection",
  "fields": {
    "asset": {"source": "asset_id"},
    "result": {"source": "result", "trim": true}
  },
  "grain": ["asset"],
  "not_null": ["result"]
}
```

在「数据建模与对账」选择数据集、填写契约并提交候选 SQL。也可以从命令行对自己提供的数据库和契约执行同一套校验。 [通用建模与修复经验](docs/operations.md#通用建模与修复经验)

## 工作台功能

| 能力 | 使用方式 |
| --- | --- |
| 数据接入与查询 | 提供 28 类连接配置，覆盖 CSV、Excel、DuckDB、PostgreSQL、MySQL、NoSQL 和云仓等。网关执行只读校验、限行、超时、字段脱敏和 SQL 审计 |
| 分析对话 | 并行运行多个会话，从历史问题或检查点分支，可引用表格区域、报告片段和 SQL 证据。Web 和终端共享会话、产物与含附件和运行配置的追问队列 |
| 建模、对账与归因 | 检查任务契约和候选 SQL、比较左右两份数据、核对差异。按周期和维度分解指标变化并生成归因结果 |
| 知识与语义 | 检索招聘、零售或用户上传的知识文档，复用审定后的业务定义与参考 SQL。通过 DataLink 查找业务实体、字段和 JOIN 路径 |
| 产物与复盘 | 预览表格、图表、报告、SQL 和文件。表格可导出 CSV/XLSX，附件可保存为跨会话资产。Trace DAG 可按问题、工具、SQL 和产物追查执行过程 |
| 端到端工作流 | Worker 使用任务租约处理并发，支持澄清后续跑、失败重试和局部重规划。审批通过后可提交 Airflow 重放，并通过 Serving 或 Superset 查看结果 |

### 技能和工具

- **项目技能**包括需求澄清，以及 Airflow DAG 编写、调试、测试、部署、上游血缘和下游血缘。工作台还提供 `data-analysis` 技能，用于字段检查、知识检索、只读 SQL 和报告生成。
- **共享技能库**在参考包齐备时共 **59 项**，覆盖 dbt、数据质量、语义层、对账、BI 和 Flink。Web 可从「技能与工具」启用，原生 Agent 用 `/skill list` 查看，终端可用 `--configure` 管理模型、技能、MCP 和知识库。
- **独立 MCP 客户端**可以使用 **7 项项目工具**，包括数据集列表与字段目录、已验证的 SQL 修复经验、契约预检与执行、归因期间查询和指标变化归因。项目的数据权限和目标环境决定工具可以执行的操作。

[技能与工具的接入方式](docs/operations.md#主项目-agentcli-和工具)

## 快速开始

以下为 Windows 本机流程。准备 Python 3.12、`uv`、Node.js 22 或更高版本，以及 Docker Desktop Linux 引擎。依赖、镜像和样例源库首次下载需要网络。 [数据准备与复现说明](docs/reproduce.md)

**1. 准备依赖和样例数据。** 在项目根目录运行以下命令。

```powershell
uv run --no-project --python 3.12 python scripts/bootstrap.py
```

首次初始化会从模板创建本机 `.env`，已有配置会保留。设置 `PLATFORM_DB_PASSWORD` 与 `PLATFORM_API_TOKEN`。使用原生 Agent 对话时配置 `DASHSCOPE_API_KEY`，运行既有 DeepSeek 评测时配置 `DEEPSEEK_API_KEY`。Web 工作台的模型配置也可在登录后从「模型」面板管理。 [配置模板](.env.example)

**2. 构建工作台并启动项目服务。**

```powershell
Push-Location ui-platform
npm.cmd ci --ignore-scripts
npm.cmd rebuild duckdb
npm.cmd run skills:export
Pop-Location

docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --build --wait postgres datus datus-retail
```

**3. 分别在三个终端启动 Web、工作台 API 和数据 API。**

```powershell
./scripts/Start-WorkspaceUI.ps1 -Service api
./scripts/Start-WorkspaceUI.ps1 -Service data
./scripts/Start-WorkspaceUI.ps1 -Service web
```

打开 [本机工作台](http://127.0.0.1:8010/)，注册或登录。要分析自己的数据，在「数据源」连接数据库或上传文件，选择已配置的模型后新建数据任务。要查看通用契约、对账或归因，打开「数据建模与对账」。

**4. 执行后台建模和发布任务。** 需要后台工作流时，在另一个终端运行 Worker。调度与看板可按操作手册启用。

```powershell
.venv/Scripts/python.exe -m platform_app.worker --workers 2
```

[部署与操作手册](docs/operations.md)

## 交付与验证

| 交付项 | 已取得的验证结果 |
| --- | --- |
| 招聘开发与发布链路 | 招聘发布候选构建 **54 个模型**，通过 **136 项检查**，重复执行行级差异为零。隔离 Airflow 作业写入 **146 行**，Superset 读回 **146 行** |
| 零售数据仓库与开发案例 | 全仓准备阶段成功构建 **2,332 个模型**。选定的仓库开发案例单独验证了 **5 行源数据、7 项检查、模型血缘和 Airflow 重放** |
| 数据连接与查询策略 | 提供 **28 类适配器**，**21 类**有本机实机验收证据，覆盖目录、预览、限行、脱敏、审计和只读拦截 |
| Agent 工作台与工具 | 招聘与零售的原生 Agent 均验证可加载 **59 项技能**。使用真实本机接口和合成数据验证了独立 MCP 的数据目录、归因期间和指标变化归因 |
| 运行治理 | 双 Worker 联调验证同一任务只被领取一次。运行记录可回查 SQL、质量、血缘、重试、审批与发布证据 |

其余连接器仍需对应实例或云仓账号。正式业务发布需要目标环境审批。 [阶段验收登记](evaluation/acceptance.json) · [工程验证记录](docs/verification.md) · [连接器与功能覆盖](docs/workbench-implementation-gaps.md)

## 评测成绩

完整平台组使用 DeepSeek `deepseek-flash`，在预先固定的 30 题样本上由 Harbor 评分器逐题判定，累计 **30/30 题通过**。样本参照 Fast-30 的规模按类别抽取，累计成绩包含修复后复测通过的题，首次通过和全题库覆盖需分别查看。

| 题型 | 通过 / 样本数 |
| --- | ---: |
| 数据分析 | 19 / 19 |
| 开发与 Bug 修复 | 5 / 5 |
| 数据工程 | 4 / 4 |
| 维度建模与快照 | 2 / 2 |

[固定样本](evaluation/harbor-sample-fast30-scale.json) · [逐题得分](evaluation/harbor-results.json) · [修复与复测记录](projects/retail/knowledge/harbor-evaluation-recovery.md)

| 其他验证 | 已取得的结果 |
| --- | --- |
| BIRD | 留出第 2 题的 3 轮执行均与参考结果匹配 |
| DAComp DE-Impl | 第 004 题正式 CFS **20.00/100**，严格匹配 **3/10** 张表。辅助排查与修订后的独立复核为 **100.00/100**，严格匹配 **10/10** 张表 |
| 工程回归 | 既有验证记录包含 **85 项通过的本地测试**，覆盖工具契约、工作流、模型验证、发布和评测记录 |

## 仓库导航

| 目录 | 内容 |
| --- | --- |
| `ui-platform/` | Web、终端、统一数据网关、技能库、知识库和 MCP 客户端入口 |
| `platform_app/` | 数据任务 API、Worker、契约与对账、归因分析、dbt 质量验证 |
| `projects/recruitment/`、`projects/retail/` | 两个业务案例的契约、SQL、语义模型与知识记录 |
| `projects/shared/` | 共用的需求澄清规则与技能 |
| `deploy/` | Agent、PostgreSQL、Airflow、Serving 和看板部署 |
| `evaluation/`、`locks/` | 固定评测样本、评分记录、依赖及数据锁定信息 |

模型密钥、私有连接配置、源数据库副本和运行日志保存在本机。
