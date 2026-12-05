# 本地运行手册

[Data Engineering Agent](../README.md)

工作台通过 FastAPI、PostgreSQL 和独立 Worker 记录工作流、依赖、执行尝试、事件和产物。测试方案、已完成验证及待验收环节见 [当前验证记录](verification.md)。

## 本地验证

在项目根目录运行以下 PowerShell 命令。首次运行先使用 Python 3.12 安装平台依赖。Datus 原生依赖由 Docker 按上游 `uv.lock` 在 Linux 中安装。

```powershell
uv venv --python 3.12
uv pip sync requirements.lock
.venv/Scripts/python.exe -m platform_app.lever --agent
.venv/Scripts/python.exe -m platform_app.runtime.prepare_fastembed
.venv/Scripts/python.exe -m platform_app.runtime.prepare_agent_web
docker compose --env-file .env -f deploy/compose.yaml up -d --build datus
.venv/Scripts/python.exe -m platform_app.runtime.verify_agent --catalog-only
.venv/Scripts/python.exe -m pytest -q
```

上游 Datus 源码需在 `vendor/Datus-agent-main/`。Lever 官方发布包需解压至 `data/datus-de-lever-quickstart/`。参考副本版本、发布包和源库哈希记录于 `locks/`。

Datus 的本地语义索引使用上游默认开源 FastEmbed 模型。准备命令按 `locks/fastembed-minilm.json` 下载并逐文件校验，两个 Datus 服务从同一只读缓存加载权重。

模型联调使用百炼华北 2（北京）的已核对免费额度。将 API Key 填入本地 `.env` 的 `DASHSCOPE_API_KEY`。账户侧保持免费额度用尽即停。Datus 启动时从已确认的免费对话模型中选择最早到期的一款，当前为 `qwen3.8-max-0902`。到期当天停止发送请求，重新启动两个 Datus 服务即可选择下一款。

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile retail up -d --no-build --force-recreate datus datus-retail
.venv/Scripts/python.exe -m platform_app.runtime.verify_bailian
.venv/Scripts/python.exe -m platform_app.runtime.verify_agent
```

## 工作台和 Worker

浏览器通过 [本机动态工作台](http://127.0.0.1:8010/) 访问。该地址由 FastAPI 同时提供页面、API 和工作流事件流。

打开「Agent 对话」并选择 Lever 或 Retail，即可使用原生 Datus Web Chat。工作台复用上游对话界面与 API，前端依赖按 `locks/agent-web-assets.json` 下载和校验。工作流页通过事件流自动更新任务状态。

两套 Agent 共用 `requirement-intake` 技能。可以在对话中请 Datus 使用该技能澄清指标、过滤条件、粒度和验收规则。工作台「数据资产」可查已构建模型、画像和血缘。「登记版本」从 PostgreSQL 读取源与模型版本、已知粒度和质量状态。既有工作流可用 `platform_app.asset_catalog` 将当前版本的校验产物登记到索引。工作流任务统一保存工具结果与跟踪标识，Datus 调用同时保留原生 SSE。

本地 `.env` 设置 `PLATFORM_DB_PASSWORD` 和 `PLATFORM_API_TOKEN`。工作台登录使用后者。服务绑定本机回环地址，元数据库默认使用 25439。

Retail 原生对话默认使用 8001。若该端口已被占用，请在 `.env` 同时更改 `DATUS_RETAIL_PORT` 和 `DATUS_RETAIL_URL`。启动 Retail 前，先准备下文所列的 Retail 数据库。

API 和 Worker 启动时运行 Alembic 升级。工作流页展示质量运行及规则的观察值，业务语义页提供已审核同步的版本记录。

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --wait postgres datus datus-retail
.venv/Scripts/python.exe -m uvicorn platform_app.api:app --host 127.0.0.1 --port 8010
```

在另一终端启动 Worker。

```powershell
.venv/Scripts/python.exe -m platform_app.worker --workers 2
```

Datus 返回需要人工澄清的问题时，工作台会在对应任务显示文本或选项。提交答复后，Worker 使用原会话 ID 和事件游标继续执行。确认不了原会话终态时，任务显示 `UNKNOWN`。

工作流页可重试已失败的任务，或通过局部重规划创建新版本。取消时记录原因，取消待执行任务并向已登记的 Datus 会话发送停止请求。产物清单提供输入产物、源和语义版本及校验时间。

零售开发联调使用固定提交的原始 dbt 工程。将官方库物化到 `vendor/data-eng-bench/base-image/database/retail.duckdb`，在独立虚拟环境安装依赖，再从工作台选择 Retail。Worker 会为每次尝试复制 dbt 项目和数据库，只对独立副本运行 dbt。

Retail 候选验证将原生 Datus 生成并通过契约检查的仓库 SQL 写入独立 dbt 模型。原生 dbt 同时构建候选投影和上游仓库 staging，并逐行对账。候选报告保留输入和执行 SQL 的哈希以及源表依赖。发布门禁验证运行上游 dbt 项目的完整构建，保留原生 manifest、测试结果及模型依赖供排查。

工作台的「Retail 重复采集修复候选」在隔离副本内折叠业务字段完全一致且业务键非空的采集重放，继续用原生唯一性规则识别真实冲突。运行 `platform_app.retail --full-replay-candidate --packages-from workspaces/retail/dbt-dependencies` 可以在同一规则集下复查全量影响。发布门禁仍使用完整质量结果。

工作台的「Retail 订单状态标准化候选」将无法唯一解释的短码 `c` 映射为标准状态 `unknown`，保留未经转换的 `source_status` 和订单。运行 `platform_app.retail --order-status-candidate --packages-from workspaces/retail/dbt-dependencies` 会执行三条订单对账和六条交易时间候选检查。

Retail 发布失败可用 `platform_app.runtime.retail_gate_review --baseline <上游报告目录> --candidate <候选报告目录> --output <诊断文件>` 逐项核对。该命令通过原生 dbt manifest 追踪源表，并绑定两份报告和固定源快照的哈希。提供 `--official-prebuilt <官方镜像内的 DuckDB> --official-parity-output <对照报告>` 可同时比较两份源数据中的异常。运行 `platform_app.retail --status-key-candidate --packages-from workspaces/retail/dbt-dependencies` 可验证状态字典的实体范围复合键候选。

手册 §10.4 的 WMS 开发联调可以用 `platform_app.runtime.retail_integration --require-same-projection --revision <工作流修订目录> --airflow-rest <运行记录> --airflow-dbt <原生 dbt 报告> --out <证据文件>` 复核。证据绑定 Agent SQL、原生 dbt 质量与血缘以及 Airflow 实际执行的同一投影。 本地证据文件为 `workspaces/retail/s6-live-chain/integration-evidence.json`。

Retail 候选工作流通过后，可在执行产物区选择「在 Airflow 重放已验证的 SQL」。新链路的验收使用上述命令并带 `--require-same-projection`，校验 Airflow 输出与工作流的原始 SQL、dbt 模型和快照一致。

「Retail 全量修复候选」在同一个隔离工程中启用重复采集修复、订单状态标准化和实体范围复合键，并保留所有原生发布断言。工作台的需求流程和调度页分别接入 Worker 与 Airflow。可用 `platform_app.retail --integrated-candidate --packages-from workspaces/retail/dbt-dependencies` 独立重跑。候选报告记录各订单模型的短码追溯数量、标准化校验、复合键检查和完整门禁状态。

Retail 工作区先运行「全仓处理」。Worker 在隔离副本上执行官方的 SAP 商品关联修复，再通过 `dbt run` 建全仓模型，保存 DuckDB 副本、资产清单、血缘和执行报告。工作台在全仓处理成功后开放「跨域开发联调」的执行。Retail 质量页显示本次全仓模型执行结果。命令行入口为 `platform_app.retail --prepare-warehouse --packages-from workspaces/retail/dbt-dependencies`。独立全仓诊断可用 `--project-gate` 复现，业务发布和审批使用 Lever 工作区。

可通过 `.venv/Scripts/python.exe -m platform_app.retail --full` 在独立副本运行完整构建。已有与上游锁定版本匹配的本地 dbt 包时，可以用 `--packages-from <已安装依赖的 dbt 项目目录>` 离线运行。命令会输出本次报告目录。

Airflow 从 `workspaces/retail/dbt-dependencies` 只读加载本地 dbt 包。该目录包含 `package-lock.yml` 和安装完成的 `dbt_packages/`。运行器会先核对包名和版本。

```powershell
uv venv --python 3.12 .venv-dbt
uv pip sync --python .venv-dbt/Scripts/python.exe locks/dbt-windows.lock
```

Airflow 和 Superset 通过独立 Compose profile 启动。根据 `.env.example` 设置本地服务密码。工作台的调度页面和命令行都可手动触发候选 DAG，运行记录通过 Datus 的锁定 Airflow 插件写入元数据库。

Compose 先初始化 Airflow 工作卷的目录所有者，随后启动调度服务。候选作业在独立运行目录中保存报告和日志。

业务语义页的「打开 Superset 招聘候选看板」使用 Superset 原生登录。候选数据通过 `.venv/Scripts/python.exe -m platform_app.bi` 同步至验证表，看板元数据保存在本项目的 Superset 卷。

Datus 从 Lever 项目的 `agent-config/skills` 加载 Astronomer 的 DAG 编写、测试、排障、部署和上下游血缘工作流。每项技能包含本项目的 Airflow 2.10 接入说明、上游参考和原许可证。

```powershell
uv pip install --python .venv/Scripts/python.exe --no-deps ./vendor/Datus-Plugins-b4bf2c70c2647cf878a00dc04306b45d6a0b18e6/datus-airflow-plugin
docker compose --env-file .env -f deploy/compose.yaml --profile operations --profile bi up -d airflow serving superset
.venv/Scripts/python.exe -m platform_app.operations
.venv/Scripts/python.exe -m platform_app.operations --project retail --timeout 600
```

## Lever 数据质量

```powershell
.venv/Scripts/python.exe -m platform_app.lever
```

命令在隔离副本上执行六张表，记录列结构、血缘、关联对账和重跑比较。该版本的官方数据在 `REQ-1108` 和 `REQ-4187` 各有两条不同需求。按照当前业务决定，继续执行编码唯一性规则并阻断发布。命令返回非零，报告保存在 `workspaces/lever/requisition_report.json`，原始数据库和现有发布副本保持原状。

运行 `.venv/Scripts/python.exe -m platform_app.lever --candidate` 可复现 [改码提案](lever-correction-review.md)，输出保存在 `workspaces/lever/candidate/`。确认后，审批文件需要记录 `decision: APPROVED`、`approver` 和精确的 `proposal_sha256`。以 `--approved <审批文件>` 提交验证，或在 Worker 环境设置 `LEVER_CORRECTION_APPROVAL`。

运行 `.venv/Scripts/python.exe -m platform_app.lever_expansion --review-opportunity-grain` 可在隔离副本中复现 54 个模型及机会粒度提案。输出位于 `workspaces/lever/expanded-grain-review/candidate/`，前提和影响见 [改码与机会粒度提案](lever-correction-review.md)。

「Lever 全分层发布门禁」复用同一审批网关与每日 DAG。工作台在缺少业务确认时会生成包含 SQL、源和改码提案哈希的诊断产物。机会粒度审批记录应包含 `decision: APPROVED`、`approver`、`source_sha256` 和 `pipeline_sha256`，并通过 `LEVER_OPPORTUNITY_APPROVAL` 指向该记录。另通过 `LEVER_CORRECTION_APPROVAL` 提供需求改码审批。调度端会对全分层规则及重跑结果重新校验，通过后更新现有需求 Serving 投影。

发布流程在工作台选择「发布门禁验证」，成功后提交发布审批、决定并启用每日作业。审批绑定当前工作流版本及质量报告哈希。启用后，Airflow 以每天北京时间 03:00 为默认调度时间，用独立 DuckDB 副本重跑已批准的 SQL 和质量规则，通过后将结果写入 Serving 的 `published.lever_requisitions`。改码业务确认与工作流产物发布审批分别保留记录。

Serving 产出后，使用 `.venv/Scripts/python.exe -m platform_app.bi --published` 将 Superset 看板绑定到正式数据表。候选看板继续通过同一适配器读取独立的验证表。

发布快照与 Airflow 运行回执写入同一个 PostgreSQL 事务。同一运行重试会校验快照哈希并跳过重复写入。工作台的失败诊断从原生 Airflow 插件读取任务日志，呈现故障分类和修订草案。

源库的 `headcount_total` 和 `headcount_hired` 是布尔字段。SQL 按 staging 契约将标志转换为 0 或 1，数据只能反映源标志。时间戳按源文本偏移量解析，并统一保存为 UTC。

## Lever 源模型验证

```powershell
$result = docker compose --env-file .env -f deploy/compose.yaml exec -T datus python /project/verify_semantics.py
if ($LASTEXITCODE -ne 0) { throw "Dosi validation failed" }
$result | Set-Content -Encoding utf8 workspaces/lever/dosi_source_verification.json
```

Dosi 使用上传 Datus 版本的本体格式 `0.2.0.dev0`。上传 Ossie 快照中的 JSON Schema 固定为 `0.3.0.dev0`，因而此处使用 Datus 随附的原生解析器验证映射。源模型用于开发验证，正式指标还需绑定通过发布门禁的 marts 数据。

Retail 使用独立的只读 datasource 和 WMS 仓库语义。工作流从该 datasource 调用原生 Explore，再复用固定 dbt 工程。

业务语义页的来源指标由 Datus 原生 Dosi 编译并只读执行。可查询 Lever 源需求数或 Retail 源仓库数，支持按状态或仓库类型分组。

用以下命令生成工作台可读取的语义对账报告。

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile retail up -d --build datus datus-retail
$result = docker compose --env-file .env -f deploy/compose.yaml exec -T datus-retail python /project/verify_semantics.py
if ($LASTEXITCODE -ne 0) { throw "Retail Dosi validation failed" }
$result | ConvertFrom-Json | Out-Null
$result | Set-Content -Encoding utf8 workspaces/retail/dosi_source_verification.json
```

Dosi 对账报告含源库和 subject 文件的哈希。语义审核通过后可用审核记录中的报告哈希同步到 Datus 原生 KB。以下示例以 Retail 为例。

工作台「业务语义」提供草案登记、验证、原生发布和废弃操作。新草案可先登记，验证及发布必须提交与当前语义文件一致的 Dosi 证据。成功工作流的只读建模 SQL 可在工作流页登记为知识候选。两域各自审核和同步到原生 Datus 参考 SQL 库，后续建模通过原生 `sql_paths` 引用。正式测评的任务上下文与已审核开发知识隔离。

```powershell
.venv/Scripts/python.exe -m platform_app.runtime.sync_semantics retail --evidence workspaces/retail/dosi_source_verification.json --approved-sha256 <审核通过的报告哈希> --reviewer <审核人>
```

```powershell
uv venv --python 3.12 .venv-wren
uv pip sync --python .venv-wren/Scripts/python.exe locks/wren-windows.lock
uv pip install --python .venv-wren/Scripts/python.exe --no-deps ./vendor/WrenAI-main/core/wren
.venv-wren/Scripts/python.exe -m platform_app.runtime.verify_wren
```

在工作台「业务语义」选择「Wren 对账 Lever 候选 marts」，可查看总量或按状态分组的结果和 Wren 执行计划。工作台在独立的 `.venv-wren` 进程内运行规划与对账。日常指标由 Dosi 负责，Wren 仅接收已验证的 Lever 查询。

验证器从 Dosi 结果提取 SQL，转换逻辑字段后交给 Wren 规划，再在只读源库执行规划 SQL，逐行对比两份结果。

## 正式测评入口

正式运行遵循 [测评计划](../evaluation/plan.yaml)，需要 S0–S6 的验收记录。每阶段以 `S0` 至 `S6` 为键，填写 `status: PASSED`、`evidence` 和证据的 `sha256`。证据路径可为绝对路径，也可相对于验收记录所在目录。运行器先校验证据，再获取模型配置。

工作台的「正式测评」页显示各阶段的验收登记和证据校验状态。提交测评时重新核对完整登记和证据哈希。

项目的主测评采用 Snowflake Data-Eng-Bench。工作台默认列出从官方 `fast-30.txt` 固定抽取的四道 DuckDB 零售题，分别考查新建日订单汇总、修复客户指标、维护历史快照和构建网页会话分析模型。先跑完整系统组一轮，再使用相同模型、预算和题目运行原生 Datus 对照。原生 Harbor verifier 给出逐题结果。只在四题全部取得 verifier 判定后发布该组的通过率，另外记录未评分题数、耗时和可取得的 Token。DAComp 与 BIRD 结果各自依照原指标留档。

测评环境改动后，先运行 `.venv-eval/Scripts/python.exe -m evaluation.harbor_preflight`。这一步使用官方参考执行器逐题检查 Docker、dbt 和原版 verifier，隔离模型密钥，结果写入 `workspaces/harbor-preflight`。可用 `--task <官方题号>` 复跑单题。参考执行结果用于检查评分链路，与 Agent 结果分开。

同一任务可勾选「按相同配置提交六组对照」，在同一事务中登记原生、完整和四组消融。模型、题目和轮次保持一致。DAComp 工程任务的源数据库与开发快照重合时，工作台和命令行都会在预测前拒绝。专项测评需先独立登记标签和逐轮执行证据。

工作台「正式测评」通过平台 API 排队，Worker 复用各套件的原生运行入口。默认读取 `evaluation/acceptance.json`，可在本机配置 `PLATFORM_EVALUATION_ACCEPTANCE`。申请保存提交时的验收记录哈希，Worker 运行前会复核。套件、任务和实验组由服务端检查。专项的独立标签放在 `evaluation/specialist/scoring/<套件>.json`，逐轮正式证据放在 `evaluation/specialist/observations/<实验组>/<套件>.json`。

`platform_app.measure` 连接 Datus/BIRD 和 Harbor。 `platform_app.evaluation` 连接 DAComp 原生评分器。 `platform_app.specialist` 读取隔离的预期标签与逐轮执行证据，支持本体、调度、血缘、质量和运维专项。三者的参数见模块 `--help`。正式报告和可下载的原生证据出现在「正式测评」页。

BIRD 的同环境对照用 `platform_app.bird_prediction` 生成六组预测。每题每轮启动独立 Datus 容器，仅挂载本题数据库和运行配置。结构增强来自 SQLite Catalog 外键，需求契约限制查询形状，调度组使用独立 PostgreSQL schema 的平台任务与租约，记忆组使用已验证的通用 SQL 经验。原生组使用默认对话 Agent。消融组分别关闭对应的一项增量。预留开发题 0 和 1 由正式入口排除。

`platform_app.bird_score` 校验预测的文件哈希，在隔离的评分阶段运行参考 SQL，并用固定版本的 Datus 比较器。 `platform_app.bird_matrix` 聚合六组同题同轮结果，校验使用相同模型、快照、镜像和预算，分别报告首次、至少一轮、每轮通过和耗时。

`platform_app.export_dacomp` 将已通过检查且绑定正式任务快照的 SQL 产物导出为 DAComp DE 的 `run.py` 和 `sql/pipeline.sql`。执行时验证源文件与 SQL 哈希，在新数据库副本上重建。测评使用独立正式快照。

Evol 用 `platform_app.export_dacomp --model SQL_PATH=ARTIFACT_ID` 按路径覆盖审核通过的模型。需要变更层级依赖时同时提供 `--dependencies`。导出保留官方 `run.py` 和起始 SQL，评分前复核预测冻结清单及官方运行脚本。

`platform_app.export_dacomp_report arch` 将已检查的架构产物转换为官方的按题编号命名的 YAML。分析使用 `platform_app.export_dacomp_report da`，把 Markdown、轨迹和引用的图表打包成单题 JSONL。

`platform_app.dacomp_prediction --acceptance <阶段证据> --task <官方题号> --group <实验组>` 是隔离预测入口，模型默认选择当前有效且最早到期的已批准免费文本模型。DE-Impl 按任务配置生成模型 SQL。DE-Evol 先确定变更路径，再覆盖对应模型，继续使用原生构建脚本。DE-Arch 导出单题 YAML。DA 将文字分析、轨迹和从只读 SQLite 查询生成的 PNG 图表导出为单题 JSONL。模型只读取选中任务的公开输入，预测产物保存文件哈希、源库哈希、实验组和预算。评分入口需验证这些哈希，再沿用原生评分流程。

分析任务的源库可用 `platform_app.runtime.prepare_dacomp --da-task <官方题号>` 按题登记。评分需要的独立参考资料通过 `--da-scoring-task <官方题号>` 保存到独立目录，供官方 DA 评分器使用。DE-Arch 默认由评分进程读取锁定源码自带的中英文参考文件。预测容器的挂载不包含评分目录。

DAComp DE 源数据与 Gold 可用 `.venv/Scripts/python.exe -m platform_app.runtime.prepare_dacomp tasks gold` 获取。命令固定官方 revision，从发布元数据核对 SHA-256，支持有服务端 Range 确认的断点续传。源与 Gold 分别写入 `evaluation-data/dacomp/tasks` 和 `evaluation-data/dacomp/gold`。 [官方任务数据](https://huggingface.co/datasets/DAComp/dacomp-de/tree/8c4a18983b0733256fffb593f7febb9ab6697854) [官方 Gold](https://huggingface.co/datasets/DAComp/dacomp-de-gold/tree/11f04f026f67ae9dfaabdc0aa9a6f10f70661d08)

已有 Gold 压缩包时，用 `.venv/Scripts/python.exe -m platform_app.runtime.import_dacomp_gold dacomp-de-gold.zip` 注册。导入按官方评分配置选择参考数据库，并登记每个文件的大小和校验值。DAComp DE-Impl、DE-Evol 在 `--gold` 省略时使用已注册的独立评分目录，运行前复核对应数据库。正式预测输入使用单独的任务源数据归档。

任务归档准备好后，用 `.venv/Scripts/python.exe -m platform_app.runtime.import_dacomp_tasks` 注册独立输入。输入目录保留官方题目、起始数据、SQL 和运行脚本。DAComp DE-Impl、DE-Evol 评分在省略 `--source` 时按任务加载已注册的源数据，校验起始库后提供给隔离构建环境。

DAComp 和 Harbor 使用独立 Python 环境。安装锁定的 Harbor 依赖后叠加 DAComp 评分依赖。

```powershell
uv venv --python 3.12 .venv-eval
uv pip sync --python .venv-eval/Scripts/python.exe locks/harbor-windows.lock
uv pip install --python .venv-eval/Scripts/python.exe -r locks/dacomp-windows.lock
uv pip install --python .venv-eval/Scripts/python.exe -r locks/harbor-platform-windows.lock
uv pip install --python .venv-eval/Scripts/python.exe -r locks/dacomp-charts-windows.lock
```

Harbor 使用 `platform_app.measure harbor --group <实验组>`。原生基线、完整功能组与四个消融组共享官方任务、DuckDB 镜像、模型和预算。平台增加的模块各自接到可执行步骤。调度组使用独立的 PostgreSQL schema，目录增强组读取试验容器的公开 Retail 目录，契约组通过独立 `dbt parse` 检查生成项目，记忆组传入已验证的通用 Retail 开发经验。原始 Harbor verifier 负责正式评分。Windows 的 Harbor 子进程以 UTF-8 加载官方任务文件。六组完成后可用 `platform_app.bird_matrix --suite harbor` 核对和汇总同题同轮结果。

DAComp 的架构与分析评分继续使用官方 rubric。文字评分调用当前有效的百炼免费文本模型，图像评分使用截图中确认免费额度的 `qwen3.8-omni-flash`。评分进程到期或耗尽请求预算后停止调用。Gold 位于独立评分工作区。DAComp DE 在离线容器内只使用任务源数据构建预测数据库。 [百炼 Omni 调用文档](https://help.aliyun.com/zh/model-studio/qwen-omni)
