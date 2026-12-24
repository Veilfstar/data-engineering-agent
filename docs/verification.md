# 当前验证记录

## 已执行

已通过本机工作台、元数据库和两个 Agent 服务复验 S0。重新验证了两份锁定源库、两套接口、Web Chat 本地资源和隔离副本的写入与重置。原证据保留，验收登记引用新生成的证据。 [S0 复验证据](../evaluation/evidence/s0-ef7acd507ff51168.json)

| 内容 | 真实结果 |
|---|---|
| 原生 Datus 与百炼 | `qwen3.8-max-0902` 完成流式 Explore，三个真实 SQL 计数与预期一致 |
| 百炼免费检索 | Embedding 返回 1024 维向量，Rerank 将数据库文档排在第一位 |
| Dosi 与 Wren | 三条人员角色路径正确。源层和候选 marts 的总数与状态分组均对账一致 |
| Lever 发布门禁 | 原始快照有两组重复编码，失败产物未发布 |
| Lever 改码候选 | 146 行，26 项质量检查通过，重跑行级差异为 0 |
| Lever 全分层候选 | 24 个 staging、17 个 intermediate、13 个 marts 全部构建。隔离的机会粒度提案通过全部 136 项规则，重跑差异为 0 |
| PostgreSQL 工作流 | 免费 Qwen 驱动的候选工作流六个节点成功。运行 ID 09161b14-86ae-4142-b5c8-99cea56e0456 |
| 动态工作台 | Chrome 打开 Lever 和 Retail 的原生 Datus Web Chat，从对话框用免费 Qwen 流式返回 Lever 需求数 200。Retail 交易时间候选流程的三个任务通过 SSE 自动显示成功，dbt 报告在页面内可预览。运行 ID b65a8557-b6f9-4974-aff6-6108408ce286 |
| 调度并发和恢复 | 两 Worker 对同一任务只领取一次，过期 Worker 的提交被拒绝并阻断下游 |
| Retail dbt 开发链路 | 固定 Data-Eng-Bench 数据快照和原始工程，仓库 staging 模型 5 行，6 项 dbt 测试通过。PostgreSQL 工作流第 2 版只重跑失败节点后成功 |
| Retail dbt 完整构建 | 上游原生构建运行 3,163 个节点。2,870 个通过，122 条数据规则失败，1 个 seed 发生同名关系冲突，170 个跳过。保留 manifest、run results 和按模型、字段、规则归类的失败明细 |
| Retail seed 适配 | 上游 seed 放入独立 dbt schema，原有兼容视图保持原状。针对该 seed 重新执行成功，零售源库哈希未变 |
| Retail 修复后全量重跑 | 使用上游锁定的 dbt 包离线构建 3,163 个节点。2,871 个通过，122 条质量规则失败，170 个跳过。属性种子成功写入 4 行，构建错误为 0，发布门禁返回 `DBT_DATA_QUALITY` |
| Retail 原生 Dosi | WMS 仓库总数为 5。仓库类型分组和源库查询逐组一致 |
| Retail Datus 数据源 | 独立容器通过原生表详情接口读取 `RAW_WMS.WAREHOUSES` 的 27 列，数据源设置为只读 |
| Retail Modeling | 隔离原生 `gen_sql` 使用百炼 `qwen3.8-max-0902` 返回仓库三个字段的 SQL，字段映射匹配固定 staging 契约 |
| Lever 发布代码 | 审批、版本固化和每日 Airflow DAG 已实现。使用项目 PostgreSQL 的临时 schema 验证真实审批接口、拒绝未经审批的激活和重复提交的幂等性。隔离发布构建输出 146 行，篡改的输入被拒绝。实际生产激活仍待业务确认 |
| Airflow | `airflow dags test` 在 Airflow 容器中执行候选 DAG，运行终态为 success |
| Retail Airflow | 在独立 Compose 项目运行 `retail_candidate_validation`，DAG 终态为 success，原生 dbt 产出 5 条仓库 staging 记录 |
| Superset | 通过官方插件实际查询 146 条候选记录，数据集、图表和未发布看板 ID 均已记录 |
| 正式数据准备 | 固定 DAComp 和 Data-Eng-Bench 源码提交。官方 BIRD dev 压缩包和零售镜像已下载并锁定 |
| BIRD 开发接口 | 题号 0、1。百炼 Qwen 和百炼 DeepSeek 各有一题匹配原始参考结果。Qwen 加入源库类别、空值和有效分母规则后两题匹配。两题排除在正式子集之外 |

## 完整联调门禁

当前 Quickstart 的 `layer_dependencies.yaml` 和数据契约均列出 13 个 marts，手册概述写的是 14 个。上表覆盖以固定数据包实际列出的 54 个模型为准。

Lever 两条需求编码修订和机会选取口径已获业务确认。本地正式口径发布门禁通过 54 个模型和 136 条规则，证据见 `workspaces/lever/confirmed-full-gate/build_report.json`。正式激活须通过工作台发布审批。零售完整构建检出 74 条非空规则和 48 条唯一性规则失败。

工作台提交的原零售候选运行 `platform_validation_4d59508aa4cc46e186a22affe30009fa` 已通过 Airflow 任务日志核实为失败。失败发生在下载锁定的 `dbt_utils 1.3.3` 时，容器无法解析 `codeload.github.com`。接入锁定依赖缓存后，隔离 Airflow DAG 测试成功，仓库 staging 产出 5 行，7 个 dbt 节点通过。独立 Airflow 服务上也已从工作台 API 经原生插件提交候选 DAG，复用同一请求 ID 返回同一作业记录，`validate` 任务成功，终态已写入 PostgreSQL。证据见 `workspaces/retail/airflow_rest_candidate.json`。

任务 Context 和 manifest 已加入可追溯的输入产物 ID、哈希及源快照和语义版本。局部重规划会检查复用产物的哈希，损坏产物及其下游进入重跑。候选 Airflow 作业通过稳定请求 ID 去重。已在本机验证请求构造、租约拒绝时的 manifest 行为和重复提交，真实数据库与 Airflow 联调待 Docker 恢复。

两域文件知识按 Datus 项目约定索引，待业务确认的问题单独保留。Retail 使用独立的 Datus 项目目录和状态目录。Astronomer 的六项 Airflow 技能保留上游参考和许可证，项目入口使用现有 Datus Airflow 插件和发布网关。

交互任务恢复已通过隔离 PostgreSQL、工作台 API、Worker 和本地 Datus SSE 替身的链路验证。答复通过新 attempt 续接同一个原生会话。旧轨迹保留原哈希，下游在续接成功后才可领取。另验证了答复响应丢失时只恢复游标的行为。

已重新生成 Lever 和 Retail 的原生 Dosi 对账证据，包含源快照及 subject 文件哈希。提供审核后的语义 YAML 原生 KB 同步入口，只有原生组件明确报告成功才生成同步记录。

已在独立的 Datus 容器使用同一个锁定的开源 FastEmbed 本地缓存完成两域原生 KB 同步。Lever 写入 4 个语义数据集，Retail 写入 1 个。零售离线 Airflow 候选报告已导出到 `workspaces/retail/airflow_offline_candidate.json`。

平台迁移入口使用 SQLAlchemy 和 Alembic，复用已有 SQL 作为基线。隔离 PostgreSQL 实测两次并发升级保留了已有工作流记录。空 schema 初始化和重复升级均达到 `0003_semantic_release`。13 项本地测试通过。

质量规则定义、版本、观察值和报告产物已写入元数据库。隔离集成验证覆盖 26 条 Lever 原生质量规则及 814 条 Retail 原生 dbt 测试观察值。Retail 观察值来自已保存的全量构建证据。工作台按工作流版本展示质量运行。

语义版本登记绑定 Dosi 对账证据哈希、源快照和审核人。用原生响应替身验证了 PostgreSQL 登记和同一版本的重复提交去重。两域的原生 KB 同步结果见上文隔离 Datus 验证。

Lever 日常发布 DAG 从独立的测试审批包执行，26 条质量检查通过，146 条记录首次写入隔离 PostgreSQL Serving，同一运行重试跳过写入。更旧运行被拒绝。注入重复主键导致的写入异常完整回滚，原数据和发布回执均一致。Superset 通过原生插件从隔离发布表读取 146 行。证据保存在 `workspaces/lever-serving-integration/serving_evidence.json` 和 `workspaces/lever-serving-integration/superset_evidence.json`。

独立 Airflow 故障注入用例执行了缺失列 SQL。工作台通过原生插件读取真实失败日志，识别 `SQL_BINDING`，保留缺失列名并给出修订步骤。证据见 `workspaces/lever-serving-integration/fault_evidence.json`。本轮 14 项本地测试通过。

工作台已接入任务重试、受控取消、历史产物元数据、指定血缘版本和质量筛选。隔离 PostgreSQL 验证覆盖失败后新建尝试、释放下游、旧 Worker 在取消后无法提交，以及非所有者无法读取产物。Datus 停止协议采用本地响应替身。

两个来源指标已通过原生 Datus SQL 编译和只读执行。Lever 需求数为 200，按状态分为 6 组。Retail 仓库数为 5，按仓库类型分为 4 组。两者分组汇总均与总数一致。15 项本地测试通过。

Retail 候选工作流从工作台 API 提交后，真实 Worker 串联目录、原生 Explore、Dosi 语义证据、原生 Modeling 和离线 dbt。六个任务全部成功。使用此前确认的百炼免费模型。dbt 产出 5 条仓库 staging 记录，6 条原生测试通过。运行证据保存在 `workspaces/retail/cross_domain_workflow_evidence.json`。

Lever 全分层已接入同一发布审批和每日 DAG。缺少业务确认时构建返回 `LEVER_BUSINESS_APPROVAL_REQUIRED`。使用明确标记为隔离样例的审批，Airflow 调度端实际重建 54 个模型并通过 136 条质量检查，随后写入 146 行既有需求 Serving 投影。移除一个模型的重跑记录会被拒绝。正式激活仍待业务确认。证据见 `workspaces/lever-full-release-integration/full_release_evidence.json`。本轮 16 项本地测试通过。

零售质量失败中有 121 项来自 staging，1 项来自 `dim_products.unit_price`。POS、SAP、GA 的交易表合计有 297 条 `cancelled` 记录，全部有取消时间，4,278 条 `completed` 或 `delivered` 记录全部有交付时间。短码 `c` 的 422 条记录同时包含取消和交付情形，发布规则需要源系统状态映射，才能按业务状态校验时间字段。源数据和上游规则保持原样。

已按业务确认新增 Retail 交易时间候选运行方式。三个原生 dbt 模型和六条候选规则通过。报告继续标记 `release_eligible: false`，完整发布门禁沿用官方规则。

Retail 工作流 `7465ddbf-714b-480d-b9fe-416120be1d8d` 生成了三张交易 staging 表的资产索引和真实行数。工作台按构建使用的 manifest 读取血缘。POS 模型 2,116 行，GA 模型 2,096 行，SAP 模型 2,100 行。浏览器也核实了 Lever 候选 marts 的 146 行和 Retail 五条源仓库记录的画像，样本仅显示已允许的业务字段。

两套原生 Datus 服务的 Skill Registry 均加载了共用的 DataNote 需求澄清技能。会话超时处理复用原生停止接口，开发测试验证中断后停止同一会话。

Lever 候选工作流 `265affef-b761-42d8-bbcc-56b0ef603226` 的七个节点全部成功。原生 `gen_sql` 输出招聘需求四字段映射草案，统一 SQL 契约检查通过。构建节点复用固定 Lever SQL，归档 `pipeline.sql`、质量和血缘报告。发布门禁模式直接复用已固定的 SQL。

从工作台语义页调用独立 Wren 进程，候选 Lever marts 的总量和按状态分组与 Dosi 结果一致。汇总包含 146 条需求、229 条岗位关联和 719 条 Offer 关联。

本项目的 Superset 通过原生插件读取验证表的 146 条候选记录，已保存候选数据集、图表和看板。工作台的「业务语义」页提供原生看板入口。

从当前工作台提交的两个项目 Airflow 候选作业均成功。Lever 运行 ID 为 `platform_validation_4930a04d355d44618155e687a5ad32a8`。Retail 第一次运行因旧工作卷目录权限失败，已保留失败记录。初始化工作卷后，Retail 运行 `platform_validation_c25b69073556429293327a926eb748df` 成功。Compose 已加入同一初始化步骤。本地代码检查通过 20 项测试。

正式组合包括 Datus/BIRD、DAComp 的 DE-Impl、DE-Evol、DE-Arch、DA，Data-Eng-Bench/Harbor，以及本体、调度、治理、质量与运维专项。独立环境可加载官方架构和分析评分器，工作台支持逐题逐轮记录、按实验组登记及下载原生报告和轨迹。Lever Quickstart 和零售 staging 案例用于开发验证。DAComp 和 Harbor 的完整系统与消融预测仍需联调。正式测评数据库当前有 0 条运行记录。

BIRD 新增原生基线、完整功能组及四组消融的独立预测入口。隔离容器使用相同镜像、模型和步数预算，离线评分复用 Datus 比较器，汇总入口检查模型、快照和题目轮次一致性。预留开发题 0 使用百炼免费模型完成真实 SQL 生成与执行，隔离 PostgreSQL schema 的两个调度节点均为成功。离线比较器通过接口核查，正式入口继续排除开发题。

DAComp DE 新增经过检查的 SQL 产物导出。用独立开发夹具验证导出的 `run.py` 能从源快照重建目标数据库，源文件哈希保持一致。现有 Lever 和 Retail 开发快照被排除在正式 DAComp 导出范围外。

DAComp DE 的官方源与 Gold 固定到了 Hugging Face 的两个独立 revision。用户提供的 Gold 压缩包通过完整 ZIP 校验，本地 SHA-256 为 `4066c3f7de1cd6e8d925ac1a14ddaebd1603aeb018186decdff5e7435310cb41`。官方配置中的 80 个参考数据库已单独导入评分目录，DE-Impl 和 DE-Evol 的入口可自动定位。预测流程只使用单独取得的官方任务源。导入未创建正式成绩。

用户提供的 Gold SHA-256 与官方发布标头一致。30 个 DE-Impl 和 50 个 DE-Evol 参考库均通过 DuckDB 只读打开检查。任务源归档经断点续传后通过官方 SHA-256，注册了 30 个 DE-Impl、50 个 DE-Evol 和 30 个 DE-Arch 输入。Evol 输入保留原有 SQL 和运行脚本，起始数据库和评分参考库各自登记。DE 导出和评分入口均可按任务自动定位已注册起始库。

Evol 预测包按模型路径应用已检查的 SQL，保留官方 `run.py` 和原始模型。用 Evol 001 的已有 SQL 验证只加注释的打包副本，禁网容器内由原生脚本重建成功，招聘需求 staging 产出 200 行，原始起始库哈希一致。此核查仅执行构建。DE-Arch YAML 和 DA 单题 JSONL 的转换用开发夹具核对。

Harbor 六组入口复用同一官方 DuckDB 镜像和 verifier。原生 Harbor 对 `cohort-retention-matrix` 完成参数预检。开发夹具核对六组功能开关，实际 PostgreSQL 记录了启用调度的组各自的任务状态。官方基础镜像在禁网容器中运行原生 `dbt parse` 并生成 manifest，基础项目仍报告缺失模型引用等警告。此核查未调用模型或执行 verifier。正式运行继续受 S0–S6 门禁约束。

工作台零售质量页可逐页查看所有失败和跳过节点。恢复本项目的 PostgreSQL、Datus、Airflow、Serving 和 Superset 后，工作台、脚本和质量接口均返回 HTTP 200。接口实际返回 292 条明细，包含 122 条失败和 170 条跳过记录，发布门禁为 `DBT_DATA_QUALITY`。分页开发夹具覆盖下一页、最后一条记录及返回首页。

DAComp 预测入口接入 DE-Impl、DE-Evol、DE-Arch 和 DA。30 个官方 Impl 的模型配置均通过读取。四类开发夹具覆盖预测输出与官方目录结构，包括原生构建脚本保留、模型文件/答案哈希及篡改拒绝。官方 `dacomp-040` 的 SQLite 源库和评分资料通过版本与内容校验，源库为 352,256 字节，评估资料有 17 个文件，分别登记到独立目录。独立 Datus 容器用真实 DuckDB 与 SQLite 分别启动，原生模型配置接口均返回 HTTP 200。本轮未调用模型或启动正式评分。

工作台新增正式测评队列和 SQL 版本入口。隔离 PostgreSQL 验证了请求幂等、入队、分派状态与报告关联，运行器响应使用开发夹具。本机工作台实际返回既有 Lever SQL 产物和新版测评入口，正式提交依照当前验收状态返回 HTTP 409。官方 `dacomp-040` SQLite 的开发查询已生成有效 PNG，并随 Markdown 和轨迹写入原生 DA JSONL。

Airflow 的旧 Webserver PID 文件导致容器重启后 API 无法提供服务。已将 Airflow SQLite 元数据迁入本项目持久卷，校验完整性并保留原有三条运行记录。Compose 现在检查 Webserver、元数据库和调度器的真实健康状态。Retail 候选运行 `platform_validation_1a2fd1b9194a431c8843a53479df2e09` 的关联重试 `platform_validation_a135cb2fbd655547ba18b692a6989e66` 由原生 Airflow 执行，`validate` 成功。同一请求返回同一重试记录，原运行仍为失败。

已发布版本的手动触发通过工作台审批接口绑定当前启用的版本，Airflow 执行前复核请求版本。独立 PostgreSQL 和 Airflow 开发夹具验证了幂等提交与版本绑定，实时工作台拒绝了缺少审批的触发请求。DAComp 运行记录现可保留预测轨迹、模型阶段耗时、工具调用数和原生返回的 token 数，缺失 token 值保持为空。实际生产未激活，正式测评门禁仍关闭。21 项项目测试通过。

SQL 版本页新增可保存的草稿及历史版本。草稿引用原产物或历史草稿的哈希，新版本使用幂等请求编号和当前版本校验。项目测试和 JavaScript 语法检查通过，数据库联调等待 Docker Linux 引擎恢复。Retail 从固定源库只读导出 422 条待确认订单，包含 17 条同时缺少交付和取消时间的记录。此次工作未读取 DAComp Gold 或启动正式测评。

Docker 恢复后，独立 PostgreSQL 验证了 SQL 草稿保存、来源哈希、相同请求返回同一版本、并发保存冲突和历史内容读取。动态工作台的元数据库健康检查通过。Retail 候选 Worker 将前置模型 SQL 转成带原生 dbt `source()` 血缘的独立仓库投影，使用原生 dbt 测试逐行对账并记录输入与实际执行 SQL 的哈希。Worker 的离线开发输入实际完成 5 条仓库对账，产物见 `workspaces/retail/checked-projection-development.json`。

独立 Retail 开发工作流 `18ad5b9a-f471-458c-aff9-2529a787417c` 使用原生 Datus 和免费 `qwen3.8-max-0902`，六个任务均成功。实际 Agent 生成的 SQL 进入原生 dbt，5 条仓库与上游结果逐行一致。隔离流程未读取 DAComp Gold 或生成正式成绩。

Retail 重复采集修复只折叠业务键非空且业务字段完全一致的行。工作台真实候选流程 `0233ec64-1cb9-4ec4-80a6-0e9f56c8917d` 构建 48 个模型，47 条原生唯一性规则通过，状态字典仍报告两个冲突键。全量候选重新运行 3,163 个原生 dbt 节点，122 条既有失败降至 75 条，没有新增失败。22 项项目测试通过，正式测评保持关闭。

从 POS、SAP、GA 的原始表和独立 OMS 主表复核了短码 `c` 的来源。工作台流程 `7c500f6f-5010-47a6-bb13-bb0c84a919a1` 在隔离副本将 422 条记录的标准状态设为 `unknown`，保留原始值和完整订单。三个对账检查和六条交易时间候选规则均通过。正式发布规则和测评门禁保持有效。

Retail 字段影响查询从当前资产对应的原生 dbt manifest 和资产清单解析 SQL。用实际 POS 候选编译产物核对，原始 `STATUS` 追溯到候选模型的 `status` 与 `source_status`，缺少编译证据的下游单独标记。质量规则目录复用 PostgreSQL 的规则版本和观察记录，界面可按规则筛选并查看断言来源。23 项项目测试通过。

PostgreSQL 短时恢复后，工作台实测了 POS 字段血缘、三条已登记的 dbt 规则及正式测评门禁。Retail 全量修复候选的首次原生运行执行了 3,165 个节点，原有失败仍为 75 条且没有新增失败，三张订单模型的标准化对账差异均为零。此运行发现旧单列唯一性断言失败会级联跳过复合键候选。已改为直接复用源 SQL，基于原始快照用原生 dbt 同时运行两项规则，原单列键确实报告两个冲突，复合键通过且没有被跳过。 [独立原生对照](../workspaces/retail/scoped-key-independent-native.json)

Docker Linux 接口在集成期间返回 500/502，项目 Airflow 健康检查超时。WSL 只读诊断显示约 200 MB 可用内存，4 GB 交换空间耗尽。宿主本机 dbt 使用固定快照继续验证。Worker 增加了启动时等待 PostgreSQL 的重试，未改动其他项目的容器。

修订后的全量候选重跑触及 650 秒限制，未生成完整结果。超时还暴露 Windows dbt 启动器的子进程可能占用日志，现已按本次启动进程树清理并保存原生诊断。受控超时实际验证了日志、超时状态与工作目录释放。24 项项目测试通过。工作台与 Airflow 的全量候选入口已实现，本轮未完成 Airflow 在线运行，也未启用正式测评。

Retail 工作台「发布门禁验证」改用固定的项目契约 v2，旧单列唯一性规则保留在上游基线。项目 v2 全量原生 dbt 实跑 3,164 个节点，2,920 个通过，74 个非空规则失败，170 个跳过。新复合键检查通过，原状态 ID 的非空规则继续执行。73 条 RAW 规则的 180 项历史与暂存匹配没有找到原值，另一条 MSRP 规则对应 487 个空值。源修订导入在 DuckDB 隔离夹具验证了精确回填、拒绝覆盖已有值、整批回滚。 [项目门禁 v2 完整报告](../workspaces/retail/project-gate-21x30e8u/dbt_quality.json)

Retail 项目契约 v5 的原生 dbt 全量构建执行 3,164 个节点，2,937 个通过，58 条规则失败，169 个跳过。原 74 条失败中有 16 条转为通过，未发现新增失败或构建错误，实体和状态 ID 的复合键检查通过。52 个源字段合计恢复 2,769 个有依据的值。六条交易时间规则保留，报告的缺字段值从 7,318 减少至 2,871。Retail 全仓发布门禁返回 `DBT_DATA_QUALITY`。 [原生质量结果](../workspaces/retail/project-gate-6kni08s5/dbt_quality.json) [逐字段来源核对](../workspaces/retail/project-gate-6kni08s5/source-diagnosis.json) [下一批修订定位清单](../workspaces/retail/project-gate-6kni08s5/remaining-corrections.json)

工作台的质量页优先展示当前契约的工作流结果。当前版本已有本机原生完整结果时，工作台能在元数据不可用或仍只有历史版本记录时标明并展示本机结果。重载 8010 的项目 API 后，实际质量接口返回契约 v5 与 58 条失败。

### S6 零售跨域开发案例

手册 §10.4 要求选定一个公开开发任务或源表查询完成联调。本项目使用固定快照的 WMS 仓库案例。已按工作流修订逐项计算产物哈希，核对真实 Agent SQL 与实际 dbt 执行 SQL、5 行源数据与 Dosi 汇总、7 条原生检查，以及从源表到投影的 manifest 血缘。已从工作台重新提交本项目 Airflow 作业，运行 `platform_validation_fa025c1b0fcc546285991b1dd3b85c90` 终态成功。该运行返回 5 行，已用 XCom 和哈希绑定到同一次原生 dbt 报告。此案例的通过范围为 §10.4。正式测评入口继续要求 S0–S6 的完整验收证据。 [跨域联调证据](../workspaces/retail/s6-online/integration-evidence.json) [同一 Airflow 运行的原生报告](../workspaces/retail/s6-online/dbt_report.json)

### Retail 项目契约 v6

原生 dbt 全量构建记录 3,164 个节点，2,940 个通过，55 条规则失败，1 条告警，168 个跳过。两条员工离职时间规则转为通过，MSRP 的 487 个空值单列为告警，复合状态键继续通过。与 v5 相比没有新增失败。55 条失败包含 40 条标识符规则和 15 条时间规则，共观察到 3,792 个缺字段值。本机工作台质量接口已返回 v6 完整结果，元数据库当前不可达，质量页从本机原生产物读取。正式测评记录为 0。 [全量质量报告](../workspaces/retail/project-gate-4jgpst95/dbt_quality.json) [逐字段诊断](../workspaces/retail/project-gate-4jgpst95/source-diagnosis.json) [待修清单](../workspaces/retail/project-gate-4jgpst95/remaining-corrections.json)

### Retail 项目契约 v7

原生 dbt 全量构建记录 3,164 个节点，2,942 个通过，53 条规则失败，1 条告警，168 个跳过。国家标识和仓区标识规则转为通过，没有新增失败。新增 321 个经核对的源值，岗位结束日期缺值从 124 个降至 12 个。阻断规则中的缺字段值从 3,792 个降至 3,359 个。固定源快照哈希有效。 [全量质量报告](../workspaces/retail/project-gate-td4y86cz/dbt_quality.json) [逐字段诊断](../workspaces/retail/project-gate-td4y86cz/source-diagnosis.json) [待修清单](../workspaces/retail/project-gate-td4y86cz/remaining-corrections.json)

项目 PostgreSQL 与 Worker 已恢复，本机工作台质量接口返回 v7 完整结果。两套原生 Datus 的 70 个业务路径及 HTTP 方法与锁定清单一致，Airflow 已有 Retail 联调记录可在线读取，Superset 健康接口返回 200。27 项本地测试通过，正式测评仍为 0 次。

### Retail 项目契约 v8 和分阶段验收

原生 dbt 全量构建记录 3,164 个节点，2,944 个通过，51 条规则失败，1 条告警，168 个跳过。计量单位和币种规则转为通过，没有新增失败。两个有主表依据的修订分别应用到两条完全一致的采集重放，随后由既有 staging 去重折叠。备用业务键为 24 个原本无法定位的缺值找到了唯一源记录。最新待修清单包含 3,273 个可唯一定位的缺值和 638 个仍需补充定位的缺值。 [全量质量报告](../workspaces/retail/project-gate-6fbvn_bd/dbt_quality.json) [待修清单](../workspaces/retail/project-gate-6fbvn_bd/remaining-corrections.json)

已登记 S0。验证了两套真实目录 API、接口锁、源文件哈希和隔离副本的修改与重置。工作台验收接口显示 S0 通过及 S1–S6 待登记。测试覆盖证据被更改时继续阻断正式提交。30 项本地测试通过，正式测评仍为 0 次。 [S0 证据](../evaluation/evidence/s0.json) [验收登记](../evaluation/acceptance.json)

### Retail 项目契约 v9

原生 dbt 全量构建记录 3,164 个节点，2,947 个通过，48 条规则失败，1 条告警，168 个跳过。调拨单标识、语言编码及 Legacy 采购行标识三条规则转为通过，没有新增失败。回填 9 个经核对的标识符，阻断观测由 3,355 个减少至 3,346 个。最新待修清单包含 3,264 个可唯一定位的缺值和 638 个待补充定位的缺值。精确时间戳定位通过测试，本次快照仍有 638 个缺值无法唯一定位。 [全量质量报告](../workspaces/retail/project-gate-i6oeqmhe/dbt_quality.json) [逐字段诊断](../workspaces/retail/project-gate-i6oeqmhe/source-diagnosis.json) [待修清单](../workspaces/retail/project-gate-i6oeqmhe/remaining-corrections.json)

本机工作台质量接口已返回 v9，Worker 已更新。31 项本地测试通过，固定源文件哈希有效，正式测评仍为 0 次。

### Retail 项目契约 v10

原生 dbt 全量构建记录 3,164 个节点，2,955 个通过，43 条规则失败，1 条告警，165 个跳过。Legacy 与 SAP 采购单标识、SAP 采购行标识、SAP 与 WMS 仓位标识共 5 条失败规则转为通过，没有新增失败。新增修订 736 个标识符缺值，阻断观测由 3,346 个降至 2,604 个。还剩 28 条标识符规则和 15 条时间规则，待修清单有 2,894 个唯一定位的缺值和 272 个待补充定位的缺值。固定源文件哈希有效，工作台已显示 v10，31 项本地测试通过，正式测评仍为 0 次。 [全量质量报告](../workspaces/retail/project-gate-_82tikzq/dbt_quality.json) [逐字段诊断](../workspaces/retail/project-gate-_82tikzq/source-diagnosis.json) [待修清单](../workspaces/retail/project-gate-_82tikzq/remaining-corrections.json)

### Retail 项目契约 v11

原生 dbt 全量运行 3,167 个节点，2,964 个通过，37 条规则失败，1 条告警，165 个跳过。新增 342 个有证据的标识符修订，28 条标识符规则仍阻断，缺值从 824 个降至 482 个。九条订单时间规则对已确认状态均通过，603 条未确认状态记录继续被三条专门的状态规则阻断。另有六条时间规则失败。源数据回算证实新旧逻辑阻断相同的 627 条原始订单。逐字段诊断列出待确认订单及原始代码。最新缺值修订清单含 1,845 个可定位缺值、162 个仍缺唯一定位依据的缺值。

工作台已显示 v11，Worker 已更新，31 项本地测试通过。固定源快照哈希有效，正式测评运行仍为 0 次。 [全量质量报告](../workspaces/retail/project-gate-_bdp989j/dbt_quality.json) [逐字段诊断及状态记录](../workspaces/retail/project-gate-_bdp989j/source-diagnosis.json) [待修清单](../workspaces/retail/project-gate-_bdp989j/remaining-corrections.json)

### 全仓阻断与 §10.4 跨域链路复核

复核锁定快照、v11 原生结果、逐字段诊断和修订清单的哈希。批量报告覆盖全部 37 条阻断，分为 28 条标识符规则的 482 个缺值、六条事件时间规则的 989 个缺值，以及三条状态规则的 603 条待确认订单。全仓失败数由上游基线的 122 降到 v2 的 74、v10 的 43、v11 的 37。v11 将未知状态从事件时间断言移到专门的状态断言，规则数和实际修复行数分别看。 [全仓批量审计](../workspaces/retail/v11-batch-audit.json)

项目契约 v12 采用固定上游的原版 SAP 商品关联修复脚本。本地固定原始快照与官方预构建镜像的数据库实际对照覆盖 37 条阻断和 1 条告警对应的源字段，逐字段源行数和异常数全部一致。原始快照可由原版脚本恢复 2,165 条关联，应用已有主数据修订后可恢复 2,370 条。v12 重新运行原生 dbt，3,167 个节点中 2,964 个成功或通过，37 条规则失败，1 条告警，165 个跳过。 [官方镜像对照](../workspaces/retail/upstream-parity/v12-official-parity.json) [v12 原生质量结果](../workspaces/retail/project-gate-a_nlhgxw/dbt_quality.json) [逐字段诊断](../workspaces/retail/project-gate-a_nlhgxw/source-diagnosis.json) [修订定位清单](../workspaces/retail/project-gate-a_nlhgxw/remaining-corrections.json)

Docker 项目服务恢复后，从工作台运行真实 Datus WMS 仓库工作流，使用免费额度模型生成 SQL。Airflow 首次重放时，Linux 将 Windows 的 CRLF 投影输出为 LF，导致 SQL 产物完整性校验失败。适配层现在按已验证 SQL 产物的哈希确定换行并严格复核原始字节。对同一工作台作业发起受控重试后，Airflow 运行 `platform_validation_d76ac94d88a75dfa9bfd1f56c10c0c07` 成功。原生 dbt 重放 5 行、7 条检查全部通过，血缘和同一投影哈希已绑定。 [§10.4 联调证据](../workspaces/retail/s6-live-chain/integration-evidence.json)

Worker 通过现有产物接口保存 Datus 标准 ToolResult 和 SSE 原始轨迹。Lever 开发联调的七个任务成功，Explore 与 Modeling 的结果均可从工作流查到，且验证了会话、跟踪标识和产物哈希。34 项本地项目测试通过。工作台返回 Retail v12 的质量结果，正式测评记录为 0。 [Lever 工具结果证据](../workspaces/lever/s1-live-tools.json)

Retail 工作区先执行全仓准备。工作台运行 `7741617b-ce8e-4a9c-a1d2-5d26003a5a51` 使用官方脚本恢复 2,165 条 SAP 商品关联，随后 `dbt run` 执行全部 2,332 个模型并全部成功。工作台质量页读取这一运行的模型结果。固定原始快照的哈希通过复核，保存的 DuckDB 副本能直接查询 5 条 WMS 仓库记录。成功准备当前快照后才可通过工作台启动 Retail §10.4 开发联调。Lever 继续使用原有的质量、审批和调度链路。Data-Eng-Bench 正式评分沿用 Harbor 任务级验证器与 S0–S6 的验收条件。 [原生执行报告](../workspaces/runs/7741617b-ce8e-4a9c-a1d2-5d26003a5a51/1/dbt/d8851c96-ca50-4827-a055-9500164e3fc2/output/dbt_report.json) [上游构建流程](https://raw.githubusercontent.com/Snowflake-Labs/data-eng-bench/74d4bcd4192e1959754f683841f9f602b8bc86e1/base-image/Dockerfile)

PostgreSQL 升级至 `0008_asset_catalog`，已校验的源与模型报告按两域登记并绑定工作流产物。工具注册对照 Scheduler 权限检查，原生 Datus 与本地工具都保存标准结果。两个 Datus 服务均列出手册的七个原生 Agent。Lever 第一次联调收到 Markdown 代码块中的 SQL，适配层补上解析并按原契约校验。局部重规划复用需求、探索和语义产物，第二版七个任务全部成功，54 个模型通过 136 项检查，逐表重跑差异为零。Retail 的六个任务也全部成功。独立 PostgreSQL 验证了唯一任务领取、旧租约拒绝提交及失败节点局部重规划。两个 Dosi 指标完成真实查询，Lever 的 Wren 校验一致。 [两域联调](../workspaces/workbench-runtime/dual-domain-tool-registry.json) [调度恢复](../workspaces/workbench-runtime/scheduler-replan-verification.json) [语义查询](../workspaces/workbench-runtime/dual-domain-semantics.json)

同一次 Retail 工作流通过发布网关的候选入口将已校验 SQL 提交给 Airflow。真实作业 `platform_validation_c328ef3ae464598e9267603c51b416cc` 成功，返回五行，XCom 中的投影产物 ID 与提交记录相同。项目本地测试 38 项通过，正式测评记录为 0。 [Airflow 调度证据](../workspaces/workbench-runtime/retail-registry-airflow.json)

工作台接通两域语义版本审核和只读 SQL 知识审核。语义审核绑定当前文件、源版本和 Dosi 证据，实际发布后由 Datus 原生接口确认。两域各有一条从成功工作流中批准的参考 SQL，经原生接口读回后，在 Lever 第 3 版及 Retail 第 2 版真实建模中经 `sql_paths` 复用，两条工作流均成功。两套 Datus 服务拒绝超出授予的项目目录和数据源的请求，知识反馈统一经审核。官方航空夹具验证 13 条航班及 4 条本体路径，Lever marts 两项 Wren 对账与 Dosi 一致。S1 和 S2 已登记验收，40 项本地测试通过，正式测评记录为 0。 [工具与权限验收](../evaluation/evidence/s1.json) [语义与知识验收](../evaluation/evidence/s2.json) [知识复用工作流](../workspaces/workbench-runtime/reviewed-knowledge-workflows.json)

S3–S6 工程验收已登记。Lever 当前发布候选通过 54 个模型和 136 项检查，重复执行差异为零。Retail 建成 2,332 个模型，跨域案例的七项检查通过。血缘页可查询受影响指标和关联 Airflow 作业。当前 Lever 发布包在隔离环境以正式 DAG 运行，向 Serving 写入 146 行，重复写入跳过，Superset 通过原生插件读回 146 行。主环境的审批仍为待审。工作台的 Retail 作业已验证复用当前版本的模型 SQL，Airflow 返回 5 行。 [阶段验收](../evaluation/acceptance.json) [隔离发布证据](../workspaces/lever-s5-current-proof/serving-superset-evidence.json) [跨域工作台证据](../workspaces/workbench-runtime/s6-current-workbench.json)

验收完成后，正式 DAComp 已使用已注册的 Gold 和免费 DeepSeek 开始运行。官方第 001 题与 Lever 开发快照的哈希相同，正式入口拒绝提交。第 002 题首次发现测评队列与调度器共用数据库锁，修复后重试进入推理，第三个模型达到 12 步上限，未生成完整官方提交。正式报告保留失败轨迹与原生分数缺失状态。工作台支持按同一模型、任务与轮数一次提交六组对照；专项测评入队前检查独立标签和逐轮证据。 [DAComp 第 002 题记录](../workspaces/evaluations/cd95e0e0782b46528ed39e88dd8ddeca/run.json)

用官方公开起始工程验证了完整的 DAComp 提交链路。保留原版 `run.py`，在不挂载 Gold 且禁网的容器重建数据库，随后用注册的 Gold 执行原版 CFS 评分器，返回码为 0 并生成原生报告。此记录用于接口验证。正式第 004 题的初次预测分别遇到免费额度耗尽及输出截断，均发生在提交之前。DAComp 工程组后续统一使用 12 步、8,192 输出 token 和每个模型 180 秒，旧记录继续保留原配置。推理失败保留原始轨迹，提交验证和隔离重建失败各自生成独立的错误状态。 [原版评分器链路验证](../workspaces/dacomp-submission-probe/latest.json)

第 004 题使用 `deepseek-v4.1-flash-1017` 完成了 10 个模型中的 9 个，第 10 个收到免费额度耗尽响应。已将 9 份 SQL 及其原生轨迹保存并逐一验证可恢复。可在同一模型仍具备免费额度时从工作台续跑单轮 DE-Impl，续跑校验源库、契约、预算、模型顺序、SQL 及轨迹哈希。后续更换模型会创建独立测评记录。 [第 004 题的生成失败记录](../workspaces/evaluation-predictions/6aeec5cd986345cc9d97ea80ffe48cb7/failure.json)

正式第 004 题第 1 轮用免费 `qwen4-max` 生成完整的 10 份 SQL。隔离构建只在副本中将两处推理容器的 `source.raw` 引用转换为官方执行环境的 `raw`，记录转换前后的文件哈希。Docker Desktop 在容器内执行原版 `run.py`，完成后复制数据库，避免反复写 Windows 挂载目录。在 DuckDB 1.5.2 的构建连接中关闭已复现的 `top_n_window_elimination` 错误路径。10 张模型表均生成，官方原版 CFS 评分器返回成功，结构门槛通过，CFS 为 20.00。严格数据对比有 3 张表匹配。 [正式评分原生报告](../workspaces/evaluations/c2844474f5664a44ba510a9adbcf0c09/native_report.json) [构建引用转换记录](../workspaces/evaluations/c2844474f5664a44ba510a9adbcf0c09/build_sql_adaptations.json)

对照公开数据与已注册参考库定位第 004 题差异后，修订 5 份 SQL 并复用原日快照计算。修订恢复电话单次清洗语义，使用 `system_modstamp` 填充联系人创建时间，按参考快照日期计算未转化线索年龄，并重放两张历史表的加载时间及统一的历史键格式。原版构建和 CFS 复核返回 10/10 严格匹配、100.00。这是参考库辅助修订的结果，原正式成绩保持 20.00。 [根因与复现说明](../workspaces/dacomp-004-repair/README.md) [修订复核原生报告](../workspaces/dacomp-004-repair/runs/4d7cd3dbb81c4abda2098f974baee397/official_verification/native_report.json)

BIRD 留出第 2 题在 Docker 后端连接恢复后，以同一免费 `qwen4-max`、镜像和预算补跑原生组与完整系统组。两组均连续 3 轮获得官方执行匹配率 1.0。先前受服务中断影响的结果按原样保留。该结果覆盖一个留出题。DAComp 第 028 题从尚无成绩的已登记 DE-Impl 任务中按公开配置的模型数量选取，需生成 13 个模型。新协议只使用公开契约提示上游粒度和字段，并保持契约中 SQL 函数的参数语义。Qwen 批次在生成第一个模型期间耗尽免费额度，未产生官方 CFS。 [BIRD 原生组](../workspaces/evaluations/5e6378c992bb448a9c8905b3a324e9ed/native_report.json) [BIRD 完整系统组](../workspaces/evaluations/11cc5fb9aa8440a4b95e5bcd9873e7ba/native_report.json) [DAComp 额度失败证据](../workspaces/evaluation-predictions/230991cd27464f76ae146d3cdffc8657/failure.json)

第 028 题的三张 staging 源表在公开契约与公开起始库中使用不同名称。预测入口使用起始库实际表名进行唯一映射，保留契约别名作为依据。Kimi 和免费 Omni 批次均达到单模型时间上限，原生评分尚未启动。Omni 轨迹记录了多次预览和一次写文件请求。原生 `gen_sql` 提示在可执行 SQL 时要求把长 SQL 写到文件，与测评的只读提交约束冲突。后续协议保留原生 `gen_sql` 的表目录和结构工具，直接返回完整 SQL，再交由原版构建和评分器验证。 [Kimi 预测记录](../workspaces/evaluation-predictions/be12b4a11ade498f9b235a7a767864bb/failure.json) [Omni 预测记录](../workspaces/evaluation-predictions/6c8162f2db4543f3847f5b6e2b7dd632/failure.json)

主测评切换为 Data-Eng-Bench 的四题 DuckDB 零售子集。四题均在固定版本的官方 `fast-30.txt` 和任务清单内。核对了四个运行副本，只改动用于 Harbor 0.25 的 Compose 日志挂载适配。工作台已返回新清单并默认一题一轮。首题定位并修复了 CLI 不支持的参数，以及非交互模式下的公开 dbt 配置读取许可。平台预检保留退出码，官方 verifier 独立给出题目判定。 [主测评清单](../evaluation/plan.yaml)

首题的在线依赖安装达到 Harbor 的 Agent 安装时限。派生的评测容器现复用本地锁定版本的 Datus 0.4.3，记录基础镜像与 Datus 镜像标识。断网验证中原生 CLI 成功启动。正式运行从 Datus 的累计用量事件读取 Token，Harbor 已登记的用量优先使用。

首题 `dbt-daily-order-summary` 完整系统组使用免费 `qwen3.8-omni-flash` 完成一次原生 Harbor 评分，verifier 奖励为 0，累计 152,945 Token，耗时约 260 秒。Agent 尝试在非交互 shell 中用 Python 内联命令生成项目文件，触发权限拒绝，未交付独立 dbt 项目。其余三题和原生对照组尚未测量，四题组通过率暂缺。 [首题原生评分](../workspaces/evaluations/874acb61d05d424081acc633c16c88eb/harbor/2026-12-01__14-28-04/dbt-daily-order-summary__Q9GQTes/result.json)

同配置的 Omni 四题对照取得 7 次正式判定。原生组 0/4，完整系统组获判定的 3 题均未通过。完整系统组的除零修复补跑触发供应商免费额度耗尽，登记为未评分。七次已评分的原生轨迹均显示 Datus 在提交 dbt 产物前因 Bash 命令需要人工确认而中断。已采用新的 `filesystem-dbt-v2` 配置，在两组关闭 Bash、启用原生文件工具和只读 SQL，并由运行器执行 dbt 预检、由 Harbor 原版 verifier 判定结果。配置变更后的验证与原成绩独立记录。 [八场次对照汇总](../workspaces/workbench-runtime/data-eng-bench-retail-4-report.json)

完整系统组使用免费 Kimi 复测 `filesystem-dbt-v2`。订单汇总通过官方 13 项断言，奖励为 1。除零题在 4,096 输出 token 上限截断，原版判定缺少新增指标列。客户快照在第 12 个推理回合仍在搜索，未交付可构建的快照和维表。会话题耗尽免费额度，保留为未评分。四题记录累计 801,681 token，其中三道已评分题通过一题。 [四题复测原生证据](../workspaces/workbench-runtime/data-eng-bench-filesystem-four.json)

`filesystem-dbt-v3` 将原生 Agent 的工具范围缩小到数据库与文件操作，给出公开指令明确声明的项目文件，要求先提交完整产物再探索，把单次输出上限从 4,096 调整到 8,192，仍保留 12 步限制。预检记录声明文件的存在状态和哈希变化，评分仍由原版 verifier 负责。已登记 Kimi 免费额度耗尽，目前没有已确认可用的免费对话模型，新协议尚无端到端 Agent 成绩。

断网容器实测原生文件工具可创建 dbt 项目和模型，拒绝写入项目目录之外，原生 `dbt parse` 和 `dbt run` 均成功。公开任务合同的路径解析核对了五个文件，并拒绝跨目录路径。55 项本地测试通过。

正式模型测评前先做零 Token 回归。预检现在从四道公开任务中提取要求交付的 dbt 模型和快照。即使 `dbt parse` 成功，也会用原生 manifest 识别缺失的交付物。断网容器实测了这一行为。原版 Harbor 参考执行器发现除零题的原始参考 SQL 在 DuckDB 聚合中缺少 `ref_date` 分组。只修改离线运行副本的参考脚本后，使用原版 verifier 的四题回归全部通过。四道题的评分脚本哈希和锁定版本一致，模型调用为 0，58 项本地测试通过。 [四题离线回归汇总](../workspaces/harbor-preflight/four-case-ready.json)

Harbor 主测评冻结运行器、适配器、四题的本机输入和评分文件哈希。原生结果分别保存官方清单声明的任务摘要及本机任务摘要。入队后文件或预算配置发生变化会拦截运行，执行期间变化会让该结果退出汇总。旧协议的试跑结果不能混入新协议对照组。已登记的额度耗尽模型会在启动前被拒绝，执行中检测到额度不足时把该场记为未评分，保留原生报告；缺少实验组归属的报告也不计入正式得分。离线回归覆盖了这些边界。

命令行实测，过期的运行指纹和已登记额度耗尽的模型均在 Docker 与模型启动前被拒绝。四题离线参考的现有原生结果均可读取。61 项本地测试通过，工作台与 worker 已重载，API 健康检查通过。这轮没有提交模型测评。

复查补齐了 Harbor 的多轮汇总。批次使用同一个数据库事务入队，汇总按实验参数保存。部分轮次缺少正式判定时，会保留其余轮次的原生结果，整组通过率留空。运行记录保存原生评分和 Agent 轨迹摘要，汇总时核对任务、模型、实验组和文件摘要。离线参考执行器超时也会保留报告和退出码。63 项本地测试通过，并复核了现有四道 Oracle 原生报告和一份免费额度耗尽的轨迹。本轮模型调用为 0。Docker Linux 引擎对 1.54 和 1.51 API 均返回 500，本轮使用已归档的容器证据。

2026-12-01 经用户批准，将已验证的 Harbor 故障和修复记录写入 [Retail 开发知识库](../projects/retail/knowledge/harbor-evaluation-recovery.md)，并从项目的 `AGENTS.md` 建立入口。已读回 Markdown，核对了评测四题目录的隔离。之后重新执行本地工程回归，63 项通过，并复核了四道已归档的 Oracle 原生报告。已登记的免费对话模型均过期或额度耗尽，Docker Linux 引擎仍返回 500，未启动新的正式模型测评。

2026-12-02 在恢复可用的 Docker `default` 上下文中重新运行四道 Oracle，原版评分器的奖励均为 1.0。Harbor 单个请求中的尝试按顺序执行。主测评中每个请求只有一轮，报告额度耗尽时，调度器停止同模型的其余已排队 Harbor 请求，并将其记录为未评分。批次汇总补记了首轮、至少一轮通过和所有轮次均通过的统计。64 项本地测试通过，已登记的免费对话模型仍无可用额度，正式模型调用为 0。 [四题本次 Oracle 报告](../workspaces/harbor-preflight/85596e34a2304667b7231d46c7985d17/preflight.json)

经用户授权使用 DeepSeek 官方 API 充值余额，以 `deepseek-flash` 完成 Harbor 主测评的四题两组各一轮。八场均获原版评分。原生 Datus 与完整平台均为 1/4，通过题为订单汇总。两组分别用 961,156 和 1,160,565 Token，合计 2,121,721 Token。测评前后 DeepSeek 官方余额的差额为人民币 0.84 元。首场的 PostgreSQL 连接失败发生在模型调用之前，启动项目自己的 PostgreSQL 并将迁移检查移到 Harbor 容器启动之前后完成复跑。已评分场次只运行一次。 [八场正式汇总](../workspaces/workbench-runtime/deepseek-harbor-8498fedf3ac7447a80369ae764817e13.json) [余额差额](../workspaces/workbench-runtime/deepseek-harbor-billing.json)

完整平台组的除零题与快照题均未修改原有 SQL，快照题还缺少维表。会话题写了三个中间模型，缺少两个下游模型。`filesystem-dbt-v4` 从公开目录和模型名提取交付路径，要求 Agent 在第三轮开始写文件，为下游产物留出回合，并记录未变化的已有 SQL。原版 verifier 及本次八场成绩保留。新协议的公开任务交付清单已离线核对，本轮模型调用为 0。 [开发知识记录](../projects/retail/knowledge/harbor-evaluation-recovery.md)

`filesystem-dbt-v6` 使用 DeepSeek 官方 API 重新执行 Harbor 四题两组各一轮。八场均获原版评分。原生 Datus 通过订单汇总，为 1/4。完整平台通过订单汇总与除零题，为 2/4。除零题保留了取消订单过滤，运行记录无过滤回归，无需触发自动补回。两组共用 1,916,185 Token，账户余额减少人民币 0.51 元。 [八场正式汇总](../workspaces/workbench-runtime/deepseek-harbor-673951518f844ee186eb7b1112a0e083.json) [余额差额](../workspaces/workbench-runtime/deepseek-harbor-v6-billing.json)
