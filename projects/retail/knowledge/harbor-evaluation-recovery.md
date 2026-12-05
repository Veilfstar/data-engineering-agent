# Harbor 测评故障与修复

适用范围为 Retail 开发工作区及使用同一 Harbor 运行器的测评维护。Datus 版本为 `0.4.3`，源提交为 `af5774974a20aba72350a9eee4376652bb020946`。Data-Eng-Bench 固定提交为 `74d4bcd4192e1959754f683841f9f602b8bc86e1`。下列记录覆盖 `filesystem-dbt-v3` 至 `filesystem-dbt-v12`。

## 已验证的症状、原因与处置

| 症状 | 原因 | 处置及复核 |
| --- | --- | --- |
| 多轮任务的汇总只出现第一轮 | 聚合只读取首条轮次记录 | 逐轮保留结果和未评分占位。用一轮有分、一轮缺失的离线场景核对分母与整组通过率。 |
| 部分轮次未评分，运行仍可能显示完成 | 原条件只在所有轮次都未完成时将运行标记为失败 | Harbor 任一轮缺少正式判定时，运行标记为失败，同时保存其余已评分轮次。免费额度耗尽保留为未评分。 |
| 原生评分文件后续被修改、损坏或缺失 | 汇总曾直接重读文件，缺少运行时摘要及实验参数校验 | 保存评分文件和轨迹的 SHA-256。核对任务、轮次、实验组与模型。用改写奖励值及损坏 JSON 的离线测试复验，二者均退出计分。 |
| 批次只提交部分请求，或同名汇总覆盖其他配置 | 请求各自提交事务，汇总文件只按标签命名 | 使用同一数据库事务入队，按完整实验参数保存报告。 |
| 离线参考执行超时后丢失预检报告 | 子进程超时异常越过结果写入 | 保存预检报告与退出码 124，缺少正式判定的题保留为未评分。 |
| 一场耗尽免费额度，其余同模型排队任务仍启动 | 队列只结束当前请求，未处理已经入队的后续请求 | 在结束该请求的事务内终止同模型的已排队 Harbor 请求，保留未评分原因。此修复由 2026-12-02 的离线队列回归覆盖。 |
| Harbor 完整平台组在调用模型前出现 PostgreSQL 连接超时 | 项目元数据库未启动，完整平台组需要它创建隔离调度 schema | 启动项目自己的 PostgreSQL 并确认健康，将迁移和数据库连接检查提前到 Harbor 启动前。2026-12-02 重试后取得原生评分，同一批次八场全部完成。 |
| `dbt parse` 成功，但 Agent 遗漏修改或未交付下游模型 | 解析成功只证明已有项目能够解析。公开指令只给目录和模型名时，旧文件清单也会漏项 | `filesystem-dbt-v4` 从公开任务补齐交付清单，要求第三轮开始保存文件，预检列出保持原样的旧 SQL，并用 manifest 检查缺失模型。文件清单已通过离线回归，模型交付仍待正式复验。 |
| 除零题成功构建，但客户数为 390，官方预期为 382 | 重写 SQL 时删除了原始源订单过滤。多出的 8 位客户只有已取消订单 | `filesystem-dbt-v5` 从公开起始 SQL 提取直接作用在同一 dbt 源上的简单过滤。在生成前提醒保留这些条件，产物预检中记录漏掉的条件。用原失败轨迹和同一只读快照复验，恢复原过滤后结果为 382 行。 |

复查覆盖了相同来源的多条读取路径。一条分支保留过滤时，其他未过滤的分支仍会触发诊断。无法解析的候选 SQL 单独记录为未检查。回归验证覆盖括号、别名、OR、UNION 和 JOIN。实际 Agent 的新一轮交付仍待验证。

`filesystem-dbt-v6` 的完整平台组可在限定条件下自动恢复公开起始 SQL 的单一源排除条件。仅处理题面指向下游过滤、候选只有一个直接源引用且源过滤形态可安全匹配的情况。写回前核对文件哈希，记录恢复的条件和前后哈希。使用上次真实失败 SQL 回放，自动修复后的结果通过原版评分器，奖励为 1.0。评分脚本哈希与固定上游一致。离线回放消耗 0 Token。

`filesystem-dbt-v7` 在两个实验组中执行已声明模型和快照的 `dbt build`，记录构建日志和退出码。客户快照题重放原有 SQL 后，原版评分器通过 20 项检查。会话质量题重放时，构建报告 `stg_digital__wishlists` 不存在。完整平台组先核对公开 dbt 源声明及 DuckDB 中的 `wishlist_id`、`customer_id`，再提示使用 `source('digital', 'WISHLISTS')`。候选文件仍误用该不存在的引用时，运行器本地修正并记录哈希。离线重放修正后的真实 SQL，通过原版 69 项检查。付费批次遇到首个运行失败或正式未通过即停止，续跑保留已经通过的场次。

端到端复查把四题历史 Agent 产物交给实际 v7 完整平台适配器。除零的源过滤补回、会话题的来源修复和 dbt 构建均由适配器执行，四题原版评分均为 1.0。68 项工程测试通过，其中包含付费批次遇到首次正式未通过即停止的回归。模型调用为 0。 [回放汇总](../../../workspaces/harbor-preflight/v7-runtime-replay-summary.json)

v7 正式批次的两场订单汇总均通过。第三场原生除零继续漏掉取消订单过滤，评分时 dbt Hub 还发生 TLS 中断，随后五场未启动。v8 使用固定镜像内已安装的锁定依赖，提前完成本地 `dbt deps` 检查。无网络容器连续执行两次均成功，完整平台组的历史除零 SQL 通过原版评分器。后续付费续测使用 `--remaining-from` 跳过验明已通过的场次，只报告本轮实际运行的子集。

v9 将公开起始 SQL 的源排除检查和限定条件下的自动恢复设为共同运行器适配，两组均应用。用 v7 原生组正式失败的 SQL 通过实际 v9 原生适配器回放，本地依赖检查和构建均退出 0，自动补回取消订单过滤，未修改的原版评分器给出 1.0。修复前后的 SQL 哈希保留在报告中。68 项本地测试通过，模型调用为 0。 [原生组离线回放](../../../workspaces/harbor-preflight/v9-native-replay-df48051e2ffa/preflight.json)

v10 在模型调用前为两组验证并提供客户快照源字段，复用公开起始快照，告知先交付快照与维表。会话题的已验证目录引用也提供给两组。最新原生快照的历史轨迹没有成功写出任何 SQL，离线保留为未通过。为独立验证运行器，使用原生组更早一次确实写出两份文件的轨迹重放。其余五场也用各自组的历史文件在实际 v10 运行器重放，六场构建均成功并获原版奖励 1.0。此汇总记录了每场重放的原始运行 ID，模型调用为 0。 [剩余六场离线汇总](../../../workspaces/harbor-preflight/v10-remaining-replay-summary.json)

再次复查六场重放文件，全部与历史轨迹中确认成功的文件写入一致。原生会话题另有两次参数错误而未执行的写入调用，未出现在重放产物中。两组的 `test.sh` 和 `test_outputs.py` 哈希均与固定上游一致。用最新一次未写出 SQL 的原生快照在实际 v10 运行器重放，预检确认维表缺失和快照未修改，原版奖励为 0.0。25 项 Harbor 定向回归通过，模型调用为 0。 [空产物回放](../../../workspaces/harbor-preflight/v9-remaining-native-0da1dd9cdd69/preflight.json)

v10 的续测跳过两场已通过的订单汇总。原生组除零正式通过。完整平台组除零的依赖与构建均成功，但 Datus 轨迹在任何文件写入之前报告模型输出达到单次 Token 上限。目标 SQL 哈希保持原样，原版评分器奖励为 0，批次停止。其余四场未启动。两场轨迹共记录 355,534 Token，DeepSeek 账户余额较启动前减少人民币 0.12 元。 [正式续测报告](../../../workspaces/workbench-runtime/deepseek-harbor-765d993f1eea46eda12a7f13fa9829d3.json)

v11 的 DeepSeek 请求显式发送 `thinking.type=disabled`，单次输出上限维持 8,192。现有文件按短块调用原生 `edit_file`，新长文件先保存可构建版本再分块补齐。截断独立记录为 `AGENT_OUTPUT_TOKEN_LIMIT`，正式评分照常保留，付费批次在未通过时停止。已在断网容器里截获实际 Datus 普通与流式 HTTP 请求并核对参数，也用 v10 真实失败轨迹验证了错误归类。68 项本地测试通过，模型调用为 0。续测清单验证会跳过三场已通过场次。

v12 的 DeepSeek 场次遇到原生输出截断时复用同一会话和工作区，最多续接一次，最多增加四个模型回合。初始与续接的已记录用量分段统计。完整批次模式 `--finish-batch` 遇到有正式判定的 0 分仍继续，遇到运行故障或缺少官方判定依然停下来检查。断网验证了真实 Datus CLI 会复用已保存的任务上下文。实际 Harbor 运行器的模拟截断回放验证了同一会话的补交和原版评分，奖励 1.0，模型调用为 0。 [模拟截断回放](../../../workspaces/harbor-preflight/v12-continuation-replay-6c094722d94f/preflight.json)

v12 DeepSeek 正式续测跳过已通过的三场，一次完成剩余五场，五场均获原版评分，未触发截断续接。原生组客户快照和完整平台组会话题通过。完整平台除零额外过滤空订单日期，在同一快照复现客户数从 382 降到 152。完整平台快照直接读取 `source('customer', 'CUSTOMERS')`，快照为 1,035 位客户，原题要求的 `stg_customers` 为 45 位。原生会话题遗漏 `visitor_product_affinity`。本轮共记录 903,557 Token，官方账户余额减少 0.12 元。 [正式评测报告](../../../workspaces/workbench-runtime/deepseek-harbor-264fe25d956a463a9437fe01113aa090.json)

v13 修复完整平台组的两份实际失败产物。除零题仅还原源客户口径，保留后续日期计算，静态检查只解析 DuckDB 的 Jinja 分支。快照使用公开题面指定的 `stg_customers`，确认该源不含时间戳后改用 dbt 的 `check` 策略。两份产物都通过真实运行器构建，未修改的评分器各给出 1.0。70 项工程测试通过，模型调用为 0。付费续测入口仅选择完整平台组，保留已通过的订单汇总与会话质量。 [除零回放](../../../workspaces/harbor-preflight/v13-failing-artifacts-replay-4e74c3df1733/preflight.json)

Fast-30 规模的自定义分层评测固定为 30 题，计入四道已通过题，按官方类别补抽 26 道。每次只运行一题，续测仅跳过已通过场次。商品销售速度题初次正式评分 0.0，60 项检查通过 59 项，唯一失败是单月商品的首末月销量没有按题面置空。v14 修复公开空值契约，并在离线回放和同题正式复测中均获得 1.0。第二题未启动。 [固定题单](../../../evaluation/harbor-sample-fast30-scale.json) [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-bb5fddc04e83400b983a8cbfe86cdb5f.json)

库存周转分析首轮奖励 0.0，消耗 263,239 Token。Agent 用完 12 轮去列举、筛查源表，任务目录和模型都未写出，官方评分器在初始化阶段报告 10 个错误。v16 从公开题面识别独立项目和五张指定源表，在模型调用前初始化 DuckDB 项目、核对源字段，并要求先写声明路径的模型。若主运行结束后仍缺 SQL，同一会话最多补交一次。断网容器以五张真实 staging 表完成 `analytics` 模型构建，72 项本地工程测试通过。 [首轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-4d82c1fb36d24b61adcff494dd778d0d.json) [离线验证入口](../../../workspaces/harbor_inventory_scaffold_probe.py)

库存周转分析第二轮保存了目标 SQL，正式评分仍为 0.0，消耗 193,969 Token。独立项目用 `ref` 引用参考项目的模型，导致 dbt 解析失败。v17 用已核实的外部源声明绑定直接引用，复用镜像内的锁定依赖，并在 Harbor 评分前实际构建独立模型。复核第二轮 SQL 还发现库存应使用 `variant_id` 关联商品变体，同时为零的销量和当前库存应优先执行零销量空值规则。用修正后的真实 SQL 断网回放，原版评分器通过 10 项检查，模型调用为 0。本地工程测试 74 项通过。 [第二轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-ddd8b77dab724fcca023fa1d83d54b78.json)

库存周转分析第三轮已构建 `analytics.rpt_inventory_turnover_analysis`，通过 9 项检查，销量对账一项未通过，正式奖励为 0.0，消耗 107,960 Token。原因是把订单头的仓库用作库存周转归属。v18 在测评指令补充按商品变体所在的库存仓库汇总，订单头用于判断履约状态和时间。以第三轮已保存的 SQL 仅修改销量聚合的关联路径，断网回放通过原版 10 项检查，模型调用为 0。 [第三轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-bdf593a6b8bb4b54b5bfec42cfd02ce4.json)

库存周转分析第四轮重新生成了 SQL，消耗 203,899 Token。DuckDB 不支持候选 SQL 在外连接 `ON` 中使用的标量子查询，正式奖励为 0.0。v19 在同一会话增加一次有界编译反馈。运行器保留首次 `dbt parse` 或 `dbt build` 的日志，在独立项目交付出现构建错误时把诊断返回给 Agent，编辑后重建。评分器仍使用固定上游版本。 [第四轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-b27bf59b43f34ecf9338e3dc87aae06f.json)

库存周转分析第五轮通过 9 项检查，销量对账一项未通过，奖励为 0.0，消耗 190,519 Token。实际候选以商品 ID 关联并提前去重库存仓库，样例销量为 3 件，评分器重新聚合原始库存记录为 6 件。v20 明确使用 `variant_id` 贯通订单行、商品变体和库存，并保留用于销量对账的库存记录。以第五轮确认成功的写入和编辑重建原始产物，修正关联及日期粒度后断网回放，通过原版 10 项检查。 [第五轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-c72fbcaa00b74ee49409a6247890bb05.json)

第六轮通过同一会话接收实际 dbt 构建错误并修正别名，构建成功，原版评分通过 9 项。销量对账仍失败，候选先聚合整单销量，再按库存变体关联，粒度与题面要求的订单行销量不一致。手工修正此轮 SQL，直接汇总订单行的 `quantity_ordered`，在库存关联后按 SKU 和仓库聚合。断网回放用原版评分器得到 10 项全通过，标记为人工修复结果。第六轮仍保留为正式奖励 0.0，六次 API 尝试合计 1,280,065 Token。 [第六轮正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-1189bb6b3fb047bc9992d21fc835b2ab.json) [人工修复回放证据](../../../workspaces/harbor-preflight/inventory-turnover-assisted-repair/result.json)

v21 将库存销量对账纳入独立项目构建后的本地验证。用题面来源独立重算订单行销量，按 SKU 和库存仓库比较全量结果，记录重复键、缺失销量键和销量差异。对账失败时复用现有的同会话修复回合，重建并再次对账，保留两次结果。断网回归重建第六轮真实 SQL，发现 200 个销量不符的 SKU 与仓库组合。修复版重建后三项计数均为 0。75 项工程测试通过，此轮调用模型次数为 0。 [断网对账日志](../../../workspaces/harbor-preflight/inventory-turnover-assisted-repair/sales-reconciliation-v21.log)

v22 用真实 Harbor 适配器回放时发现，DuckDB 已有的 `ANALYTICS` 和生成配置中的 `analytics` 会让 dbt 在第二次构建时拒绝匹配同名表。初始化现在沿用仓库中的实际 schema 名称。断网容器验证了完整链路：历史产物构建成功并查出 200 个销量差异，运行器在原会话接收修复产物，连续重建成功且差异变为 0，原版评分器 10 项全通过，模型调用为 0。 [端到端回放评分日志](../../../workspaces/harbor-preflight/inventory-recovery-5c0657ede907/harbor/2026-12-03__17-30-13/dbt-inventory-turnover-analysis__hiVWB5T/verifier/test-stdout.txt)

v22 第一次正式复测在续接阶段遇到 Docker API 500 和 PostgreSQL 超时，未获得原版评分，未能回收 Token 轨迹。项目 PostgreSQL 恢复健康后只重测库存周转题。DeepSeek 通过构建日志在同一会话修正 `fulfillment_date` 别名，原版评分器 10 项全过，正式奖励 1.0，消耗 314,169 Token。平台的全量附加核对仍记录 1 个缺失的销量键，已匹配组合有 0 个错误销量，重复键为 0。固定样本累计 6 题正式通过，其余 24 题未启动。 [正式成绩](../../../workspaces/workbench-runtime/deepseek-harbor-84ee31fa097042ce9c466b55dcc1d1c2.json) [无评分运行](../../../workspaces/workbench-runtime/deepseek-harbor-7ec92cede5d54187a679c1bdb1cbb28c.json)

客户 LTV 先核对公开目标 `dim_customers` 和上游订单、客户模型，再开始同题评测。v23 首轮没有保存模型修改，12 项检查通过，取消订单误计 97,182.90，正式奖励 0.0，消耗 284,215 Token。v24 在订单聚合前用上游 `is_cancelled` 排除取消订单，并检查命名修复目标是否实际改动。最小修复断网回放 13 项通过。正式复测记录修改已交付、构建成功、原版 13 项通过，奖励 1.0，消耗 145,555 Token。固定样本累计 7 题通过。 [断网评分](../../../workspaces/harbor-preflight/customer-ltv-v24-verifier.log) [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-5564d74d4d5547219ef2fcb799399225.json)

留存矩阵先在固定 DuckDB 核对 `customer.CUSTOMERS` 和 `orders.ORDERS` 的 dbt 声明、字段、渠道阈值及月份边界。1,035 个客户均有唯一键和注册时间，398 个渠道为空。有效订单中 481 笔早于注册月，312 笔晚于第 12 月。构建后独立核对输出的 30 列、渠道 cohort 人数、早期流失及五个累计窗口。首轮正式评分通过 23 项，早期流失在注册月前已有订单的边界上与评分器相差 1。第二轮通过早期流失，但累计窗口按订单行求和，22 项通过。分别用原产物断网修复回放，原版评分器均通过 24 项。 [首轮](../../../workspaces/workbench-runtime/deepseek-harbor-c1b0a941a01d48c396235eabadeab61f.json) [第二轮](../../../workspaces/workbench-runtime/deepseek-harbor-57b088abb8574da798d534d18bcc4bd6.json) [累计窗口回放](../../../workspaces/harbor-preflight/cohort-cumulative-v27.log)

留存矩阵 v27 第三轮正式得分 1.0，原版 24 项全通过，消耗 250,511 Token。适配器的输出列、cohort 人数、早期流失和累计留存复核均为 0 差异。固定样本累计 8 题正式通过，22 题未启动。 [正式结果](../../../workspaces/workbench-runtime/deepseek-harbor-0ce536cca30146ae8a81d346d02c6372.json)

客户账户流水题在断网固定数据中确认订单和付款合并为 3,691 笔，涉及 918 个客户、53 组同日并列、1,813 笔有分以下精度。独立项目使用 `retail_dw_master` 和 `finance_analytics`，构建流水、账户汇总与风险三个节点。首轮 26 项通过，余额差异来自按四位金额累计后再显示到分。改用逐笔取分后，断网回放的全量余额差异从 1,141 降到 0。第二轮余额通过，但同类交易每笔都重开连续段，正式通过 25 项。v30 增加原始交易序列的全量连续段核对。改动后两个离线回放均通过原版 27 项。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-3fac049294944f8f9127a92f2cfd2984.json) [第二轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-5bf11387673846099b31fe8eb97913e8.json) [断网重放](../../../workspaces/harbor-preflight/running-balance-streak-v30.log)

客户账户流水 v30 第三轮正式得分 1.0，原版 27 项全通过，消耗 129,938 Token。断网重放检出旧产物的 2,459 笔连续交易差异，修复后归零。正式产物全量核对交易键、顺序、余额、连续交易、账户汇总及风险报表，差异均为 0。固定 30 题样本累计 9 题正式通过，21 题未启动。 [正式结果](../../../workspaces/workbench-runtime/deepseek-harbor-6ce0bb1ff192446fa78a738ec8a61f00.json)

客户生命周期旅程题在固定数据确认 2,000 个生命周期事件、994 个客户、331 个零日事件跨度和 410 个多活跃分群客户。v31 校验三个模型、一个宏、全局事件参考日、阶段顺序和评分范围。首轮提交齐全但引用了小写 dbt 表名，无法解析，消耗 297,546 Token。v32 从固定 YAML 核对来源名称，对错误大小写的字面引用按文件哈希保护修复。断网回放通过原版评分。正式复测原版奖励 1.0，阶段、客户键和分数核对均为 0 差异，消耗 205,858 Token。固定 30 题样本累计 10 题通过。 [断网回放](../../../workspaces/harbor-preflight/lifecycle-v32.log) [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-761d0411ea104395a0d8cfae59765ebb.json)

递延收入确认 v33 在断网固定数据核对 1,000 笔递延记录和 6,495 个日历月明细。754 笔直线摊销中，575 笔独立按月取分时有尾差，最大 0.05。按首末日都计入天数、最后月份对齐尾差的口径增加全量核对与闰日回归，80 项工程测试通过。首次正式 DeepSeek 测评原版 20 项全过，奖励 1.0，消耗 98,980 Token。月份键、天数、累计余额和总额核对均 0 差异。固定样本累计 11 题通过。 [正式结果](../../../workspaces/workbench-runtime/deepseek-harbor-e293e2ed6f7e48d581beb7357ad07f17.json)

仓库库存分析断网确认 2,321 条正库存、5 座匹配仓库、333 个同仓同变体重复组合。首轮输出通过加权成本核对，但有两个别名和评分契约不一致。第二轮别名正确，仍引入零库存仓库，并对变体聚合后的值取最大。v36 完整核对列名、仓库范围及逐行库存指标。两个断网回放均通过原版 24 项。第三轮正式奖励 1.0，24 项全过，消耗 128,152 Token，附加检查均为 0 差异。固定 30 题样本累计 12 题通过。 [离线回放](../../../workspaces/harbor-preflight/warehouse-inventory-v36.log) [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-1317825a8b71430bbb8e69a0c7e210e9.json)

支付方式分析 v37 先断网核对 1,973 笔付款、8 种支付方式和 1,309 个重复订单键。先排除 `C` 与 `CANCELLED` 状态行，再用存在条件保留 1,746 笔有效付款。直接连接会放大到 2,870 行。混合取消与有效状态的订单仍可凭有效记录进入统计，涉及 131 笔付款。加入交易计数、支付方式键、组内排名和可靠性对账，82 项工程测试通过。首次正式评测原版奖励 1.0，附加核对均为 0 差异，消耗 48,151 Token。固定样本累计 13 题通过。 [正式成绩](../../../workspaces/workbench-runtime/deepseek-harbor-5c8ae9593b314b079ec79f781549926c.json)

人力分析题断网核查了 11 张 HR 上游表、187 个员工键和固定日期基准，并确认工时、工资明细及薪酬各有 273、70、15 条孤儿记录。首轮六批交付 30 个模型，19 个构建成功，5 个绑定失败，6 个被跳过，原版 89/134，消耗 834,844 Token。断网修复九个模型的列绑定、别名和报表筛选，原版 134/134。v39 校验首轮轨迹哈希，加载首轮 Agent 交付的源文件，由 DeepSeek 定向修复九个模型后完整重建和评分。正式复测 30 个节点全部构建，134 项全过，奖励 1.0，消耗 242,914 Token。固定样本累计 14 题通过。 [断网回放](../../../workspaces/harbor-preflight/workforce-recovery/verifier.log) [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-45a084cb1609454e81ae0cc46bfc0cc5.json)

供应商评分卡先断网核对 39 家活跃供应商、151 张有效采购单、137 张有收货记录和 51 张符合成本分析条件的采购单。32 张合格采购单有多张发票。首轮 10 个模型全部构建，17/19 检查通过，缺失成本偏差在评分层需按 0% 代入，原始缺值保留。第二轮 18/19，金额汇总绕过合格采购单中间层。断网复核要求汇总层从同批合格采购单聚合两项金额。v42 正式复测 19 项全过，成本源额、成本分和综合分核对均为 0 差异，消耗 165,305 Token。固定样本累计 15 题通过。 [离线回放](../../../workspaces/harbor-preflight/supplier-cost-v42.log) [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-bc91459feb01414cbf3d57ed8486a08c.json)

促销提升分析先核对商品和品牌映射、有效兑换、日历日边界及 CSV 契约。首轮正式评分通过 14/16，消耗 174,883 Token。17 条同时含商品和品牌的映射应优先取显式商品，首轮同时展开品牌导致商品范围和历史日均基线偏高。第二轮实现了商品优先，但使用了 `main` 中日期类型不同的副本表，dbt 构建失败且未导出 CSV，原版 0/16，消耗 161,371 Token。v45 初始化独立项目时写入实际 `MARKETING`、`ORDERS`、`PRODUCT` 类型化源表声明，构建前校正已知别名。断网回放第二轮 SQL，目标商品差异归零，导出 41 行，原版 16 项全通过。85 项工程测试通过。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-c66bab1758a14c9eb21691a3f8f41aef.json) [第二轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-ee8773cd8c5e402b995586b052a30b75.json) [断网回放](../../../workspaces/harbor-preflight/promotion-binding-v45.log)

促销提升分析第三轮通过 15/16，消耗 131,097 Token。候选用订单行创建时间筛选历史销售，按订单头下单时间核算时有 22 处日均基线差异。v46 将该对账纳入构建后检查。断网回放只改日期字段后差异归零，原版 16 项通过。第四轮从已校验哈希的第三轮 Agent 轨迹恢复 SQL，由 DeepSeek 定向修改并重新构建导出，原版 16 项全过，奖励 1.0，商品范围和日均基线均为 0 差异。最终轮 120,827 Token，本题四轮合计 588,178 Token。固定样本累计 16 题正式通过，14 题未启动。 [第三轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-3392a343eff9442a9a2c6f802e183fb9.json) [日期断网回放](../../../workspaces/harbor-preflight/promotion-baseline-v46.log) [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-390549e6d46a432a91e1d2b7d113a8bf.json)

应收账款账龄题先在固定 DuckDB 验证本地依赖、连接和四个财务 staging 视图。2,000 张发票中 822 张没有核销记录，应保持完整发票粒度。7 月 4 日和 5 日均回退到 7 月 3 日，6 月 3 日到期的发票此时恰好逾期 30 天。首轮两次 dbt 构建成功，原版 3/4，消耗 193,160 Token。全量计算相差 822 行，左连接后 `payment_count` 留空。将这一列回填 0 并保留付款日期的空值，原版断网回放 4/4。v48 将空核销次数纳入构建后检查并复用已校验首轮产物进行定向修复。85 项工程测试通过。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-47e02123423b4087946a41877ea2f708.json) [断网回放](../../../workspaces/harbor-preflight/receivables-payment-count-v48.log)

应收账款账龄 v48 正式复测 4/4，奖励 1.0。DeepSeek 只修改核销计数的空值处理，构建后空计数为 0，原版评分器在两次源数据变更和重建后全量对账通过。复测消耗 26,252 Token，两轮合计 219,412 Token。固定样本累计 17 题正式通过，13 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-f890d88c4f4244d69e61ecd47ab6f90c.json)

网页会话分析使用经断网核对的 `main.WEB_SESSIONS`，含 5,029 个唯一会话和 2,530 个跳出会话，2,343 个会话短于 60 秒。固定数据的 5,029 位访客都只有一次访问，分群仅出现 One-Time，模型仍支持三档分群。v49 复用独立 dbt 项目初始化，配置 `web_analytics` 后连续两次构建探针成功。首次正式 DeepSeek 测评三个模型全部构建，原版 22/22（含重跑幂等性），奖励 1.0，消耗 79,868 Token。85 项工程测试通过。固定样本累计 18 题正式通过，12 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-c9a8b51dc08f4a75ac996473a9723e35.json)

客户下单间隔分析使用现有 `enterprise_db.ORDERS` 声明，实际绑定 `ORDERS.ORDERS`。离线复算 2024 年 334 笔合格订单、143 位客户、102 位单次购买客户和 6 笔零天间隔。收入排名和近期下单分数分别取整后复算出五档客户分群人数。v50 复用现有 dbt 项目与锁定依赖，验证三个模型交付路径及 DuckDB 目标 schema。首次正式评测三个模型全部构建，原版 63/63（含幂等性），奖励 1.0，消耗 254,418 Token。固定样本累计 19 题正式通过，11 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-ba4690840fa24473b3e0b5c1e3abe386.json)

优惠券成效题先在固定 DuckDB 确认四张 staging 视图以及生效的 `DBT_PROJECT_DIR_DUCKDB`。金额文本含美元符号和 USD 后缀，清洗后有 60 笔合格兑换、27 个促销和 15 笔首购兑换，10 个促销只有一次兑换。首轮消耗 484,108 Token，四份 SQL 已交付，成效主表因集中度子查询遗漏客户总数无法构建，原版 60 项未能执行。v52 回放仅修正主表三处：生成每个促销的客户总数、按兑换行汇总后再分前后半段、从客户集中度统计排除空客户键。断网回放原版 60 项全过，85 项工程测试通过。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-058c206370294871af1c419993ad8e76.json) [断网回放](../../../workspaces/harbor-preflight/coupon-v52.log)

优惠券成效 v52 正式复测复用首轮四份产物，DeepSeek 定向修改成效主表。原版奖励 1.0，复测 28,603 Token，两轮合计 512,711 Token。固定样本累计 20 题正式通过、10 题未启动。 [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-7d11cb2b4a1544c4affffdbab1f31f0f.json)

首购队列留存题使用现有 DuckDB 项目。离线核对 670 笔有效订单、224 位客户、24 个首购队列，300 个可观察的队列月份中 158 个发生购买。月 0 已纳入全部队列客户，累计去重人数等于队列大小。区分已观察零活动、未来不可观察月份及实际活跃月。v53 识别三张 `main` 表交付，85 项工程测试通过。首轮正式评分 45/45，奖励 1.0，消耗 261,543 Token。按用户要求通过后未复测。固定样本累计 21 题通过，9 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-025d1e2aad53482a80251b4c89773d4c.json)

邮件归因报表题先断网重建三张参考模型，确认关联视图缺少 `t2_event_value`，原始事件 staging 有 `event_value`，会话时间与转化标记均为文本。指定窗口有 5,006 个唯一会话、156 个转化会话，转换会话无可匹配的购买事件。v54 复用独立项目和现有 ANALYTICS schema，保留按运行时字段能力选择收入源的实现要求。首轮正式评分 10/10，奖励 1.0，消耗 155,919 Token。85 项工程测试通过。通过后未另行复核或重跑。固定样本累计 22 题通过，8 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-1145d2667d88492185accc9f07093ecf.json)

客户流失预警题先断网重建订单参考视图。最新订单时间为 2024-12-31 00:33:40，周一周期标签为 2024-12-30。157 位客户的有效源记录共 407 条，按客户和订单键去重后计 368 笔，订单金额按有效源行汇总为 601,230.15。v55 复用独立 dbt 工程和参考模型构建，核对风险计算以最新订单为基准。首次正式评分 4/4，奖励 1.0，消耗 34,615 Token。85 项工程测试通过。通过后未另行复核或重跑。固定样本累计 23 题通过，7 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-a83f0435a4344442ab0d8f50ce506559.json)

客户订单分层题在固定镜像确认实际客户源为 `CUSTOMER.CUSTOMERS`，订单源为 `ORDERS.ORDERS`。断网复算 1,695 笔有效订单和 355 个客户，VIP 57、Regular 51、New 247。有 33 个客户最后一单晚于参考日，参考日仅用于计算距末单天数。v56 复用独立 dbt 初始化并绑定实际源表，85 项工程测试通过。首轮正式评分 13/13，四个模型全部构建并通过原版幂等性检查，奖励 1.0，消耗 102,104 Token。通过后未另行复核或重跑。固定样本累计 24 题通过，6 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-463e0f957f914925b834323f42dbfd64.json)

RFM 客户分群题断网核对 1,711 笔有效订单、371 位客户、40 位 2024 年首购客户。37 笔 2025 年订单仍计入 RFM 全量，队列模块单独限制观察期。3 位客户同时满足递减和流失趋势，依题面列出顺序优先递减。首轮消耗 258,627 Token，三个模型构建成功，队列留存的排序列在连接后未限定表别名，原版评分因构建失败无法执行。v58 只将最终排序字段限定到 `k`，断网回放通过原版 57 项。85 项工程测试通过。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-6d6c21431a814f4f9fb351309976cf1f.json) [断网回放](../../../workspaces/harbor-preflight/rfm-order-binding-v58.log)

RFM v58 正式复测从校验哈希的首轮轨迹恢复四份 SQL，由 DeepSeek 定向修正队列留存的排序字段。原版 57/57，奖励 1.0。复测消耗 31,369 Token，两轮合计 289,996 Token。固定样本累计 25 题正式通过，5 题未启动。 [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-b21e0475ec904c9caf2455d65d27cbe0.json)

客户风险评分题先断网核对 `main.customers` 和 `main.orders`。参考日按 2024-12-01 当天结束处理，纳入 1,938 笔订单与全部 1,035 位客户。650 位无评分范围内订单，离线四档风险分布为低 990、中 37、高 4、严重 4。v59 复用独立项目，确认两个 staging 加一张 mart、独立风险加分项及左连接补零。85 项工程测试通过。首次正式评分 11/11，奖励 1.0，消耗 59,661 Token。通过后未另行复核或重跑。固定样本累计 26 题正式通过，4 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-a42c780b80c14e15ab25c68b0501f2f9.json)

会员积分分析题断网核对 3,059 笔交易和两个积分项目。兑换和过期均有正负混合，逐笔取绝对值后的总额为 128,084 和 23,720 分，比先求净额再取绝对值分别多 3,318 和 2,614 分。赚取含奖励合计 466,994 分，调整不入余额，剩余 315,190 分。v60 复用独立 dbt 工程并配置五个模型交付，85 项工程测试通过。首轮正式 11/11，五个模型成功构建，奖励 1.0，消耗 127,958 Token。通过后未另行复核或重跑。固定样本累计 27 题通过，3 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-6f31157c996d4107825c4f15897bf2c1.json)

采购三方匹配题在七张预建采购视图中断网核对 393 条已开票采购行，其中 164 条无收货、144 条关联多张发票、87 条有多张收货明细。171 条的最早发票日期早于首次收货。v61 复用现有项目与 staging，通过先分两侧汇总、按数量加权计算发票单价及明确阻断优先级降低差异。85 项工程测试通过。首轮原版正式评分 52/52，奖励 1.0，消耗 213,527 Token，通过后未另行复核或重跑。固定样本累计 28 题通过，2 题未启动。 [正式评分](../../../workspaces/workbench-runtime/deepseek-harbor-1ac0a9d2085b4540b082006eace6f6fa.json)

流失队列与客户终身价值题在固定源和预建 staging 核对 5,000 条销售事实、774 位客户、50 个首购月以及 1,632 个完整队列期间。610 位客户的全局最小订单号不在首购日，首购金额需按交易日期、订单号和销售键选同一条记录。首轮同会话修复客户维度误用的表别名后，五个模型中四个构建成功。留存模型仍引用了不存在的月份序列别名，原版评分 1/3，消耗 441,057 Token。v63 离线复用五份产物，只修留存模型的序列别名、月份偏移和首月留存，原版 3/3，85 项工程测试通过。 [首轮评分](../../../workspaces/workbench-runtime/deepseek-harbor-3edf701f585641c29cc3af40f881f645.json) [断网回放](../../../workspaces/harbor-preflight/churn-cohorts-v63.log)

流失队列 v63 从已校验轨迹恢复首轮五份 SQL，由 DeepSeek 定向修复队列留存一份文件。原版正式复测 3/3，奖励 1.0，消耗 34,015 Token，两轮合计 475,072 Token。通过后未另行复核或重跑。固定样本累计 29 题正式通过，1 题未启动。 [正式复测](../../../workspaces/workbench-runtime/deepseek-harbor-f92fc3571bbf4bedbb4196842257a101.json)

获客成本回收报表题在固定 DuckDB 验证 `main.stg_fact_marketing_spend` 有 1,000 行、994 个活动日以及 30 个跨渠道活动。每个活动的主渠道取累计花费最高者，日报先合并所有渠道，逐笔金额取分后汇总。v64 复用独立 dbt 项目与既有分析 schema，85 项工程测试通过。首轮正式评分 14/14，奖励 1.0，消耗 70,572 Token，通过后未另行复核或重跑。固定 30 题样本全部正式通过，覆盖分析 19 题、开发与修复 5 题、数据工程 4 题、维度建模与快照 2 题。该累计成绩包含失败后修复并正式复测的题目。 [最终样本结果](../../../workspaces/workbench-runtime/deepseek-harbor-f24cb796ceb04c5dbe12b71f630a1a7c.json)

## 审核与证据

- 2026-12-01 按用户指示写回开发知识库。工程回归共 63 项通过。Docker Linux 引擎返回 500 时使用已归档的容器证据，Docker 故障根因仍待诊断。
- 变更及原始证据索引见 [项目验证记录](../../../docs/verification.md)。离线回归入口为 `tests/test_harbor_contract.py` 和 `tests/test_evaluation_records.py`。
- 这条记录可用于维护运行器与归类失败。正式模型测评使用隔离的任务目录和 Datus home，保持本条开发经验与测评输入分离。
