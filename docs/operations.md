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

### 业务归因分析

在工作台选择「业务归因」，选定指标、基期和对比期，先查看指标变化，再展开分组贡献。招聘支持需求记录数，零售支持订单数和美元订单总额。月份以数据源中的创建日期或下单日期为准。

每组贡献等于对比期指标减去基期指标。各组贡献相加等于总变化。没有基期数值时不计算变化率，总变化为零时不计算净变化占比。分组贡献用于描述变化构成，无法单独证明因果关系。

### 通用建模与修复经验

将本地 DuckDB 文件放在 `workspaces/contract-datasets/` 后，登录工作台并打开「通用建模」。从列表选择数据集，展开「查看源表和字段」，填写任务契约，按需提供候选 SQL。命令行可直接指定其他目录的数据库。以下示例定义车队检查记录的输出粒度。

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

```powershell
.venv/Scripts/python.exe -m platform_app.contract_runner run --database local.duckdb --contract contract.json --candidate draft.sql
```

多表任务通过 `joins` 声明右表、别名、关联类型和键。以下示例以机构和线路组成复合关联键，汇总每条线路的票数和票款。

```json
{
  "schema_name": "transit",
  "table": "tickets",
  "joins": [{
    "schema_name": "transit",
    "table": "routes",
    "alias": "route",
    "kind": "left",
    "keys": [{"left": "operator_id", "right": "operator_id"}, {"left": "route_id", "right": "id"}],
    "require_match": true
  }],
  "filters": [{"column": "fare", "op": "gte", "values": [5]}],
  "min_input_rows": 1,
  "min_rows": 1,
  "fields": {
    "route_name": {"source": "label", "relation": "route"},
    "tickets": {"aggregate": "count_rows"},
    "revenue": {"source": "fare", "aggregate": "sum"}
  },
  "group_by": ["route_name"],
  "grain": ["route_name"]
}
```

示例先选出金额不低于 5 的票据。筛选应用于主表，多项条件同时生效，匹配检查和聚合使用同一批主表记录。支持 `eq`、`ne`、`gt`、`gte`、`lt`、`lte`、`in`、`not_in`、`is_null`、`not_null`。字段类型由源表元数据核对。日期条件用 `YYYY-MM-DD`，布尔值用 JSON 的 true 或 false，空值条件省略 `values`。`min_input_rows` 校验主表筛选后的行数，`min_rows` 校验最终输出行数。

系统校验右表键唯一性，`require_match` 为 true 时，参与关联的左表记录必须匹配。关联支持左连接和内连接，输出校验覆盖行数、非空和粒度。统计支持行数、非空计数、去重计数、求和、均值、最小值和最大值。求和默认保持 SQL 的空值语义，需要将空结果或全部缺值的求和输出显示为零时，在该输出上显式设置 `zero_if_empty: true`。

省略候选 SQL 时直接从契约生成 SQL。提供候选 SQL 时，系统对照声明的映射、关联、筛选和聚合，重新生成并在只读源库中复验。复验通过后，各类偏差在同一事务内登记到修复经验库。工作台「修复经验」支持批准和拒绝，批准后的直接投影经验可进入现有建模 Worker 的提示，关系型经验记录已批准规则在新任务中的匹配次数。经验库存储规则和证据摘要。

校验通过后可在页面查看最多 20 行预览，命令行可加 `--preview 20`。有输出粒度或分组时按这些字段排序。预览最多显示每个单元格的前 256 个字符，数值以文本呈现以保留精度。预览结果不计入知识库证据。

#### 条件聚合与指标校验

主表 `filters` 决定所有指标共享的输入。单个聚合字段的 `conditions` 只限制该指标的统计范围，可用 `relation` 引用已经声明的关联表。每组中的总量、子集数和其他指标可以一次生成。

```json
{
  "schema_name": "main",
  "table": "parcels",
  "group_by": ["hub"],
  "fields": {
    "hub": {"source": "hub"},
    "total": {"aggregate": "count_rows"},
    "completed": {
      "aggregate": "count_rows",
      "conditions": [{"column": "state", "op": "eq", "values": ["delivered"]}]
    }
  },
  "metric_checks": {
    "subset_of_all": {"left": "completed", "op": "lte", "right": "total"}
  }
}
```

`metric_checks` 对每个输出行比较两个数值聚合输出，并返回每条规则的违规行数。任一侧为空默认视为违规，显式设置 `allow_null: true` 可跳过该行的比较。复验失败会阻断预览和经验登记。候选 SQL 的条件聚合偏差会标出受影响的指标，同一组 AND 条件换序不会被当作修复。

#### 比率指标

在 `ratios` 中引用同一个输出分组的两个数值聚合字段。系统先完成分组聚合，再计算比率。下面的配置以剧场分组的总售票数除以总座位数。

```json
{
  "ratios": {
    "occupancy": {
      "numerator": "sold",
      "denominator": "capacity",
      "unit": "percent",
      "zero_denominator": "fail"
    }
  }
}
```

`unit` 支持 `fraction` 和 `percent`。必须明确指定 `zero_denominator`。选择 `null` 时零分母返回空值，选择 `zero` 且分子有值时返回零，选择 `fail` 时阻断验证。分子或分母缺失会计入报告并保留空值，非有限输入或结果会阻断验证。比率可加入 `metric_checks` 和 `not_null`。候选 SQL 的比率公式和基础聚合分别诊断，复验报告列出受影响的比率指标。

#### 跨期比较

在 `periods` 中指定主表的日期列、基期、对比期和要比较的基础聚合指标。日期按半开区间处理，开始日包含，截止日从午夜起排除。两个窗口可以相邻或留有间隔，基期必须先于对比期。支持 `DATE` 和无时区时间戳。

```json
{
  "periods": {
    "column": "taken_at",
    "baseline": {"start": "2024-02-01", "end": "2024-03-01"},
    "comparison": {"start": "2024-03-01", "end": "2024-04-01"},
    "metrics": ["reading_sum"],
    "require_both": true
  }
}
```

共同筛选、关联检查和普通聚合都使用两个窗口的记录。每个比较指标沿用自己的统计条件，输出 `_baseline`、`_comparison` 和 `_delta`，差值为对比期减基期。结果还列出各期的关联后行数。默认要求每个输出分组两期都有数据。允许缺期时，对应的期间指标和差值为空，即使该指标设置了空和转零。工作台同时显示关联前各期记录数和关联后缺期的分组数。

#### 时态关联

需要把事件绑定到当时生效的历史版本时，在关联项上增加 `validity`。事件时间来自该项的 `left_alias`（默认是 `base`），起止时间来自右表。在同一个业务键内，事件时间从有效期起点开始匹配，到终点前结束。右表终点为空表示尚未结束。

```json
{
  "schema_name": "main",
  "table": "rules",
  "alias": "rule",
  "kind": "left",
  "keys": [{"left": "district", "right": "district"}, {"left": "meter", "right": "meter"}],
  "validity": {"event_time": "sampled", "valid_from": "starts", "valid_to": "ends"},
  "require_match": true
}
```

三个时间字段必须是相同的日期或时间戳类型，可全部使用带时区时间戳。系统先校验整张右表，拒绝空业务键、无效边界或同键区间重叠。首尾相接的版本允许存在，事件恰好落在边界时使用新版本。查询再区分缺失或非有限的事件时间与没有有效历史版本的事件。两者均计入未匹配，是否阻断按 `require_match` 执行。工作台显示关联名称和各类失败计数。

候选 SQL 缺少历史有效期条件、写错区间边界或改变时态关联的位置时，系统会指明受影响的关联，并按契约重建和复验。时态关联任务在知识库中有独立的审核场景。

#### 执行前预检

通用建模页的「预检输入与候选 SQL」先核对源表、字段类型、输入行数及关联或对账键约束。若提供候选 SQL，预检会列出结构偏差、影响范围和对应的已审核经验。预检读取源数据以检查输入，但不执行候选 SQL 或最终输出查询，也不登记学习证据。输入通过表示可以进入下一步，最终结果仍需要执行并验证。

预检通过会返回 `input_revision`，工作台会在随后的执行中携带它。复用预检时，平台检查契约、候选 SQL、左右数据库文件及其 WAL 的文件元数据。发现变化时提示重新预检，并阻止过期结果写入知识库。命令行可通过 `--input-revision` 携带该值。检查使用文件元数据，无需对数据库做全量内容哈希。直接执行仍然可用。

```powershell
.venv/Scripts/python.exe -m platform_app.contract_runner run --database left.duckdb --contract contract.json --candidate draft.sql --preflight
```

#### 双边明细对账

在「通用建模」选择包含待核对表的 DuckDB 文件。跨文件对账时，再选择已登记的右侧文件。两个文件均以只读方式打开。在契约中声明双方来源、业务键和比较字段。左侧和右侧都可以设置自己的 `filters` 和 `min_rows`，筛选之后才进行键校验。

```json
{
  "task": "reconciliation",
  "left": {"schema_name": "main", "table": "ground_packets"},
  "right": {"schema_name": "main", "table": "archive_packets"},
  "keys": [{"left": "craft", "right": "vehicle"}, {"left": "packet", "right": "packet"}],
  "comparisons": {
    "bytes": {"left": "bytes", "right": "bytes"},
    "reading": {"left": "transmitted", "right": "stored", "tolerance": "0.01"},
    "state": {"left": "state", "right": "state", "require_values": true}
  },
  "max_left_only": 0,
  "max_right_only": 0,
  "max_mismatched": 0,
  "group_gate": {"key_positions": [1], "max_mismatched": 0}
}
```

任一侧出现空键、重复键或行数低于要求时会停止对账。双边匹配保留仅左侧、仅右侧、字段不同和字段一致的记录。精确模式要求字段类型相同，默认视两个空值为相等，有 `require_values` 时缺值即为差异。数值容差是包含边界的绝对差。整数与定点小数使用最多 37 位的公共定点类型，并保留字段的小数位。浮点比较要求两侧字段均为浮点类型。容差检查中非有限或无法用公共类型表示的数值单列为无效值，始终阻断通过。

可选的 `group_gate` 用从 1 开始的键位置指定分组。每个分组分别检查 `max_left_only`、`max_right_only` 和 `max_mismatched`，未填写的阈值默认为零。全局和分组阈值都必须通过。报告给出超限分组总数和最多 20 个示例。

跨文件 SQL 使用只读目录别名 `source_left` 和 `source_right`。从工作台执行时由平台建立这两个别名。命令行运行可添加 `--right-database right.duckdb`，运行前的经验查询可添加 `guidance --cross-file`。跨文件经验与单文件经验独立审核，来源摘要按左右文件路径及其角色计算。

各类差异默认允许零行。即使差异在配置的阈值内，汇总与预览仍展示实际分类。在超出阈值时，也可以预览差异并核查左右值。候选 SQL 的来源范围、双边匹配、字段比较和结果分类分别诊断，按契约重新生成后再验证。通过全部对账规则的修复才会写入独立的对账知识场景。字段比较的修复还要求每个受影响字段至少有一对双方都有效且非空的样本。现有 `run`、`guidance` 和 `evidence` 命令也支持此类契约。

#### 按任务场景审核修复经验

「修复经验」按直接投影、筛选投影、关联投影、全量聚合、分组聚合、条件聚合、比率指标、跨期比较、时态关联和双边对账统计验证与匹配。可以设置规则的默认决定，也可以对一个已有复验证据的场景单独批准、拒绝或恢复继承。场景决定优先生效，历史中显示最近的决定和时间。已有规则继续保留默认决定和计数。

通用建模页的「查看适用修复经验」在执行 SQL 前按当前契约显示已有同场景复验证据、已获批准且仍符合当前功能的规则。这一步读取契约和本机知识库，无需扫描业务数据。

来源覆盖按数据库文件规范路径的摘要统计，同一路径的复验可以累积新证据，但只计作一个来源。同一来源重复获得相同校验结果会标记为证据已记录。即使两个文件产生相同的校验摘要，也可以分别记录各自的验证及批准后匹配情况。来源计数从启用该记录后的复验开始统计，文件副本也会计为一个来源，因此这项计数用于衡量使用覆盖。

可按规则与场景查看最近的来源摘要、证据摘要、首次复验时间和当时是否匹配已批准的规则。页面显示最近 10 条。证据明细使用摘要，数据库路径、原始 SQL 与查询结果保留在各自的运行环境中。

```powershell
.venv/Scripts/python.exe -m platform_app.contract_runner review AGGREGATION_CONTRACT approve --scope conditional_aggregate
.venv/Scripts/python.exe -m platform_app.contract_runner guidance --contract contract.json
.venv/Scripts/python.exe -m platform_app.contract_runner evidence TEMPORAL_JOIN_CONTRACT --scope temporal_join
```

浏览器打开 [本机数据助手](http://127.0.0.1:8010/) 进入迁移的原版 Web 界面。其组件、样式和资源位于 `ui-platform/apps/web/`，配套本地服务使用 8787。已有 Python 数据任务 API 使用 8011。

登录后，在原版界面侧栏打开「数据建模与对账」。可以选择本机已登记数据集，也可以上传自己的 DuckDB 文件，单文件上限 128 MB。选择表后可填入契约模板，再按实际业务指定字段、键与比较口径。预检和执行均可直接使用，无需模型配置。结果表支持筛选、列排序和导出当前预览为 CSV。上传文件保存在本机工作台的共享目录，适用于受信任用户共用的本地部署。

- **连接已有数据源。** 在工作区添加并测试连接，再从建模页选表。登记只读样本可验证契约和做局部分析。登记经行数核验的快照时，先在源系统独立确认同一权限范围内的表行数，再填入该值。系统沿用表白名单、行数上限和脱敏策略，多读一行以检查是否截断。实际行数一致时才保存快照和查询审计编号。默认 1,000 行查询上限下，可核验最多 999 行。遇到更大的表、超过 4 MB 的快照，或需要跨数据源同一时点的数据时，请先从源系统导出合适的完整 DuckDB 文件。
- **对账输入。** 选取数据集时可查看快照状态、来源和审计编号。登记时保存 DuckDB 文件的 SHA-256，严格对账前重新核对。两表对账模板默认拒绝样本、文件已变化的快照及缺少文件指纹的旧版已核验快照。旧版快照可从来源重新登记。行数核验检查记录条数，文件指纹用于检查登记后保存的内容是否变化。局部分析可按需设置 `reject_sample_snapshots: false`。工作台登记的远程快照属于当前账号，接口会返回列名转换映射。
- **会话与产物。** 可选择现有会话或新建会话执行，回到原版会话查看运行轨迹，并引用表格和文件继续提问。执行会保存校验文件、可用的 SQL 和结果表。对账会生成按差异类别计数的图表。勾选完整结果后，表格下载使用原版 CSV/XLSX 接口，最多 10,000 行、4 MB。对账的完整结果指所有差异行，超限时保留预览并提示。校验文件和 SQL 可沿用原版文件提升功能保存为工作区资产。
- **业务关系。** 在工作台的 MCP 设置添加 DataLink 服务后，可从建模页选择查询实体与字段、JOIN 路径或数据画像。图谱与只读探索使用配置的 HTTP API 或 MCP，探索请求开启凭据遮蔽。查询结果连同服务、问题和查询范围可随任务保存为语义证据。业务键和关联条件由用户在契约中确认。
- **业务归因分析。** 选定左侧数据集和表后，选择日期字段、分组维度、时间粒度和指标。工作台列出实际有记录的自然周、月或季度，每页最多 120 个期间，可加载更早期间。默认选中最近两个有记录的期间，可自行更改。周从周一开始，季度按自然年划分。可选期间展示日历起止日、表中最早和最晚的观测日期及记录数，便于评估首尾期间的覆盖。观测范围只描述数据日期。分组明细展示指标值、变化量和净贡献占比，空白分组单列，日期为空或无法转换的记录不进入汇总。净变化为零时不计算占比，分析上限为 1,000 个分组。
- **复用归因结果。** 在归因面板选「新建会话」或已有会话后点击「计算并保存归因」。对应会话会保存完整分组明细、变化量最大的分组图表及包含来源、口径和输入版本的 JSON，可打开会话引用产物继续分析。已保存的明细支持 CSV 和 XLSX。XLSX 将原始金额和分组编码保留为文本，避免电子表格自动舍入或改变编码。
- **加权比率。** 选择数值分子和分母后，按各期分子合计除以分母合计计算总体比率。总变化以百分点展示，按各组两期平均权重和平均比率分解为组内比率贡献与分组占比贡献。某组只有一期有分母时，其变化计入分组占比贡献。分子或分母为空的行按对排除，两期分母合计都须大于零，有效行须满足 `0 ≤ 分子 ≤ 分母`。CSV、XLSX 和会话产物使用同一口径。
- **范围筛选与下钻。** 最多添加四个不同字段的精确筛选，条件同时作用于基期、对比期和可选期间列表。范围值与分组使用同一套首尾空格和空值处理。结果中选择「下钻维度」，再点击目标分组的「下钻」，工作台会把该组加入筛选并保留原期间及指标，点击计算即可查看下一层。筛选范围下某一期没有记录时，可加总指标按零处理。加权比率仍要求两期均有正分母。会话和导出的明细会记录筛选条件。
- **查找筛选值。** 选择筛选字段后，工作台在当前业务范围内列出实际值。已选定两个期间时，候选项分别显示基期和对比期的源记录数；否则显示日期有效的记录总数。输入文字可按字面搜索，最多显示记录最多的 30 项；从列表选择会直接添加精确匹配条件。仍可手动输入精确值或匹配空白分组。
- **查看增减贡献。** 归因结果分别汇总上升和下降分组，并列出两侧的主要分组。抵消比例等于两侧贡献绝对值的较小值除以较大值，两侧均为零时留空。净变化为零时仍可查看同向占比，即一个分组占同方向贡献总量的份额。明细可按方向查看，CSV、XLSX 和会话保留全量结果。保存的图表对上升和下降各取最多 5 个分组。
- **核对数据覆盖。** 结果显示两期的观测日期范围、有记录的天数、有有效指标的天数、参与计算的记录数和指标缺值排除数。天数在同一期间跨分组去重，并应用本次归因的业务范围。日历天数用于对照实际观测频率。保存至会话时，分析口径 JSON 同时记录这份覆盖信息。

首次安装与构建在项目根目录执行以下命令。依赖版本使用迁移目录中的原锁文件。

```powershell
Push-Location ui-platform
npm.cmd ci --registry=https://registry.npmjs.org --ignore-scripts
npm.cmd rebuild duckdb --registry=https://registry.npmjs.org
npm.cmd run build
Pop-Location
```

分别执行 `./scripts/Start-WorkspaceUI.ps1 -Service api`、`./scripts/Start-WorkspaceUI.ps1 -Service web` 和 `./scripts/Start-WorkspaceUI.ps1 -Service data`，保持三个服务终端运行。首次启动会生成独立的本地账号配置。工作台使用邮箱和密码登录，开发期间可使用本机邮件验证方式。

终端端使用 `./scripts/Start-WorkspaceUI.ps1 -Service tui`，通过 8010 的原版接口使用同一套账号、会话和运行历史。

工作台提供 28 类连接配置。Web 数据任务页支持多会话、运行中排队追问、从历史消息或检查点分支、引用表格区域和报告片段、提升附件为工作区文件，以及通过 Trace DAG 回看工具、SQL 和产物。表格支持 CSV/XLSX 导出。Data Gateway 对通过它执行的查询应用只读校验、行数与超时策略、字段脱敏和审计。外部数据库及 DataLink 需配置可访问地址和相应凭据。

可以从 `ui-platform` 目录用 `npm run` 执行 `smoke:config-api`、`smoke:data-gateway`、`smoke:tui-auth-sharing`，并执行 `node scripts/smoke-copilotkit-run.mjs`，使用本机数据库、MCP 和模拟模型响应验证这些路径。远程数据库的实机联调由 `smoke:server-datasources` 读取已配置的测试连接。未配置时该脚本会跳过远程连接检查。

### 连接器实机验收

从项目根目录启动隔离联调库，端口只绑定到本机回环地址。基础组包含 PostgreSQL、MySQL 和 Redis，`--profile extra` 增加 ClickHouse 和 MongoDB，`--profile search` 增加 Elasticsearch 和 OpenSearch，`--profile warehouse` 增加 Trino 和 MariaDB。脚本只向这些隔离实例写入固定的合成测试数据。

```powershell
docker compose -f deploy/compose.connector-validation.yaml --profile extra --profile search --profile warehouse up -d --wait
Push-Location ui-platform
npm.cmd run smoke:server-datasources -- --local-fixtures --extra --search --warehouse --mariadb
Pop-Location
```

外部连接使用 `ODA_E2E_CONFIG` 指向本机私有 JSON 文件。文件为数组，每项填写 `type`、`settings`、`credentials`、只读探针 `sql`，并可填写 `table` 和 `maskFields` 以验证预览和脱敏。命令加 `--require-all` 时，任一连接器未配置、缺少预览表或验证失败都会以非零状态退出。`ODA_E2E_REPORT` 可指定验收报告路径。报告只记录连接器类型、通过的步骤和待验证项。

`--profile engines` 启动 Doris、TiDB 和 Presto。运行验收脚本时对应开启 `--doris --tidb --presto`。Doris 和 TiDB 验收使用只读测试账号和合成数据。生产连接应使用专用只读账号，特别是 TiDB 的只读事务选项无法提供数据库层的写入拦截。

`--starrocks`、`--spark` 和 `--access` 分别启用 StarRocks、Spark SQL 和 Access 验收。StarRocks 启动后由脚本通过管理账号建立测试表和专用只读账号。Spark 实例用以下命令初始化非默认库中的两行测试数据。

```powershell
docker compose -f deploy/compose.connector-validation.yaml up -d --wait spark starrocks
docker compose -f deploy/compose.connector-validation.yaml exec -T spark /opt/spark/bin/beeline -u 'jdbc:hive2://127.0.0.1:10000/default;auth=noSasl' -n connector_check -e "CREATE DATABASE IF NOT EXISTS connector_check; CREATE TABLE IF NOT EXISTS connector_check.connector_validation (id INT, private_note STRING) USING parquet; INSERT OVERWRITE TABLE connector_check.connector_validation VALUES (1,'fixture'),(2,'fixture');"
$env:ODA_E2E_ACCESS_FILE = & ./scripts/New-AccessConnectorFixture.ps1 -Path "ui-platform/storage/connector-access-$([guid]::NewGuid()).accdb"
Push-Location ui-platform
npm.cmd rebuild odbc
npm.cmd run smoke:server-datasources -- --starrocks --spark --access
Pop-Location
```

Access 样本生成需要 Windows 上与 Node 位数一致的 ACE 驱动。无 Access 环境时可以单独执行 `--starrocks --spark`。

SQL Server 可以使用已授权的测试环境，或使用只绑定本机的 Developer 镜像。接受该镜像许可后设置 `CONNECTOR_SQLSERVER_ACCEPT_EULA=Y`，再运行 `docker compose -f deploy/compose.connector-validation.yaml up -d --wait sqlserver`。从 `ui-platform` 目录运行 `npm.cmd run smoke:server-datasources -- --sqlserver`，脚本将登记专用只读账号，并校验数据库权限和网关策略。

OceanBase 使用 `docker compose -f deploy/compose.connector-validation.yaml up -d oceanbase`。首次等日志显示 `boot success!` 后，从 `ui-platform` 运行 `npm.cmd run smoke:server-datasources -- --oceanbase`。

Oracle Free 验收实例通过 `docker compose -f deploy/compose.connector-validation.yaml up -d --wait oracle` 启动。就绪后从 `ui-platform` 运行 `npm.cmd run smoke:server-datasources -- --oracle`，以专用账号核对预览、限行、脱敏和数据库写入权限。

PostgreSQL 与 MySQL 系连接可以在设置中开启证书校验的 TLS，私有 CA 可用 `tlsCa` 提供 PEM，文本配置可用 `\n` 表示换行。隔离 PostgreSQL 的 TLS 测试使用 `--profile tls`，从 `postgres-tls` 实例导出公开的 `server.crt`，将路径交给 `ODA_E2E_PG_CA_FILE` 并运行 `smoke:server-datasources -- --postgres-tls`。该用例同时验证受信任连接成功和缺少 CA 时被拒绝。

真实 DataLink 验收可设置 `DATALINK_MCP_URL`、`DATALINK_PROBE_QUERY` 和 `DATALINK_PROBE_EXPECT`，再执行 `npm.cmd run smoke:datalink-semantic -- --require`。需认证时在本机设置 `DATALINK_MCP_TOKEN`。探针只发送明确配置的问题，并对比预期的实体、字段或 JOIN 片段。

本机语义图服务复用 `services/semantic-graph` 中锁定的运行时。首次在该目录执行 `uv sync --frozen --no-dev`，然后从项目根目录运行 `./scripts/Start-SemanticGraph.ps1 -Service seed`，在两个终端分别以 `-Service rest` 和 `-Service mcp` 启动。服务仅绑定本机回环地址。本机 Web 的 Data Link 空状态可以连接本机业务图，终端登录后也可以用 `--configure mcp config/semantic-connection.local.json` 注册到自己的工作区（从 `ui-platform` 运行）。

本机图包含 `dispatches.route_id → routes.id` 的实际 SQLite 外键。启动两个端点后，从 `ui-platform` 执行 `node scripts/smoke-tui-auth-sharing.mjs --live-datalink`，验证登录工作区中的图展示与业务关系查询。云仓配置从 `deploy/cloud-connectors.example.json` 复制到本机忽略的存储目录后，填入实际授权账号和测试表，再交给 `ODA_E2E_CONFIG`。

终端使用 `npm.cmd run start:tui -- --configure` 打开资源编辑器，可列出、创建、编辑和删除模型、技能、MCP 和知识库。密钥走隐藏输入，删除须再次输入资源 ID。也可使用 `--configure <model|skill|mcp|knowledge> <file>` 批量脚本式添加单个资源。技能输入为 `SKILL.md` 或技能压缩包。

本机工作台启动后首次访问会在当前账号下登记技能库。它包含内置只读数据分析技能、项目需求澄清技能、项目的六个 Airflow 编写与运维技能，以及 `vendor/` 参考包中已列入 [技能目录](../ui-platform/apps/api/src/workspace-skill-library.ts) 的数据工程技能。参考包缺失时，工作台仍可加载项目技能。技能包会保留运行所需的参考文件和相应许可证。新技能默认关闭，可在「技能与工具」中按需启用。涉及 Airflow、dbt、Flink 或 BI 的实际执行仍由所配置的工具、模型和目标环境权限决定。

### 主项目 Agent、CLI 和工具

本机工作台 API 启动时会用同一个技能目录生成 `workspaces/project-skill-library`。也可进入 `ui-platform` 执行 `npm.cmd run skills:export` 单独生成。招聘和零售的 Compose Agent 都以只读方式挂载此目录，原生 Agent 按 `skills.directories` 发现技能。项目自己的七项技能还有源码挂载，可在完整技能库生成前直接使用。终端调用原生 Agent 时可通过 `/skill list` 查看。`data-analysis` 在原生版本中附带 `list_tables`、`describe_table`、`read_query` 等对应工具的说明。

| 原工作台工具 | 主项目入口 |
| --- | --- |
| `list_data_sources`、`inspect_schema`、`preview_table`、`run_sql_readonly` | 原生 Agent 用 `list_tables`、`describe_table` 和 `read_query`。主项目 MCP 的 `list_local_datasets` 和 `inspect_local_dataset` 可查看已登记的数据集和字段 |
| `retrieve_knowledge`，以及语义关系查询 | 原生 Agent 已有指标、语义对象、参考 SQL 搜索。工作台仍可使用知识库和外接 DataLink |
| 文件查看与编辑，工作区文件复用 | 继续使用各 Agent 的受限文件工具。工作台的上传、产物文件和会话资产仍由工作台管理 |
| `analysis_requirements_commit` 和 `protocol_handoff` | 主项目沿用需求、审批和验证工作流。MCP 提供契约预检和执行，保留主项目的权限与数据范围 |
| 命令和 Python 工具 | 由相应运行时的执行策略控制。技能发现和 MCP 工具登记不改变执行权限 |

主项目提供可从终端或 MCP 客户端启动的工具桥接。程序为 `node`，入口为 `ui-platform/apps/api/dist/local-workbench-connector.js`。启动项目数据 API 后，桥接使用本机 `PLATFORM_API_TOKEN` 访问绑定在 `127.0.0.1` 的服务。它提供数据集列表与目录、SQL 修复经验、契约预检与执行、归因期间和指标变化归因，共七项。内置工作台之外的宿主客户端也可用此入口，容器原生 Agent 的数据库工具继续走自身的只读连接。

Web 对话输入区的「共享追问」会保存草稿、已完成上传的附件、证据引用和本次运行配置。Web 可领取执行，终端可用 `/followups run` 执行同一条队列项。终端也支持 `list`、`add <文本>`、`delete <ID>` 与 `import <JSON文件>`。导入文件包含 `text` 和 `payload`，其中 `payload.attachments` 使用 AG-UI 消息附件结构，`payload.forwardedProps.run_config` 使用现有运行配置结构。文件附件使用当前会话的 `uploads/` 路径，图片可内联。每次请求上限 32 MiB，每会话最多 100 条，附件与运行配置合计上限 64 MiB。

原界面的 MCP 配置支持调用已有数据任务。创建一个 stdio 连接，执行程序为 `node`，工作目录为本项目下的 `ui-platform`，启动参数为 `apps/api/dist/local-workbench-connector.js`。连接读取本机已有的工作台令牌，可以列数据集、预检、执行契约和读取修复经验。

打开「Agent 对话」并选择 Lever 或 Retail，即可使用原生 Datus Web Chat。工作台复用上游对话界面与 API，前端依赖按 `locks/agent-web-assets.json` 下载和校验。工作流页通过事件流自动更新任务状态。

两套 Agent 共用 `requirement-intake` 技能。可以在对话中请 Datus 使用该技能澄清指标、过滤条件、粒度和验收规则。工作台「数据资产」可查已构建模型、画像和血缘。「登记版本」从 PostgreSQL 读取源与模型版本、已知粒度和质量状态。既有工作流可用 `platform_app.asset_catalog` 将当前版本的校验产物登记到索引。工作流任务统一保存工具结果与跟踪标识，Datus 调用同时保留原生 SSE。

本地 `.env` 设置 `PLATFORM_DB_PASSWORD` 和 `PLATFORM_API_TOKEN`。工作台登录使用后者。服务绑定本机回环地址，元数据库默认使用 25439。

Retail 原生对话默认使用 8001。若该端口已被占用，请在 `.env` 同时更改 `DATUS_RETAIL_PORT` 和 `DATUS_RETAIL_URL`。启动 Retail 前，先准备下文所列的 Retail 数据库。

API 和 Worker 启动时运行 Alembic 升级。工作流页展示质量运行及规则的观察值，业务语义页提供已审核同步的版本记录。

重复建模时，Worker 会优先复用同一用户、业务域和运行模式下已经发布的知识 SQL。任务契约、源版本、语义版本和文件摘要均通过核对后，模型报告会记录原产物、审核记录以及零模型调用。工作流改版后，当前版本必须通过验证，且同一建模产物的 SQL 摘要必须与原审核一致。新 SQL 和复用的 SQL 都经过字段映射校验，后续构建和质量检查照常执行。正式测评和会话续跑沿用各自的执行流程。

执行产物的清单显示登记摘要及来源。需要重新读取文件核验 SHA-256 时，点击「核验文件摘要」。文本预览、文件下载和后续任务读取产物时会校验内容。新执行的建模任务在节点上标明来源，并记录到产物清单。

Harbor 的运行详情会显示归因分析，包括发现阶段、证据日志、受影响文件和处理方式。自动修复只使用公开题面、项目中的源声明、DuckDB 字段和本地构建证据。评分未通过但原因尚未查明时，界面会保留原版判定和评分证据。归因类别可能同时出现在一题中。

模型续跑后会比较 dbt 项目输入摘要。没有改动时跳过重复构建。已保存改动时，即使模型进程报错，也会执行本地复验。归因记录区分复验通过、失败、覆盖不足、未执行和中断。

同一轮的多个检查会分别记录。能够提供证据的问题合并到一次定向续跑，初始日志单独保留供对照。探针未能取得结果时，工作台显示证据不足。复验未再观察到某项问题且整体仍有失败时，会分别展示两种结果。

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --wait postgres datus datus-retail
.venv/Scripts/python.exe -m uvicorn platform_app.api:app --host 127.0.0.1 --port 8011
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
