# Retail 交易时间候选规则

完整 dbt 构建通过 2,871 个节点，122 条规则失败。截至当前快照，取消和交付时间的非空规则在下列模型中失败。

| 模型 | 缺少取消时间 | 缺少交付时间 |
|---|---:|---:|
| `stg_pos__transactions` | 2,007 | 519 |
| `stg_sap__vbak` | 1,996 | 510 |
| `stg_ga__ecom_trans` | 1,990 | 509 |

三组数据中，明确标注为 `cancelled` 的 297 条记录全部带有取消时间，明确标注为 `completed` 或 `delivered` 的 4,278 条记录全部带有交付时间。短码 `c` 的 422 条记录包含两种情形，需要源系统状态映射。

2026-11-27 已确认按明确业务状态运行六条候选规则。POS、SAP、GA 的三个原生 dbt 模型和六条规则均通过。工作台在 Retail 工作区提供「Retail 交易时间规则候选」运行方式。短码 `c` 仍待源系统确认映射。

按同一份固定源快照的 `fulfillment_status` 进一步分组，可以给业务方提供以下核对范围。

| 履约状态 | `c` 记录 | 有交付时间 | 有取消时间 | 两种时间都空 |
|---|---:|---:|---:|---:|
| `fulfilled` | 343 | 343 | 0 | 0 |
| `f` | 40 | 40 | 0 | 0 |
| `unfulfilled` 或 `u` | 39 | 0 | 22 | 17 |

请核对三个源系统是否都将 `f` 作为 `fulfilled`、`u` 作为 `unfulfilled` 的别名，以及 `c` 且未履约时应依据哪个独立状态字段识别已取消与其他状态。17 条两种时间都空的记录需要明确处理口径。上述分组用于业务核对，现行六条候选规则继续使用已确认的长状态。

其他 116 条失败仍需单独核查，其中 `dim_products.unit_price` 的非空规则涉及 487 条记录。完整模型、字段、规则和断言 SQL 见 [原生质量报告](../workspaces/retail/full-offline-bd1v720m/dbt_quality.json)。

已从固定源库只读导出全部 422 条 `c` 状态订单，清单按源系统和订单号列出履约状态及两个时间字段的存在性。筛选 `review_reason=missing_both_times` 可定位 POS 7 条、SAP 5 条、GA 5 条待确认记录。 [订单复核清单](../workspaces/retail/source-owner-status-review-2026-11-29/orders.csv) [源快照与分组汇总](../workspaces/retail/source-owner-status-review-2026-11-29/summary.json)

## 进一步定位

在 dbt 之前的固定 DuckDB 快照里已存在短码 `c`。`_SOURCE_SYSTEM` 分别标记 POS 127 行、SAP 158 行、GA 137 行。上游 staging 仅清理了状态值首尾空白。按订单 ID 和订单号同时关联 `ORDERS.ORDERS`，短码记录分别对应 `completed` 213 条、`cancelled` 25 条、`confirmed` 10 条、`returned` 29 条，145 条无法精确匹配。当前源码和快照没有给出生成短码的上游转换规则，此证据足以排除单一映射。 [来源追踪汇总](../workspaces/retail/order-status-source-trace/summary.json)

已增加「Retail 订单状态标准化候选」。在隔离 dbt 副本的标准 `status` 字段中，将 `c` 移除并标为 `unknown`，保留订单和未经转换的 `source_status`。三个原生对账断言按订单 ID、标准化后的订单号和状态记录逐行比较，验证没有丢行；六条既有交易时间候选检查一并通过。本候选不填补缺失终态或时间，发布继续使用完整质量门禁。 [状态候选原生报告](../workspaces/retail/order-status-_t1gk_7r/dbt_report.json)

- 原始订单状态字典有明确的 `CANCELLED` 与 `DELIVERED` 条目，订单类别没有短码 `c`。客户类别的 `C` 表示 Closed，不能用于订单。历史表能按订单号匹配 330 条短码记录，但这些订单的历史中没有明确的取消或交付终态。源系统需提供各系统的正式映射或独立终态字段，并逐条确认 17 条时间都空的记录。
- 48 条唯一性失败中，47 条的全部重复键只在采集元数据上有差异。状态字典中还有两个真实冲突：键 `3` 同时用于发货 `PACKED` 和支付 `AUTHORIZED`，键 `8` 同时用于发货 `IN_TRANSIT` 和采购单 `APPROVED`。保留冲突记录和原生唯一性断言，待确定状态键是否应包含实体类别。
- `dim_products.unit_price` 直接来自 `PRODUCT.PRODUCTS.MSRP`。固定源库的 487 个产品全部缺 MSRP。独立价目表的 1,266 条记录是变体零售价，带币种、渠道和生效期，填入产品 MSRP 前需确认取值及归并口径。
- 订单号也不能直接补回缺失 ID。对仍有 ID 的数据交叉验证，仅按订单号关联 OMS 会让 SAP 208 行、GA 198 行对应到不同 ID。增加客户 ID 后仍有冲突，当前候选会保留原来的缺键证据。
- 地址验证时间还有真实缺失。按源里的肯定验证值 `1`、`Y`、`true` 分组，SAP 地址、Salesforce 地址、Salesforce 联系人分别有 353、299、189 条已验证记录缺验证时间。把规则限定在已验证记录后仍需追溯缺失时间。

## 重复采集修复

Retail 候选工程使用原生 dbt。只有业务键非空、所有业务字段都一致的行才会折叠；业务值冲突、缺键的行继续由原有规则识别。源库及上游 dbt 项目保持原样，修改只影响隔离副本。

定向复跑构建了 48 个模型，原生唯一性断言 47 条通过，状态字典唯一性断言仍报告 2 个冲突键。工作台的 Retail 工作区设有「Retail 重复采集修复候选」。[原生 dbt 候选报告](../workspaces/retail/duplicate-keys-j6267pn9/dbt_report.json)

全量候选复跑了相同的 3,163 个节点。2,918 个通过，75 条规则失败，170 个跳过。与上游报告逐条对比，47 条原有失败转为通过，原失败题均实际运行，无新增失败。75 条剩余问题包括 56 条标识符非空、17 条时间非空、1 条 MSRP 非空和 1 条状态字典唯一性。全量候选仍受原生质量门禁约束。 [全量候选质量报告](../workspaces/retail/replay-full-qqy9md90/dbt_quality.json)

## 剩余失败的源端核对

逐项读取原生 manifest 并在固定源库重算。74 条非空失败的源端缺失数均与上游构建一致，其中 61 条在修复后数量不变，13 条因重复采集折叠而减少。验证时间和评论审核时间的五个来源与主表按实体 ID、归属及创建或提交时间核对，没有可精确匹配的缺失时间可供回填。 [逐条源字段诊断](../workspaces/retail/replay-full-qqy9md90/remaining-gate-source-review.json)

状态字典的准确重放去重后，以规范化实体类型和原始 `status_code_id` 组成复合键。原生 dbt 构建两个模型，并通过复合键非空和唯一性检查。固定版本的 manifest 中没有使用旧单列键的下游模型。项目门禁 v2 保留键 `3`、`8` 的业务状态和原始 ID 非空检查，并用复合键检查替换旧的单列唯一性。旧规则保留在可独立复跑的上游基线。真实原生 dbt 对照确认复合键通过、缺失 MSRP 仍阻断。 [项目门禁 v2 对照](../workspaces/retail/project-gate-v2-native.json)

73 条 RAW 非空规则共完成 180 次历史表和暂存表匹配，使用行哈希与采集来源，或批次、行号与采集来源。没有找到可按这些标识可靠回填的原值。另一个 MSRP 规则所用的产品主表 487 行均空。项目 v2 对 74 条非空规则继续使用完整阻断。 [源端和历史匹配报告](../workspaces/retail/replay-full-qqy9md90/source-review-with-history.json)

源值修订清单覆盖 74 个源字段，列出 14,051 个可用源标识唯一定位的缺字段值。另有 1,470 个缺字段值需要补充能够唯一定位的来源标识。清单只列出技术定位信息，待填字段的 `value` 和 `evidence` 保持空白。实际修订文件可以提交有证据的子集，任一修订超出范围、行标识有歧义、目标已有值或值无法写入时整批回滚。 [逐字段修订清单](../workspaces/retail/source-correction-review/corrections-template.json) [绑定的源端诊断](../workspaces/retail/source-correction-review/source-diagnosis.json)

## 项目契约 v3

在 POS、SAP 和 GA 的隔离发布构建中，`completed` 或 `delivered` 可缺取消时间，`cancelled` 可缺交付时间。六条原生 dbt `not_null` 规则通过 `config.where` 应用条件。短码、未知状态、空状态和其他未确认状态继续接受两项检查。质量报告保留六条独立结果，规则缺失或跳过会阻断发布。复合状态键仍由原有原生断言检查。

对剩余源字段另外执行了 230 组跨表全业务字段匹配，比较相同字段名及类型，不使用采集字段。采购明细和会计分录的标识符在已知值记录上存在冲突。POS 与 SAP 订单行各有一个候选，已知值一致的对照只有一条。同表 SAP 促销映射发现两条其余业务字段完全相同的缺键记录。候选匹配均未写入源副本。SAP 两张员工源表明确标为 `terminated` 的记录都有离职日期，`retired` 和部分缩写状态仍需要确定适用口径。

在同一快照的原生 dbt 定向运行中，六条交易时间规则均执行，六条合计报告 2,871 个缺字段值。v2 的对应规则合计报告 7,318 个，已消除 4,447 个不适用的时间要求。 [交易时间原生 dbt 报告](../workspaces/retail/project-gate-v3-transaction-native/report.json)

## 项目契约 v4

用固定源库内的主题主表匹配业务标识符。逐个匹配要求主表只有一个候选值、待修记录可唯一定位、匹配到的已知值全部一致，并排除会在同一源表内产生重复键的修订。修订和证据已绑定到固定快照及契约哈希，复用源值修订事务，只写隔离 DuckDB 副本。 [首批 383 个源值](../workspaces/retail/reference-repair-audit/corrections.json)

原生 dbt 定向构建了 30 个 staging 模型。30 条唯一性规则全部通过，14 条旧非空失败规则完全恢复，另外 16 条的失败记录减少。源端复查生成的待修清单会排除项目门禁已写入的主数据修订，以及明确不适用的交易时间。 [主数据修订原生 dbt 报告](../workspaces/retail/project-gate-reference-audit-native/report.json)

## 项目契约 v5

将匹配扩展到订单、付款、总账、工时、薪资、地址及商品等主题主表。订单号匹配同时要求客户 ID 和规范化下单日。日期匹配统一 ISO 日期、月日年日期、八位数字日期和 Unix 秒值。最终修订包含 52 个字段的 2,769 个标识符，使用同一批已核对的业务键及源记录定位规则。 [字段和对照数量](../projects/retail/reference-repairs/review.json) [项目门禁采用的具体修订](../projects/retail/reference-repairs/corrections.json)

### 上游怎样处理 MSRP

数据来自 Snowflake Labs 为 Data-Eng-Bench 制作的合成零售仓库。固定版本的镜像构建流程使用 `dbt run` 预建模型。按锁定版本原样执行的官方 `fix_data.py` 在隔离副本内补齐了 2,165 条 SAP 订单明细的商品 ID，产品 MSRP 仍是 487 条全部为空。在固定快照的源表、兼容视图、staging、商品维表和增强商品维表核对，均没有可用 MSRP。上游模型直接将 MSRP 投影为 `unit_price`，全仓 dbt schema 仍声明该字段非空。 [上游镜像构建文件](https://raw.githubusercontent.com/Snowflake-Labs/data-eng-bench/74d4bcd4192e1959754f683841f9f602b8bc86e1/base-image/Dockerfile) [锁定版商品维表](../vendor/data-eng-bench/base-image/dbt_models_duckdb/models/marts/core/dim_products.sql)

把找回的订单 ID 纳入原始 `c` 的来源核对后，固定源库的 422 条记录中，369 条按 ID 和编号匹配到订单主表。主表状态分别为已完成 289 条、已取消 31 条、已确认 15 条、已退货 34 条，另有 53 条无法匹配。源短码仍不能统一解释。该结果按原始快照计数，包含后来折叠的采集重放。 [按源系统分组的对照](../workspaces/retail/order-status-source-trace/after-reference-repairs.json)

## 项目契约 v6

保留原生 dbt `not_null`，对 16 条时间规则增加适用条件。明确的待处理、已确认和处理中订单可缺发货、交付和取消时间。明确已发货的订单需要发货时间，交付和取消时间按当前状态可空；明确已取消的订单继续要求取消时间。短码、未知及空状态继续纳入断言。OMS 对照中，订单短码 `c`、`d`、`p` 均存在多种主表状态，故未用于放宽规则。

离职时间规则排除在职、休假和退休。两张 SAP 员工表按员工 ID 加员工号核对员工主表，匹配到的 `a`、`o`、`r` 分别对应上述三种状态。联系方式明确为未验证时可缺验证时间。评论明确标为 `pending` 时可缺审核时间。职位有效期结束日期仍需要独立的生效与结束口径。缺少标识符仍按原生必填规则阻断。

商品 MSRP 保持源值，空值检查改为原生 dbt 告警，价格区间规则继续执行。告警保留 487 条缺值证据，在待核查时仍阻断发布。定向构建确认两条员工离职时间规则通过，其他条件检查继续报告真实缺值。 [项目契约](../projects/retail/release-contract.yaml) [原生 dbt 定向结果](../workspaces/retail/v6-rule-native/report.json)

## 项目契约 v7

新增 321 个有主表证据的标识符修订，覆盖库存、税务、仓位、国家和仓区。库存匹配同时比较 SKU 变体、实际地点、地点类型、现有数量和预留数量。国家对应记录按币种和洲匹配，仓区按仓区编码与容量匹配。候选存在键冲突、业务匹配有歧义或目标行无法唯一定位时，继续由门禁报告。 [修订对照](../projects/retail/reference-repairs-v7/review.json)

岗位结束日期保留原生非空断言。只有按岗位分配 ID、员工 ID、岗位 ID 在 `HR.EMPLOYEE_POSITIONS` 中唯一匹配到开放分配时，结束日期才可空。关闭、未匹配、重复或标识缺失的分配仍适用非空检查。 [项目契约](../projects/retail/release-contract.yaml)

## 项目契约 v9

新增 9 个有依据的标识符修订。调拨单按来源仓、目的仓、微秒级创建时间和调拨金额匹配。语言按原始微秒时间匹配，8 条可比的已知记录均与主表一致。采购行按变体、订购数量、收货数量、单价和行金额匹配。两条促销映射按全部其余业务字段找到已有唯一标识符，由现有采集重放规则处理。 [匹配证据](../projects/retail/reference-repairs-v9/review.json)

对 POS、SAP、GA 的订单按订单 ID 和订单号匹配唯一发运记录。在双方都有日期的对照中，发货日期 150 条一致、3,882 条不一致，交付日期 27 条一致、2,079 条不一致。该批发运数据没有用于回填订单时间。修订清单可使用其他采集字段、业务键和原始时间戳定位记录，要求在整张源表恰好命中一条。

## 项目契约 v10

本版新增 736 个标识符缺值的修订，覆盖 33 个字段。366 个值来自微秒级时间和独立业务键匹配，366 个值属于 183 组采集重放，另外 4 个值通过采购单和促销主表核对。每组重放要求完整采集标识、完全一致的业务字段和唯一主表值。修订仅写入隔离副本，继续使用现有原生 dbt 去重及唯一性断言。 [修订依据](../projects/retail/reference-repairs-v10/review.json)

以修订后的标识和独立业务键复核 15 个事件时间字段。订单主表只有取消时间给出 34 个缺值候选，已有日期的可比记录有 257 条一致、15 条不一致。其余时间字段没有找到可按同样方法补回的源值。本轮保留 15 条时间规则的输入和口径。 [事件时间对照](../workspaces/retail/v10-microsecond-candidate/event-controls.json)

## 项目契约 v11

回填另 342 个有证据的标识符缺值。税务明细使用发票或订单标识、税率和业务日期核对。总账、工时、评论及其余字段使用各自主表的独立业务组合。候选映射必须唯一，已知记录须一致，重放组必须具有相同采集标识及完全相同的业务内容。 [匹配证据](../projects/retail/reference-repairs-v11/review.json)

订单时间按已确认的业务状态检查。未确认短码、空状态或其他未识别状态由每个源模型的一条独立原生 dbt 断言阻断，保留原状态及源订单标识。用固定原始源数据复算新旧逻辑，POS 197 条、SAP 223 条、GA 207 条在两版中均被阻断，三路共 627 条，没有漏放。源端与主表的单条映射仍需核对，批量填写统一状态会掩盖源端差异。

## 项目契约 v12

从官方 OCI 镜像的 dbt 构建层提取预构建 DuckDB，校验镜像层和数据库哈希，再逐字段与固定原始快照比对。37 条阻断和 1 条告警对应源字段在两份快照上的总行数及异常数全部相同。上游镜像通过 `dbt run` 预构建模型。项目在现有主数据修订后执行同一份官方修复脚本，恢复 2,370 条 SAP 订单明细商品关联，并继续用完整的原生质量规则检查发布。 [官方与本地数据对照](../workspaces/retail/upstream-parity/v12-official-parity.json) [锁定版官方构建文件](https://raw.githubusercontent.com/Snowflake-Labs/data-eng-bench/74d4bcd4192e1959754f683841f9f602b8bc86e1/base-image/Dockerfile) [v12 逐字段诊断](../workspaces/retail/project-gate-a_nlhgxw/source-diagnosis.json)
