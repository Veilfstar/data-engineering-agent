# Lever 招聘需求

- `raw.requisition.id` 是源需求标识。岗位和 Offer 链接通过需求 ID 关联。来源是项目的 `jobs/daily_lever_requisition_enhanced.sql` 和固定 Quickstart 数据契约。
- 创建人、负责人和招聘经理是独立的人员关联角色。定义见 `subject/ontology/lever.mapping.yaml`，三条路径已由原生 Dosi 对账。
- 当前固定源快照包含两组重复的业务编码。发布门禁按原契约校验业务编码唯一性。依据是固定快照的发布报告与 `corrections.proposed.json`。
- 2026-11-27 确认两项派生层修订。需求 `REQ28958817952` 使用 `REQ-1108-R1`，需求 `REQ64415784157` 使用 `REQ-4187-R1`。关联仍使用需求 ID。
- 2026-11-27 确认机会粒度。对机会取最新申请，时间相同按申请 ID 升序。Offer 先按候选人取最新，再按机会取最新，时间相同按 Offer ID 升序。保留无申请的机会和原分层中的关联明细。
