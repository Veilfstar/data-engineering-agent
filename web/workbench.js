const notice = document.getElementById("notice");
const token = document.getElementById("token");
const workflow = document.getElementById("workflow");
const dataset = document.getElementById("dataset");
const agentPanel = document.getElementById("agent-panel");
const agentFrame = document.getElementById("agent-frame");
const agentProject = document.getElementById("agent-project");
let selected;
let currentView = "workflow";
let assetProject = "lever";
let assetOffset = 0;
let assetSearch = "";
let eventWatch;
const assetPageSize = 100;
const scriptFilters = { project_id: "lever", search: "", offset: 0, limit: 40 };

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

async function request(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { Authorization: `Bearer ${token.value}`, "Content-Type": "application/json", ...options.headers },
  });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    const failure = new Error(typeof error?.detail === "string" ? error.detail : `请求失败 (${response.status})`);
    failure.status = response.status;
    throw failure;
  }
  return response;
}

async function downloadFile(path, name) {
  const data = await request(path).then(response => response.blob());
  const url = URL.createObjectURL(data);
  const link = element("a");
  link.href = url;
  link.download = name === "retail_prepared.duckdb" ? "retail.duckdb" : name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 5000);
}

async function safe(action) {
  try { notice.textContent = ""; await action(); }
  catch (error) { notice.textContent = error.message; }
}

function stopWatching() {
  eventWatch?.controller.abort();
  eventWatch = undefined;
}

function watchWorkflow(id, cursor) {
  if (eventWatch?.id === id) return;
  stopWatching();
  const controller = new AbortController();
  eventWatch = { id, controller };
  const signal = controller.signal;
  const follow = async () => {
    while (!signal.aborted) {
      try {
        const response = await request(`/v1/workflows/${id}/events?stream=true&after=${cursor}`, { signal });
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let pending = "";
        try {
          while (!signal.aborted) {
            const { done, value } = await reader.read();
            if (done) break;
            pending += value;
            const frames = pending.split("\n\n");
            pending = frames.pop();
            let updated = false;
            for (const frame of frames) {
              const eventId = Number(frame.match(/^id:\s*(\d+)$/m)?.[1]);
              if (eventId > cursor) {
                cursor = eventId;
                updated = true;
              }
            }
            if (updated && selected === id && currentView === "workflow") await drawRun(id);
          }
        } finally {
          await reader.cancel().catch(() => {});
        }
      } catch (error) {
        if (!signal.aborted) notice.textContent = `实时连接暂不可用 · ${error.message}`;
      }
      if (!signal.aborted) await new Promise(resolve => setTimeout(resolve, 2000));
    }
  };
  void follow();
}

async function drawRun(id) {
  const events = await request(`/v1/workflows/${id}/events?recent=true`).then(r => r.json());
  const [graph, quality] = await Promise.all([
    request(`/v1/workflows/${id}/graph`).then(r => r.json()),
    request(`/v1/workflows/${id}/quality-runs`).then(r => r.json()),
  ]);
  if (selected !== id || currentView !== "workflow") return;
  watchWorkflow(id, events.at(-1)?.id || 0);
  document.getElementById("run-title").textContent = `${graph.workflow.goal} · ${graph.workflow.status}`;
  const labels = Object.fromEntries(graph.nodes.map(node => [node.id, node.logical_key]));
  const latestAttempts = new Map();
  for (const attempt of graph.attempts) {
    if (attempt.attempt_no > (latestAttempts.get(attempt.task_id)?.attempt_no ?? 0)) {
      latestAttempts.set(attempt.task_id, attempt);
    }
  }
  const grid = element("div", undefined, "task-grid");
  for (const node of graph.nodes) {
    const item = element("div", undefined, "node");
    item.dataset.status = node.status;
    const parents = graph.edges.filter(edge => edge.target === node.id).map(edge => labels[edge.source]);
    item.append(element("strong", node.logical_key), element("span", node.status));
    const modelExecution = latestAttempts.get(node.id)?.model_execution;
    if (modelExecution?.generation === "REVIEWED_SQL_REUSE") {
      item.append(element("small", "复用已审核 SQL · 0 次模型调用"));
    } else if (modelExecution?.generation === "NATIVE_AGENT") {
      item.append(element("small", "Agent 生成 SQL"));
    } else if (modelExecution?.generation === "NATIVE_AGENT_WITH_LOCAL_REPAIR") {
      item.append(element("small", "Agent 生成后完成本地修复"));
    }
    if (parents.length) item.append(element("small", `依赖 ${parents.join("、")}`));
    grid.append(item);
  }
  document.getElementById("graph").replaceChildren(grid);
  const links = element("div", undefined, "artifacts");
  for (const artifact of graph.artifacts) {
    const button = element("button", `${artifact.logical_name} · ${artifact.validation_status}`, "artifact");
    button.onclick = () => safe(() => downloadFile(`/v1/artifacts/${artifact.id}`, artifact.logical_name.split("/").pop()));
    links.append(button);
  }
  const projection = graph.artifacts.find(item => item.logical_name === "model_candidate.sql" &&
    item.validation_status === "PASSED");
  if (projection && graph.workflow.status === "SUCCESS") {
    const form = element("form", undefined, "artifacts");
    const summary = element("input");
    summary.required = true;
    summary.maxLength = 500;
    summary.placeholder = "记录可复用的 SQL 用途";
    summary.setAttribute("aria-label", "知识候选说明");
    const submit = element("button", "登记知识候选", "secondary");
    const state = element("span");
    state.setAttribute("aria-live", "polite");
    form.append(summary, submit, state);
    form.onsubmit = event => {
      event.preventDefault();
      safe(async () => {
        submit.disabled = true;
        try {
          await request("/v1/knowledge/reviews", { method: "POST",
            body: JSON.stringify({ artifact_id: projection.id, summary: summary.value.trim() }) });
          state.textContent = "已登记，可在「业务语义」审核";
        } finally {
          submit.disabled = false;
        }
      });
    };
    links.append(form);
  }
  if (projection && graph.workflow.project_id === "retail" && graph.workflow.mode === "candidate" &&
      graph.workflow.status === "SUCCESS") {
    const replay = element("button", "在 Airflow 重放已验证的 SQL", "secondary");
    const submitted = element("span");
    submitted.setAttribute("aria-live", "polite");
    replay.onclick = () => safe(async () => {
      replay.disabled = true;
      const storageKey = `retail-replay-${projection.id}`;
      const requestKey = sessionStorage.getItem(storageKey) || crypto.randomUUID();
      sessionStorage.setItem(storageKey, requestKey);
      try {
        const params = new URLSearchParams({ projection_artifact: projection.id });
        const job = await request(`/v1/jobs/candidate/retail?${params}`, {
          method: "POST", headers: { "Idempotency-Key": requestKey },
        }).then(response => response.json());
        submitted.textContent = `已提交 ${job.run_id}，可在「调度运行」查看`;
      } finally {
        replay.disabled = false;
      }
    });
    links.append(replay, submitted);
  }
  const timeline = element("ol", undefined, "timeline");
  for (const event of events) {
    const date = new Date(event.created_at).toLocaleTimeString();
    timeline.append(element("li", [date, labels[event.task_id], event.kind, event.payload.error].filter(Boolean).join(" · ")));
  }
  document.getElementById("evidence").replaceChildren(element("h2", "执行产物"), links, element("h2", "运行事件"), timeline);
  if (graph.artifacts.length) drawArtifactMetadata(graph.artifacts);
  if (quality.length) drawQualityRuns(id, quality);
  for (const interaction of graph.interactions || []) drawInteraction(id, interaction);
  const failedNodes = graph.nodes.filter(node => node.status === "FAILED");
  const unsettled = graph.nodes.some(node => ["RUNNING", "UNKNOWN", "WAITING_USER", "CANCEL_REQUESTED"].includes(node.status));
  if (failedNodes.length) {
    const form = element("form", undefined, "release-panel");
    const select = element("select");
    select.setAttribute("aria-label", "重跑起点");
    for (const node of failedNodes) select.append(element("option", node.logical_key));
    const reason = element("input");
    reason.required = true;
    reason.maxLength = 500;
    reason.placeholder = "记录修复内容或重跑原因";
    reason.setAttribute("aria-label", "重跑原因");
    const action = element("select");
    action.setAttribute("aria-label", "恢复方式");
    for (const [value, label] of [["retry", "重试当前任务"], ["replan", "创建新版本并重跑"]]) {
      const option = element("option", label);
      option.value = value;
      if (value === "replan") option.disabled = unsettled || graph.workflow.revision >= 3;
      action.append(option);
    }
    const submit = element("button", "执行恢复", "secondary");
    form.append(select, action, reason, submit);
    form.onsubmit = event => {
      event.preventDefault();
      safe(async () => {
        submit.disabled = true;
        try {
          const failed = failedNodes.find(node => node.logical_key === select.value);
          const retry = action.value === "retry";
          await request(retry ? `/v1/tasks/${failed.id}/retry` : `/v1/workflows/${id}/replan`, {
            method: "POST",
            body: JSON.stringify({ ...(retry ? {} : { from_task: select.value }), reason: reason.value.trim() }),
          });
          await drawRun(id);
        } finally {
          submit.disabled = false;
        }
      });
    };
    document.getElementById("graph").append(form);
  }
  if (graph.nodes.some(node => ["PENDING", "READY", "RETRY_WAIT", "RUNNING", "WAITING_USER"].includes(node.status))) {
    const form = element("form", undefined, "release-panel");
    const reason = element("input");
    reason.required = true;
    reason.maxLength = 500;
    reason.placeholder = "记录取消原因";
    reason.setAttribute("aria-label", "取消原因");
    const submit = element("button", "取消工作流", "secondary");
    form.append(reason, submit);
    form.onsubmit = event => {
      event.preventDefault();
      safe(async () => {
        submit.disabled = true;
        try {
          const response = await request(`/v1/workflows/${id}/cancel`, {
            method: "POST", body: JSON.stringify({ reason: reason.value.trim() }),
          });
          const result = await response.json();
          await drawRun(id);
          if (result.running_without_stop || result.unconfirmed_sessions) {
            notice.textContent = `有 ${result.running_without_stop + result.unconfirmed_sessions} 个执行的停止结果待确认。`;
          }
        } finally {
          submit.disabled = false;
        }
      });
    };
    document.getElementById("graph").append(form);
  }
  if (graph.workflow.project_id === "lever" && ["validated", "expanded_validated"].includes(graph.workflow.mode)) {
    const approvals = await request(`/v1/workflows/${id}/approvals`).then(r => r.json());
    if (selected === id) drawApprovals(graph.workflow, approvals);
  }
}

async function previewTextArtifact(artifact) {
  const content = await request(`/v1/artifacts/${artifact.id}`).then(response => response.text());
  document.getElementById("artifact-preview-title").textContent = artifact.logical_name;
  document.getElementById("artifact-preview-content").textContent = content;
  document.getElementById("artifact-preview").showModal();
}

function drawArtifactMetadata(artifacts) {
  const panel = element("div", undefined, "artifacts");
  const picker = element("select");
  picker.setAttribute("aria-label", "选择产物");
  for (const artifact of artifacts) picker.add(new Option(artifact.logical_name, artifact.id));
  const button = element("button", "查看产物清单", "secondary");
  const verify = element("button", "核验文件摘要", "secondary");
  const preview = element("button", "预览文本产物", "secondary");
  const details = element("dl");
  const byId = new Map(artifacts.map(artifact => [artifact.id, artifact]));
  let metadataRequest = 0;
  const updatePreview = () => {
    const artifact = byId.get(picker.value);
    preview.hidden = artifact.size > 512 * 1024 || !/\.(sql|json|md|ya?ml|txt|csv)$/i.test(artifact.logical_name);
  };
  picker.onchange = () => {
    metadataRequest++;
    details.replaceChildren();
    updatePreview();
  };
  updatePreview();
  preview.onclick = () => safe(() => previewTextArtifact(byId.get(picker.value)));
  const showMetadata = verifyContent => safe(async () => {
    const id = picker.value;
    const generation = ++metadataRequest;
    const data = await request(`/v1/artifacts/${id}?metadata=true&verify_content=${verifyContent}`).then(response => response.json());
    if (generation !== metadataRequest || picker.value !== id || !panel.isConnected) return;
    const provenance = data.provenance || {};
    const modelExecution = provenance.model_execution || {};
    const fields = [["SHA-256", data.sha256], ["执行尝试", provenance.producer_attempt],
      ["本次文件摘要", data.content_verified ? "已核验" : "未读取文件内容，可按需核验"],
      ["校验时间", provenance.validated_at], ["输入产物", provenance.input_artifact_ids?.join("、")],
      ["源版本", provenance.source_schema_version], ["语义版本", provenance.semantic_version],
      ["知识审核记录", modelExecution.knowledge_review_id]];
    details.replaceChildren();
    for (const [label, value] of fields) {
      if (value) details.append(element("dt", label), element("dd", value));
    }
  });
  button.onclick = () => showMetadata(false);
  verify.onclick = () => showMetadata(true);
  panel.append(picker, button, verify, preview, details);
  document.getElementById("evidence").insertBefore(panel, document.getElementById("evidence").children[2]);
}

function drawQualityRuns(workflowId, runs) {
  const panel = element("section", undefined, "release-panel");
  panel.append(element("h3", "质量运行"));
  const details = element("div");
  for (const run of runs) {
    const button = element("button", `版本 ${run.revision} · ${run.logical_key} · ${run.status}`, "secondary");
    button.onclick = () => safe(async () => {
      const payload = await request(`/v1/workflows/${workflowId}/quality-runs/${run.id}?limit=25`).then(r => r.json());
      const list = element("ul");
      for (const result of payload.observations) {
        const observed = result.observed_failures === null ? "" : ` · 违反 ${result.observed_failures}`;
        list.append(element("li", `${result.rule_id} · ${result.verdict}${observed}`));
      }
      details.replaceChildren(element("p", "前 25 条观察记录，失败规则优先。"), list);
    });
    panel.append(button);
  }
  panel.append(details);
  document.getElementById("evidence").prepend(panel);
}

function drawInteraction(workflowId, interaction) {
  const form = element("form", undefined, "release-panel");
  const answers = [];
  form.append(element("h3", `${interaction.logical_key} 等待答复`));
  for (const question of interaction.questions) {
    const label = element("p", question.title || "问题");
    form.append(label);
    if (question.content && question.content !== question.title) form.append(element("p", question.content));
    const select = element("select");
    const options = question.options || [];
    select.multiple = Boolean(question.multiSelect);
    if (!select.multiple) {
      const blank = element("option", "请选择");
      blank.value = "";
      select.append(blank);
    }
    for (const answer of options) {
      const option = element("option", answer.title);
      option.value = answer.key;
      select.append(option);
    }
    select.setAttribute("aria-label", question.title || "选择答复");
    if (options.length) form.append(select);
    const text = element("input");
    text.maxLength = 4000;
    text.placeholder = "输入答复";
    text.setAttribute("aria-label", question.title || "输入答复");
    if (!options.length || question.allowFreeText) form.append(text);
    answers.push(() => {
      const values = options.length ? Array.from(select.selectedOptions, option => option.value).filter(Boolean) : [];
      const typed = text.value.trim();
      if (typed && !select.multiple) return [typed];
      return typed ? [...new Set([...values, typed])] : values;
    });
  }
  const submit = element("button", "提交答复并继续", "secondary");
  form.append(submit);
  form.onsubmit = event => {
    event.preventDefault();
    safe(async () => {
      const input = answers.map(read => read());
      if (input.some(values => !values.length)) throw new Error("请逐项回答");
      submit.disabled = true;
      try {
        await request(`/v1/workflows/${workflowId}/interactions/${interaction.waiting_attempt_id}`, {
          method: "POST", body: JSON.stringify({ answers: input }),
        });
        await drawRun(workflowId);
      } finally {
        submit.disabled = false;
      }
    });
  };
  document.getElementById("graph").append(form);
}

function drawApprovals(run, approvals) {
  const panel = element("section", undefined, "release-panel");
  panel.append(element("h2", "发布审批"));
  const form = element("form");
  const label = element("label", "审批说明");
  const reason = element("input");
  reason.required = true;
  reason.maxLength = 500;
  label.append(reason);
  const actions = element("div", undefined, "artifacts");
  function action(text, path, body) {
    const button = element("button", text, "secondary");
    button.type = "button";
    button.onclick = () => safe(async () => {
      if (body !== null && !reason.reportValidity()) return;
      await request(path, { method: "POST", body: body === null ? undefined : JSON.stringify({ reason: reason.value, ...body }) });
      await drawRun(run.id);
    });
    return button;
  }
  const current = approvals.find(approval => approval.revision === run.revision);
  const activeStatus = current && (current.status === "DEPLOYED" || new Date(current.expires_at) > new Date());
  if (current) panel.append(element("p", `${current.status} · ${current.artifact_hash.slice(0, 12)}`));
  if (run.status === "SUCCESS" && (!activeStatus || current.status === "REJECTED")) {
    actions.append(action("提交发布审批", `/v1/workflows/${run.id}/approvals`, {}));
  } else if (activeStatus && current.status === "PENDING") {
    const endpoint = `/v1/approvals/${current.id}/decision`;
    actions.append(action("批准发布", endpoint, { approved: true }), action("拒绝发布", endpoint, { approved: false }));
  } else if (activeStatus && ["APPROVED", "DEPLOYED"].includes(current.status)) {
    actions.append(action(current.status === "DEPLOYED" ? "同步调度配置" : "启用每日作业",
      `/v1/approvals/${current.id}/activate`, null));
    label.hidden = true;
    if (current.active) {
      const trigger = element("button", "运行当前已发布版本", "secondary");
      trigger.type = "button";
      trigger.onclick = () => safe(async () => {
        trigger.disabled = true;
        const key = `data-agent-published-${current.id}`;
        try {
          const requestId = sessionStorage.getItem(key) || crypto.randomUUID();
          sessionStorage.setItem(key, requestId);
          const response = await request(`/v1/approvals/${current.id}/run`, {
            method: "POST", headers: { "Idempotency-Key": requestId },
          }).then(result => result.json());
          sessionStorage.removeItem(key);
          notice.textContent = `Airflow 执行 ${response.run_id} · ${response.lifecycle_state}`;
        } finally {
          trigger.disabled = false;
        }
      });
      const publish = element("button", "同步正式 Superset 看板", "secondary");
      publish.type = "button";
      publish.onclick = () => safe(async () => {
        publish.disabled = true;
        try {
          const result = await request(`/v1/approvals/${current.id}/dashboard`, { method: "POST" }).then(r => r.json());
          const link = element("a", `查看正式看板 · ${result.rows} 行`);
          link.href = result.url;
          link.target = "_blank";
          link.rel = "noopener";
          publish.replaceWith(link);
        } finally {
          publish.disabled = false;
        }
      });
      actions.append(trigger, publish);
    }
  }
  if (actions.childElementCount) {
    form.append(label, actions);
    form.onsubmit = event => event.preventDefault();
    panel.append(form);
  }
  document.getElementById("evidence").append(panel);
}

async function drawWorkflow() {
  const runs = await request("/v1/workflows").then(r => r.json());
  selected ||= runs[0]?.id;
  const list = document.getElementById("runs");
  list.replaceChildren(...runs.map(run => {
    const button = element("button", run.goal, "run");
    if (selected === run.id) button.setAttribute("aria-current", "true");
    button.onclick = () => safe(async () => { selected = run.id; await drawWorkflow(); });
    return button;
  }));
  if (selected) await drawRun(selected);
}

function drawAssetProfile(container, profile) {
  const fields = element("table");
  const headings = fields.createTHead().insertRow();
  for (const label of ["字段", "类型", "空值行数"]) headings.append(element("th", label));
  const body = fields.createTBody();
  for (const field of profile.fields) {
    const row = body.insertRow();
    for (const value of [field.name, field.type, field.nulls ?? "未采集"]) row.append(element("td", value));
  }
  container.replaceChildren(element("h3", profile.asset), element("p",
    `总行数 ${profile.rows ?? "未采集"} · 快照 ${profile.version}`), fields);
  if (profile.preview_fields.length) {
    const samples = element("table");
    const sampleHead = samples.createTHead().insertRow();
    for (const name of profile.preview_fields) sampleHead.append(element("th", name));
    const sampleBody = samples.createTBody();
    for (const values of profile.preview) {
      const row = sampleBody.insertRow();
      for (const value of values) row.append(element("td", value ?? "NULL"));
    }
    container.append(element("h3", "预览"), samples);
  }
  container.scrollIntoView({ block: "nearest" });
}

function resultTable(columns, records) {
  const table = element("table");
  const head = table.createTHead().insertRow();
  for (const column of columns) head.append(element("th", column));
  const body = table.createTBody();
  for (const values of records) {
    const row = body.insertRow();
    for (const value of values) row.append(element("td", value ?? "∅"));
  }
  return table;
}

function drawRetailQualityPage(table, rows, view) {
  const pageSize = 100;
  let offset = 0;
  const pages = element("div", undefined, "artifacts");
  const previous = element("button", "上一页", "secondary");
  const next = element("button", "下一页", "secondary");
  const range = element("span");
  range.setAttribute("aria-live", "polite");
  const body = table.createTBody();

  function render() {
    const visible = rows.slice(offset, offset + pageSize);
    body.replaceChildren();
    for (const issue of visible) {
      const row = body.insertRow();
      for (const value of view.data(issue)) row.append(element("td", value));
    }
    previous.disabled = offset === 0;
    next.disabled = offset + visible.length >= rows.length;
    range.textContent = rows.length ? `第 ${offset + 1}–${offset + visible.length} 条，共 ${rows.length} 条问题` : "未发现质量问题";
  }

  previous.onclick = () => { offset -= pageSize; render(); };
  next.onclick = () => { offset += pageSize; render(); };
  if (rows.length > pageSize) pages.append(previous, range, next);
  else pages.append(range);
  render();
  return pages;
}

async function drawEvaluationRun(container, runId) {
  const endpoint = `/v1/evaluations/${runId}`;
  const result = await request(endpoint).then(response => response.json());
  container.replaceChildren(element("h3", result.suite));
  const summary = result.statistics;
  container.append(element("p", `${summary.tasks} 道题 · ${summary.attempts} 次执行 · ${summary.unscored_attempts} 次无通过判定`));
  const groups = [["pass_at_1", "首次通过"], ["any_round", "至少一轮通过"], ["all_rounds", "每轮均通过"]];
  for (const [key, label] of groups) {
    const item = summary[key];
    if (item) container.append(element("p", `${label} ${item.passed} / ${item.denominator} · ${item.unknown} 道未判定`));
  }
  function file(kind, filename, caseInfo) {
    const button = element("button", kind === "report" ? "下载原生报告" : "下载日志", "secondary");
    const query = caseInfo ? `?${new URLSearchParams({ task_id: caseInfo.task_id, round: caseInfo.round })}` : "";
    button.onclick = () => safe(() => downloadFile(`${endpoint}/files/${kind}${query}`, filename.split("/").pop()));
    return button;
  }
  if (result.native_report) container.append(file("report", result.native_report));
  if (result.native_log) container.append(file("log", result.native_log));
  const cases = resultTable(["任务", "轮次", "执行状态", "原生分数", "异常"], result.cases.map(item => [
    item.task_id, item.round, item.status, item.native_score && JSON.stringify(item.native_score), item.error_category,
  ]));
  for (const [index, item] of result.cases.entries()) {
    const cell = cases.tBodies[0].rows[index].insertCell();
    if (item.native_report_ref) cell.append(file("report", item.native_report_ref, item));
    if (item.trace_ref) cell.append(file("log", item.trace_ref, item));
  }
  cases.tHead.rows[0].append(element("th", "证据"));
  if (result.cases.length) container.append(cases);
  if (result.attribution?.length) {
    const labels = {
      EXPLICIT_NULL_RULE: "显式空值条件", DECLARED_SOURCE_BINDING: "源表声明匹配", SNAPSHOT_STRATEGY: "快照策略",
      SOURCE_FILTER_DRIFT: "源过滤条件变化", DISTINCT_COUNT_NULL: "去重计数空值", SQL_BINDING: "SQL 绑定",
      COLUMN_BINDING: "字段绑定", RELATION_BINDING: "关系绑定", SQL_SYNTAX: "SQL 语法",
      MISSING_DELIVERABLE: "缺少交付", MISSING_PREREQUISITE: "缺少上游依赖",
      DBT_PARSE_FAILURE: "dbt 解析失败", DBT_BUILD_FAILURE: "dbt 构建失败",
      OUTPUT_CONTRACT_MISMATCH: "输出契约差异", OFFICIAL_CHECKS_NOT_PASSED: "官方检查未通过",
      MODEL_OUTPUT_TRUNCATED: "模型输出截断", DBT_DATABASE_LOCKED: "数据库锁",
      DBT_RUNNER_RESOURCE_LIMIT: "运行资源不足", DBT_RUNTIME_UNAVAILABLE: "运行环境不可用",
      DBT_PACKAGE_NETWORK_ERROR: "依赖下载失败", VALIDATION_EVIDENCE_INCOMPLETE: "验证证据不足",
    };
    const actions = { local_edit: "已本地修改", model_continuation: "续跑模型", observed: "已记录",
      stop_for_infrastructure: "停止并保留现场", validate_saved_files: "本地验证已保存文件",
      selected_for_build: "加入构建", evidence_incomplete: "未确认差异" };
    const outcomes = { local_checks_passed: "已通过本地复验", local_checks_failed: "本地复验仍有问题",
      local_checks_incomplete: "本地复验覆盖不足", parse_only: "仅通过解析",
      no_project_changes: "未发现项目改动，跳过重建", not_rechecked: "缺少复验证据",
      recheck_interrupted: "复验中断", model_continuation_interrupted: "模型续跑中断",
      not_seen_on_recheck: "本次复验未再发现，整体验证仍有问题" };
    const findings = result.attribution.flatMap(entry => entry.items.map(item => ({ entry, item })));
    const rows = findings.map(({ entry, item }) => [
      entry.task_id, entry.round,
      [...new Set([item.category, ...Object.values(item.file_categories || {})])].map(code => labels[code] || code).join("、"),
      [actions[item.action] || item.action, outcomes[item.outcome] || item.outcome].filter(Boolean).join(" · "),
      [item.evidence, item.files?.join("、"), item.detail].filter(Boolean).join(" · "),
    ]);
    const table = resultTable(["任务", "轮次", "归因", "处理", "依据"], rows);
    for (const [index, { entry, item }] of findings.entries()) {
      if (!item.evidence) continue;
      const download = element("button", "下载归因日志", "secondary");
      const params = new URLSearchParams({ task_id: entry.task_id, round: entry.round, evidence: item.evidence });
      download.onclick = () => safe(() => downloadFile(`${endpoint}/files/diagnostic?${params}`, item.evidence));
      table.tBodies[0].rows[index].cells[4].append(" ", download);
    }
    container.append(element("h3", "运行诊断"), table);
  }
}

async function drawEvaluationRequests(container, reports) {
  const { enabled, stages, gate_errors: gateErrors, groups, items, primary_suite: primary } = await request("/v1/evaluations/requests")
    .then(response => response.json());
  if (currentView !== "evaluation") return;
  const panel = element("section", undefined, "release-panel");
  panel.append(element("h3", "测评任务"));
  if (stages && !enabled) {
    const stateLabels = { missing: "缺验收记录", pending: "待验收", invalid: "证据校验失败", passed: "已通过" };
    panel.append(element("p", Object.entries(stages).map(([stage, status]) =>
      `${stage} ${stateLabels[status] || status}`).join(" · ")));
    const reasons = {
      checksum_mismatch: "证据摘要与验收登记不一致",
      evidence_missing: "找不到登记的证据文件",
      evidence_unreadable: "无法读取证据",
      evidence_outside_record_directory: "证据位于验收目录之外",
      record_unreadable: "无法读取验收登记",
      stage_invalid: "验收阶段登记格式有误",
    };
    for (const [stage, detail] of Object.entries(gateErrors || {})) {
      panel.append(element("p", [stage, reasons[detail.reason], detail.evidence].filter(Boolean).join(" · ")));
    }
  }
  const refresh = element("button", "刷新状态", "secondary");
  refresh.onclick = () => safe(drawView);
  panel.append(refresh);
  if (enabled) {
    const form = element("form");
    const suite = element("select");
    const specialists = new Set(["ontology", "scheduler", "governance", "quality", "dataops"]);
    for (const [code, name] of [
      ["bird", "BIRD"], ["harbor", "Data-Eng-Bench"], ["dacomp-de-impl", "DAComp 实现"],
      ["dacomp-de-evol", "DAComp 演进"], ["dacomp-de-arch", "DAComp 架构"], ["dacomp-da", "DAComp 分析"],
      ["ontology", "本体"], ["scheduler", "调度"], ["governance", "治理"], ["quality", "质量"], ["dataops", "运维"],
    ]) suite.add(new Option(name, code));
    const group = element("select");
    for (const option of groups) group.add(new Option(option, option));
    group.value = "full_platform";
    const task = element("input");
    task.required = true;
    task.maxLength = 120;
    const rounds = element("input");
    rounds.type = "number";
    rounds.min = 1;
    rounds.max = 5;
    rounds.value = 3;
    rounds.required = true;
    function label(title, input) {
      const wrapper = element("label", title);
      wrapper.append(input);
      return wrapper;
    }
    const taskLabel = label("官方题号", task);
    const suggestions = element("datalist");
    suggestions.id = "primary-evaluation-tasks";
    for (const name of primary?.tasks || []) suggestions.append(new Option(name));
    taskLabel.append(suggestions);
    suite.onchange = () => {
      const needed = !specialists.has(suite.value);
      taskLabel.hidden = !needed;
      task.disabled = !needed;
      task.required = needed;
      if (suite.value === primary?.suite) {
        task.setAttribute("list", suggestions.id);
        task.value = primary.tasks[0];
        rounds.value = primary.rounds;
      } else {
        task.removeAttribute("list");
        task.value = "";
        rounds.value = 3;
      }
    };
    suite.value = primary?.suite || "bird";
    suite.onchange();
    const submit = element("button", "提交测评");
    const matrix = element("input");
    matrix.type = "checkbox";
    matrix.onchange = () => { group.disabled = matrix.checked; };
    form.append(label("套件", suite), label("实验组", group), taskLabel, label("轮数", rounds),
      label("按相同配置提交六组对照", matrix), submit);
    form.onsubmit = event => {
      event.preventDefault();
      safe(async () => {
        submit.disabled = true;
        const body = JSON.stringify({
          suite: suite.value, task: task.disabled ? "" : task.value.trim(), group: group.value, rounds: Number(rounds.value),
        });
        const endpoint = matrix.checked ? "/v1/evaluations/matrix" : "/v1/evaluations";
        const key = `data-agent-evaluation-${endpoint}-${body}`;
        try {
          const id = sessionStorage.getItem(key) || crypto.randomUUID();
          sessionStorage.setItem(key, id);
          await request(endpoint, { method: "POST", body, headers: { "Idempotency-Key": id } });
          sessionStorage.removeItem(key);
          await drawView();
        } finally {
          submit.disabled = false;
        }
      });
    };
    panel.append(form);
  } else {
    panel.append(element("p", "S0–S6 验收证据全部通过后开放提交。"));
  }
  if (items.length) {
    const labels = { QUEUED: "排队中", RUNNING: "运行中", COMPLETED: "已完成", FAILED: "失败", UNKNOWN: "待核实" };
    const list = element("ul");
    for (const item of items) {
      const title = [item.spec.suite, item.spec.task, item.spec.group, labels[item.status], item.error_category]
        .filter(Boolean).join(" · ");
      const row = element("li", title);
      for (const [index, id] of item.result_ids.entries()) {
        const button = element("button", `报告 ${index + 1}`, "secondary");
        button.onclick = () => safe(() => drawEvaluationRun(reports, id));
        row.append(button);
      }
      if (enabled && item.resume_from) {
        const resume = element("button", "用同一模型续跑", "secondary");
        resume.onclick = () => safe(async () => {
          resume.disabled = true;
          const key = `data-agent-evaluation-resume-${item.resume_from}`;
          const id = sessionStorage.getItem(key) || crypto.randomUUID();
          sessionStorage.setItem(key, id);
          try {
            await request("/v1/evaluations", {
              method: "POST", body: JSON.stringify({ ...item.spec, rounds: 1, resume_from: item.resume_from }),
              headers: { "Idempotency-Key": id },
            });
            sessionStorage.removeItem(key);
            await drawView();
          } finally {
            resume.disabled = false;
          }
        });
        row.append(resume);
      }
      list.append(row);
    }
    panel.append(list);
  }
  container.insertBefore(panel, container.children[1] || null);
}

async function editSqlDraft(artifact) {
  const dialog = document.getElementById("sql-draft");
  const editor = document.getElementById("sql-draft-editor");
  const endpoint = `/v1/scripts/${artifact.id}/drafts`;
  const { items, has_more } = await request(endpoint).then(r => r.json());
  let head = items[0]?.revision || 0;
  let offset = items.length;
  let loadSequence = 0;
  let loadedSource;
  let attempt;
  const select = element("select");
  select.setAttribute("aria-label", "草稿来源版本");
  select.add(new Option("原始工作流产物", ""));
  const older = element("button", "加载更早版本", "secondary");
  older.type = "button";
  older.hidden = !has_more;
  const details = element("p", "", "draft-meta");
  const form = element("form");
  const sql = element("textarea");
  sql.setAttribute("aria-label", "SQL 草稿内容");
  sql.spellcheck = false;
  sql.required = true;
  sql.maxLength = 512 * 1024;
  const reason = element("input");
  reason.setAttribute("aria-label", "版本说明");
  reason.placeholder = "记录本次版本变更";
  reason.maxLength = 500;
  reason.required = true;
  const status = element("p");
  status.setAttribute("role", "status");
  const save = element("button", "保存新草稿");
  const controls = element("div", undefined, "artifacts");
  controls.append(select, older);
  form.append(controls, details, sql, reason, save, status);
  const versionOption = item => new Option(`草稿 ${item.revision} · ${item.reason}`, item.revision);
  for (const item of items) select.add(versionOption(item));

  async function load(source) {
    const sequence = ++loadSequence;
    save.disabled = true;
    try {
      const version = source
        ? await request(`${endpoint}/${source}`).then(r => r.json())
        : { sql_text: await request(`/v1/artifacts/${artifact.id}`).then(r => r.text()), sha256: artifact.sha256 };
      if (sequence !== loadSequence) return;
      loadedSource = source;
      sql.value = version.sql_text;
      details.textContent = `SHA-256 ${version.sha256}`;
      status.textContent = "";
    } finally {
      if (sequence === loadSequence) save.disabled = loadedSource !== select.value;
    }
  }
  select.onchange = () => safe(() => load(select.value));
  older.onclick = () => safe(async () => {
    older.disabled = true;
    try {
      const more = await request(`${endpoint}?offset=${offset}`).then(r => r.json());
      for (const item of more.items) select.add(versionOption(item));
      offset += more.items.length;
      older.hidden = !more.has_more;
    } finally { older.disabled = false; }
  });
  form.onsubmit = event => {
    event.preventDefault();
    safe(async () => {
      if (!reason.value.trim()) throw new Error("请填写版本说明");
      const body = JSON.stringify({ sql: sql.value, reason: reason.value.trim(), expected_revision: head,
        source_revision: select.value ? Number(select.value) : null });
      if (attempt?.body !== body) attempt = { body, id: crypto.randomUUID() };
      save.disabled = true;
      select.disabled = true;
      older.disabled = true;
      try {
        const version = await request(endpoint, { method: "POST", body,
          headers: { "Idempotency-Key": attempt.id } }).then(r => r.json());
        select.add(versionOption(version), 1);
        select.value = version.revision;
        loadedSource = select.value;
        head = version.revision;
        offset += 1;
        details.textContent = `SHA-256 ${version.sha256}`;
        reason.value = "";
        attempt = undefined;
        status.textContent = `草稿 ${version.revision} 已保存`;
      } finally { save.disabled = false; select.disabled = false; older.disabled = false; }
    });
  };
  select.value = head || "";
  await load(select.value);
  document.getElementById("sql-draft-title").textContent = artifact.logical_name;
  editor.replaceChildren(form);
  if (!dialog.open) dialog.showModal();
}

async function drawScripts() {
  const params = new URLSearchParams(scriptFilters);
  const { items, has_more } = await request(`/v1/scripts?${params}`).then(r => r.json());
  if (currentView !== "scripts" || params.toString() !== new URLSearchParams(scriptFilters).toString()) return;
  const form = element("form", undefined, "artifacts");
  const projects = element("select");
  projects.setAttribute("aria-label", "SQL 工作区");
  projects.add(new Option("Lever 招聘", "lever"));
  projects.add(new Option("Retail 零售", "retail"));
  projects.value = scriptFilters.project_id;
  const search = element("input");
  search.type = "search";
  search.setAttribute("aria-label", "按 SQL 文件名筛选");
  search.placeholder = "按文件名筛选";
  search.maxLength = 160;
  search.value = scriptFilters.search;
  form.append(projects, search, element("button", "筛选", "secondary"));
  form.onsubmit = event => {
    event.preventDefault();
    Object.assign(scriptFilters, { project_id: projects.value, search: search.value.trim(), offset: 0 });
    safe(drawScripts);
  };
  const table = resultTable(["SQL 文件", "需求", "工作流版本", "校验状态", "操作"], items.map(item => [
    item.logical_name, item.goal,
    `版本 ${item.revision} · 尝试 ${item.attempt_no}${item.revision === item.current_revision ? " · 当前版本" : ""}`,
    item.validation_status === "PASSED" ? "通过" : item.validation_status,
  ]));
  for (const [index, item] of items.entries()) {
    const actions = table.rows[index + 1].insertCell();
    const preview = element("button", "预览 SQL", "secondary");
    preview.disabled = item.size > 512 * 1024;
    preview.onclick = () => safe(() => previewTextArtifact(item));
    const file = element("button", "下载", "secondary");
    file.onclick = () => safe(() => downloadFile(`/v1/artifacts/${item.id}`, item.logical_name.split("/").at(-1)));
    const draft = element("button", "编辑草稿", "secondary");
    draft.disabled = item.size > 512 * 1024;
    draft.onclick = () => safe(() => editSqlDraft(item));
    const workflowButton = element("button", "查看工作流", "secondary");
    workflowButton.onclick = () => {
      selected = item.workflow_id;
      document.querySelector('[data-view="workflow"]').click();
    };
    actions.append(preview, file, draft, workflowButton);
  }
  const paging = element("div", undefined, "artifacts");
  for (const [text, delta, disabled] of [
    ["上一页", -scriptFilters.limit, scriptFilters.offset === 0],
    ["下一页", scriptFilters.limit, !has_more],
  ]) {
    const button = element("button", text, "secondary");
    button.disabled = disabled;
    button.onclick = () => { scriptFilters.offset += delta; safe(drawScripts); };
    paging.append(button);
  }
  dataset.replaceChildren(element("h2", "SQL 版本"), form,
    items.length ? table : element("p", "当前筛选没有 SQL 产物"), paging);
}

function qualityRulePanel(project) {
  const panel = element("section", undefined, "release-panel");
  panel.append(element("h3", "质量规则版本"));
  const form = element("form", undefined, "artifacts");
  const search = element("input");
  search.type = "search";
  search.placeholder = "按规则 ID 筛选";
  search.setAttribute("aria-label", "质量规则 ID");
  search.maxLength = 180;
  const next = element("button", "加载更多版本", "secondary");
  next.type = "button";
  next.hidden = true;
  const list = element("div");
  let offset = 0;
  let filter = "";
  let requestNumber = 0;
  async function load(reset) {
    const number = ++requestNumber;
    const selected = reset ? search.value.trim() : filter;
    const params = new URLSearchParams({ project_id: project, search: selected, offset: reset ? 0 : offset });
    const data = await request(`/v1/quality/rules?${params}`).then(r => r.json());
    if (number !== requestNumber) return;
    if (reset) {
      list.replaceChildren();
      filter = selected;
      offset = 0;
    }
    for (const item of data.items) {
      const details = element("details");
      const definition = item.definition;
      const count = item.observed_failures === null ? "" : ` · ${item.observed_failures} 条观察`;
      details.append(element("summary", `${item.rule_id} · ${item.verdict}${count}`));
      details.append(element("p", `版本 ${item.version}`));
      if (definition.source_contract) details.append(element("p", `契约 ${definition.source_contract}`));
      if (definition.source_dependencies?.length) {
        details.append(element("p", `规则直接读取的数据源 ${definition.source_dependencies.join("、")}`));
      }
      if (definition.where) details.append(element("p", `适用条件 ${definition.where}`));
      if (definition.expected) details.append(element("pre", JSON.stringify(definition.expected, null, 2)));
      if (definition.assertion_sql) details.append(element("pre", definition.assertion_sql));
      list.append(details);
    }
    if (!data.items.length && !offset) list.append(element("p", "暂无匹配的规则版本"));
    offset += data.items.length;
    next.hidden = !data.has_more;
  }
  form.append(search, element("button", "查询规则版本", "secondary"));
  form.onsubmit = event => { event.preventDefault(); safe(() => load(true)); };
  next.onclick = () => safe(() => load(false));
  panel.append(form, list, next);
  return panel;
}

async function drawReviewPanel(panel, project) {
  const [semantic, entries] = await Promise.all([
    request(`/v1/semantic/reviews/${project}`).then(response => response.json()),
    request(`/v1/knowledge/reviews?project_id=${project}`).then(response => response.json()),
  ]);
  const current = semantic.current;
  const recorded = new Set(semantic.history.filter(row => row.version === current.version).map(row => row.action));
  const states = [["DRAFT", "登记草案"], ["VALIDATED", "确认验证"], ["PUBLISHED", "发布语义"], ["DEPRECATED", "废弃版本"]];
  const next = states.find(([action]) => !recorded.has(action));
  const reason = element("input");
  reason.maxLength = 500;
  reason.placeholder = "审核原因";
  reason.setAttribute("aria-label", "审核原因");
  const content = element("div");
  const button = (title, callback) => {
    const control = element("button", title, "secondary");
    control.type = "button";
    control.onclick = () => safe(async () => {
      const value = reason.value.trim();
      if (!value) { reason.focus(); throw new Error("请填写审核原因"); }
      control.disabled = true;
      try {
        await callback(value);
        await drawReviewPanel(panel, project);
      } finally {
        control.disabled = false;
      }
    });
    return control;
  };
  content.append(element("h3", "语义与知识审核"), reason,
    element("p", `当前语义版本 ${current.version.slice(0, 12)}`));
  if (next && next[0] === "VALIDATED" && !current.evidence_sha256) {
    content.append(element("p", "等待当前版本的 Dosi 执行验证"));
  } else if (next) content.append(button(next[1], value => request(`/v1/semantic/reviews/${project}`, {
    method: "POST", body: JSON.stringify({
      version: current.version, evidence_sha256: current.evidence_sha256, action: next[0], reason: value,
    }),
  })));
  if (semantic.history.length) content.append(resultTable(["版本", "状态", "审核原因"], semantic.history.map(row =>
    [row.version.slice(0, 12), row.action, row.reason])));
  const list = element("ul");
  for (const entry of entries) {
    const item = element("li", `${entry.summary} · ${entry.status}`);
    if (["CANDIDATE", "FAILED"].includes(entry.status)) {
      const decide = approved => value => request(`/v1/knowledge/reviews/${entry.id}/decision`, {
        method: "POST", body: JSON.stringify({ approved, reason: value }),
      });
      item.append(button("批准并同步", decide(true)), button("拒绝", decide(false)));
    }
    list.append(item);
  }
  content.append(list);
  panel.replaceChildren(content);
}

async function drawBusinessAttribution() {
  const intro = element("p", "先选指标和两个自然月，查看指标变化，再按团队、渠道等维度拆解变化。");
  dataset.replaceChildren(element("h2", "业务归因分析"), intro);
  if (!token.value) {
    dataset.append(element("p", "输入本地访问令牌并连接后，即可分析业务数据。"));
    return;
  }
  const form = element("form", undefined, "attribution-filters");
  const result = element("section");
  result.setAttribute("aria-live", "polite");
  const project = element("select");
  const metric = element("select");
  const dimension = element("select");
  const baseline = element("select");
  const comparison = element("select");
  const submit = element("button", "对比指标");
  project.add(new Option("招聘", "lever"));
  project.add(new Option("零售", "retail"));
  for (const [title, select] of [["业务域", project], ["指标", metric], ["分组维度", dimension],
    ["基期", baseline], ["对比期", comparison]]) {
    const label = element("label", title);
    label.append(select);
    form.append(label);
  }
  form.append(submit);
  dataset.append(form, result);

  const fill = (select, choices) => select.replaceChildren(...choices.map(([value, label]) => new Option(label, value)));
  let revision = 0;
  async function loadOptions() {
    const version = ++revision;
    submit.disabled = true;
    for (const control of [metric, dimension, baseline, comparison]) control.disabled = true;
    result.replaceChildren();
    const options = await request(`/v1/business-attribution/options?project=${project.value}`).then(r => r.json());
    if (!form.isConnected || revision !== version) return;
    fill(metric, options.metrics.map(value => [value.id, value.label]));
    fill(dimension, options.dimensions.map(value => [value.id, value.label]));
    fill(baseline, options.months.map(month => [month, month.slice(0, 7)]));
    fill(comparison, options.months.map(month => [month, month.slice(0, 7)]));
    if (options.months.length < 2) {
      result.append(element("p", "该数据源暂不足两个有记录的月份。"));
      return;
    }
    baseline.selectedIndex = 1;
    for (const control of [metric, dimension, baseline, comparison]) control.disabled = false;
    submit.disabled = false;
  }
  project.onchange = () => safe(loadOptions);
  for (const control of [metric, dimension, baseline, comparison]) {
    control.onchange = () => {
      revision++;
      submit.disabled = false;
      result.replaceChildren();
    };
  }
  form.onsubmit = event => {
    event.preventDefault();
    const version = ++revision;
    safe(async () => {
      submit.disabled = true;
      try {
        const data = await request("/v1/business-attribution", { method: "POST",
          body: JSON.stringify({ project: project.value, metric: metric.value, dimension: dimension.value,
            baseline: baseline.value, comparison: comparison.value }) }).then(r => r.json());
        if (!form.isConnected || revision !== version) return;
        const format = value => new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 4 }).format(Number(value));
        const signed = value => (Number(value) > 0 ? "+" : "") + format(value);
        const pct = value => value === null ? "不适用" : format(value) + "%";
        const breakdown = element("section");
        breakdown.hidden = true;
        const toggle = element("button", "展开归因拆解", "secondary");
        toggle.type = "button";
        toggle.setAttribute("aria-expanded", "false");
        toggle.onclick = () => {
          breakdown.hidden = !breakdown.hidden;
          toggle.textContent = breakdown.hidden ? "展开归因拆解" : "收起归因拆解";
          toggle.setAttribute("aria-expanded", String(!breakdown.hidden));
        };
        const up = data.segments.find(item => Number(item.change) > 0);
        const down = data.segments.find(item => Number(item.change) < 0);
        const name = item => item.segment === null ? "未填写" : item.segment;
        const highlights = [];
        if (up) highlights.push(`最大拉动：${name(up)}（${signed(up.change)} ${data.unit}）`);
        if (down) highlights.push(`最大抵消：${name(down)}（${signed(down.change)} ${data.unit}）`);
        breakdown.append(element("h3", `按${data.dimension}拆解净变化`),
          element("p", highlights.join("。") || "各分组均无变化。"),
          resultTable([data.dimension, "基期", "对比期", "绝对贡献", "净变化占比"], data.segments.map(item => [
            name(item), format(item.baseline), format(item.comparison), signed(item.change), pct(item.net_share_pct),
          ])),
          element("p", "各分组绝对贡献相加等于总变化。正负贡献会相互抵消。净变化为零时不计算占比。该拆解描述分组贡献，无法单独证明因果关系。"));
        result.replaceChildren(element("h3", data.metric),
          element("p", `${data.baseline_month.slice(0, 7)} 至 ${data.comparison_month.slice(0, 7)} · ${data.definition}`),
          resultTable(["基期", "对比期", `净变化（${data.unit}）`, "变化率"], [
            [format(data.baseline), format(data.comparison), signed(data.change), pct(data.growth_pct)],
          ]),
          element("p", `数据来源 ${data.source}`), toggle, breakdown);
      } finally {
        if (form.isConnected && revision === version) submit.disabled = false;
      }
    });
  };
  await loadOptions();
}

async function drawRepairKnowledge() {
  dataset.replaceChildren(element("h2", "修复经验"));
  if (!token.value) {
    dataset.append(element("p", "输入本地访问令牌后查看和审核。"));
    return;
  }
  const entries = await request("/v1/knowledge/repair-patterns").then(response => response.json());
  if (currentView !== "repair-knowledge") return;
  if (!entries.length) {
    dataset.append(element("p", "暂无经过本地验证的修复经验。"));
    return;
  }
  const states = { CANDIDATE: "待审核", APPROVED: "已批准", REJECTED: "已拒绝", INHERITED: "恢复继承默认决定" };
  const table = resultTable(["修复经验", "默认状态", "验证记录数", "批准后匹配数", "最近证据摘要", "场景与审核"],
    entries.map(item => [repairLabels[item.code] || item.code, states[item.status] || item.status,
      item.verified_occurrences, item.reuse_count, item.evidence_sha256.slice(0, 16), ""]));
  for (const [index, entry] of entries.entries()) {
    const cell = table.tBodies[0].rows[index].cells[5];
    const decisions = element("details");
    decisions.append(element("summary", "查看场景和审核记录"));
    const reviewButtons = (container, scope, decision) => {
      for (const approved of scope ? [true, false, null] : [true, false]) {
        const label = approved === null ? "继承默认" : approved ? "批准" : "拒绝";
        const chosen = approved === null ? null : approved ? "APPROVED" : "REJECTED";
        const button = element("button", label, "secondary");
        button.disabled = decision === chosen;
        button.onclick = () => safe(async () => {
          button.disabled = true;
          try {
            await request(`/v1/knowledge/repair-patterns/${entry.code}/decision`, {
              method: "POST", body: JSON.stringify({ approved, scope }),
            });
            if (currentView === "repair-knowledge") await drawRepairKnowledge();
          } finally {
            if (button.isConnected) button.disabled = false;
          }
        });
        container.append(button);
      }
    };
    const baseline = element("div", "默认决定 ");
    reviewButtons(baseline, null, entry.status);
    decisions.append(baseline);
    for (const item of entry.scopes || []) {
      const scoped = element("div");
      const state = states[item.effective_status];
      const sourceLabel = item.scope === "cross_file_reconciliation" ? "文件组合" : "数据源";
      scoped.append(element("span", `${scopeLabels[item.scope]} · ${state}${item.decision ? "" : "（继承）"} · 验证 ${item.verified_occurrences} 次 · ${item.verified_sources ?? 0} 个已验证${sourceLabel} · 批准后匹配 ${item.approved_sources ?? 0} 个${sourceLabel} `));
      reviewButtons(scoped, item.scope, item.decision);
      const evidence = element("details");
      evidence.append(element("summary", "查看近 10 条验证证据"));
      evidence.ontoggle = () => {
        if (!evidence.open || evidence.dataset.loaded) return;
        safe(async () => {
          const params = new URLSearchParams({ scope: item.scope });
          const response = await request(`/v1/knowledge/repair-patterns/${entry.code}/evidence?${params}`).then(r => r.json());
          if (!evidence.isConnected || evidence.dataset.loaded) return;
          evidence.dataset.loaded = "true";
          if (!response.evidence.length) {
            evidence.append(element("p", "暂无带来源摘要的复验记录。"));
            return;
          }
          evidence.append(resultTable(["来源摘要", "证据摘要", "首次复验时间（UTC）", "批准后匹配"],
            response.evidence.map(row => [row.source_sha256.slice(0, 12), row.evidence_sha256.slice(0, 12),
              row.verified_at, row.approved_match ? "是" : "否"])));
        });
      };
      scoped.append(evidence);
      decisions.append(scoped);
    }
    if (entry.history?.length) {
      const history = element("ul");
      for (const item of entry.history) {
        history.append(element("li", `${item.reviewed_at} UTC · ${scopeLabels[item.scope] || "默认决定"} · ${states[item.previous_status]} → ${states[item.status]}`));
      }
      decisions.append(history);
    }
    cell.append(decisions);
  }
  dataset.append(table);
}

const repairLabels = {
  PROJECTION_PARSE: "投影 SQL 无法解析", PROJECTION_CONTRACT: "投影结构或映射偏离契约",
  RELATIONAL_PARSE: "SQL 无法解析", JOIN_CONTRACT: "关联方式或关联键偏离契约",
  TEMPORAL_JOIN_CONTRACT: "历史版本关联条件偏离契约",
  FILTER_CONTRACT: "筛选范围或条件偏离契约", AGGREGATION_CONTRACT: "聚合表达式或粒度偏离契约",
  METRIC_FILTER_CONTRACT: "指标统计条件偏离契约",
  RATIO_CONTRACT: "比率公式、单位或分母处理偏离契约",
  PERIOD_COMPARISON_CONTRACT: "期间边界或差值计算偏离契约",
  RECONCILIATION_PARSE: "对账 SQL 无法解析", RECONCILIATION_POPULATION: "对账输入范围偏离契约",
  RECONCILIATION_SOURCE: "对账来源文件或表偏离契约",
  RECONCILIATION_KEY: "对账键或双边关联方式偏离契约", RECONCILIATION_COMPARISON: "字段比较或容差偏离契约",
  RECONCILIATION_RESULT: "差异分类或输出结构偏离契约",
  RELATIONAL_OUTPUT_CONTRACT: "输出结构偏离契约",
};

const scopeLabels = {
  projection: "直接投影", filtered_projection: "筛选投影", joined_projection: "关联投影",
  aggregate: "全量聚合", grouped_aggregate: "分组聚合", conditional_aggregate: "条件聚合",
  ratio_aggregate: "比率指标",
  period_comparison: "跨期比较",
  temporal_join: "时态关联",
  reconciliation: "双边对账",
  cross_file_reconciliation: "跨文件对账",
};

const repairEvidenceLabels = {
  NEW_SOURCE: "新增数据源证据", ADDITIONAL_CHECK: "已有数据源新增证据", REPLAY: "证据已记录",
};

async function drawContractRunner() {
  dataset.replaceChildren(element("h2", "通用建模"));
  if (!token.value) {
    dataset.append(element("p", "输入本地访问令牌并连接后，即可验证业务数据契约。"));
    return;
  }
  const response = await request("/v1/contract-runner/datasets").then(r => r.json());
  if (currentView !== "contract-runner") return;
  if (!response.datasets.length) {
    dataset.append(element("p", "将本地 DuckDB 文件放入 workspaces/contract-datasets，再刷新本页。"));
    return;
  }
  const form = element("form");
  const source = element("select");
  for (const name of response.datasets) source.add(new Option(name, name));
  const rightSource = element("select");
  rightSource.add(new Option("与左侧使用同一文件", ""));
  for (const name of response.datasets) rightSource.add(new Option(name, name));
  const catalog = element("details");
  catalog.append(element("summary", "查看源表和字段"));
  const metadata = element("pre");
  catalog.append(metadata);
  const loadCatalog = () => safe(async () => {
    const selected = source.value;
    const right = rightSource.value;
    metadata.textContent = "正在读取字段目录…";
    const descriptions = await Promise.all([...new Set([selected, right].filter(Boolean))].map(async name => {
      const params = new URLSearchParams({ dataset: name });
      const { tables, truncated } = await request(`/v1/contract-runner/catalog?${params}`).then(r => r.json());
      const entries = tables.map(table =>
        `${table.schema_name}.${table.table}\n${table.columns.map(column => `  ${column.name}  ${column.type}`).join("\n")}`);
      if (truncated) entries.push("目录最多展示 4,000 个字段。");
      return `${name}\n${entries.join("\n\n") || "该数据集没有可用的字段。"}`;
    }));
    if (!catalog.isConnected || selected !== source.value || right !== rightSource.value) return;
    metadata.textContent = descriptions.join("\n\n");
  });
  catalog.ontoggle = () => { if (catalog.open) loadCatalog(); };
  source.onchange = () => { if (catalog.open) loadCatalog(); };
  const contract = element("textarea");
  contract.required = true;
  contract.rows = 10;
  contract.placeholder = "粘贴数据契约 JSON";
  const example = element("details");
  example.append(element("summary", "查看双边对账契约示例"), element("pre", JSON.stringify({
    task: "reconciliation",
    left: { schema_name: "main", table: "left_table" },
    right: { schema_name: "main", table: "right_table" },
    keys: [{ left: "id", right: "id" }],
    comparisons: { quantity: { left: "amount", right: "quantity", tolerance: "0.01" } },
  }, null, 2)));
  const candidate = element("textarea");
  candidate.rows = 5;
  candidate.placeholder = "留空时按契约生成 SQL";
  const preview = element("input");
  preview.type = "checkbox";
  preview.checked = true;
  const previewChoice = element("label");
  previewChoice.append(preview, document.createTextNode(" 验证通过后预览最多 20 行"));
  const submit = element("button", "验证并生成 SQL");
  const showGuidance = element("button", "查看适用修复经验", "secondary");
  showGuidance.type = "button";
  const preflight = element("button", "预检输入与候选 SQL", "secondary");
  preflight.type = "button";
  const guidance = element("div");
  guidance.setAttribute("aria-live", "polite");
  const inspection = element("div");
  inspection.setAttribute("aria-live", "polite");
  const buildPayload = () => ({
    dataset: source.value, right_dataset: rightSource.value || null, contract: JSON.parse(contract.value),
    candidate: candidate.value.trim() || null,
  });
  let inspectionVersion = 0;
  let inputRevision;
  let needsPreflight = false;
  const clearInspection = () => {
    inspectionVersion += 1;
    if (inputRevision || needsPreflight) {
      needsPreflight = true;
      inspection.replaceChildren(element("p", "输入已修改，请重新预检。"));
    } else inspection.replaceChildren();
    inputRevision = undefined;
  };
  for (const field of [source, rightSource, contract, candidate]) field.addEventListener("input", clearInspection);
  preflight.onclick = () => safe(async () => {
    const version = ++inspectionVersion;
    preflight.disabled = true;
    inspection.replaceChildren(element("p", "正在检查来源和候选 SQL…"));
    try {
      const report = await request("/v1/contract-runner/preflight", {
        method: "POST", body: JSON.stringify(buildPayload()),
      }).then(response => response.json());
      if (!form.isConnected || version !== inspectionVersion) return;
      const { draft_findings: findings, guidance: suggestions, input_revision: revision, ...checks } = report;
      inputRevision = revision;
      needsPreflight = !revision;
      const blocked = {
        SOURCE_CONTRACT_FAILED: "源表、字段或类型与契约不符。",
        INPUT_CONTRACT_FAILED: "符合条件的输入不足。",
        JOIN_DATA_CONTRACT_FAILED: "关联或历史版本校验未通过。",
        RECONCILIATION_INPUT_FAILED: "输入侧存在空键、重复键或行数不足。",
      };
      inspection.replaceChildren(element("h3", "预检结果"), element("p",
        report.status === "PREFLIGHT_READY" ? "输入检查通过，可继续执行正式 SQL 校验。" : blocked[report.status]));
      if (findings?.length) {
        inspection.append(resultTable(["候选 SQL 偏差", "影响范围", "匹配已审核经验"],
          findings.map(item => [repairLabels[item.category], item.affected.join("、"), item.approved_guidance ? "是" : "否"])));
      } else if (report.candidate_provided) {
        inspection.append(element("p", "候选 SQL 与契约结构一致。"));
      }
      if (suggestions?.length) {
        const list = element("ul");
        for (const item of suggestions) list.append(element("li", repairLabels[item.code]));
        inspection.append(element("h4", "适用的已审核经验"), list);
      }
      const detail = element("details");
      detail.open = report.status !== "PREFLIGHT_READY";
      detail.append(element("summary", "输入检查证据"), element("pre", JSON.stringify(checks, null, 2)));
      inspection.append(detail);
    } catch (error) {
      if (version === inspectionVersion) inspection.replaceChildren(element("p", "预检未完成。"));
      throw error;
    } finally {
      preflight.disabled = false;
    }
  });
  rightSource.onchange = () => {
    guidance.replaceChildren();
    if (catalog.open) loadCatalog();
  };
  contract.addEventListener("input", () => guidance.replaceChildren());
  showGuidance.onclick = () => safe(async () => {
    const draft = contract.value;
    const right = rightSource.value;
    showGuidance.disabled = true;
    try {
      const payload = JSON.parse(draft);
      const suggestions = await request(`/v1/contract-runner/guidance?cross_file=${Boolean(right)}`, {
        method: "POST", body: JSON.stringify(payload),
      }).then(response => response.json());
      if (!form.isConnected || contract.value !== draft || rightSource.value !== right) return;
      guidance.replaceChildren(element("p", `任务场景 · ${scopeLabels[suggestions.scope]}`));
      if (!suggestions.guidance.length) {
        guidance.append(element("p", "当前契约暂无符合条件的已批准修复经验。"));
        return;
      }
      const list = element("ul");
      for (const item of suggestions.guidance) {
        list.append(element("li", `${repairLabels[item.code]} · 已复验 ${item.verified_occurrences} 次`));
      }
      guidance.append(list);
    } finally {
      showGuidance.disabled = false;
    }
  });
  const status = element("p");
  status.setAttribute("role", "status");
  const result = element("section");
  for (const [name, field] of [["业务数据集", source], ["右侧数据集（跨文件对账）", rightSource],
    ["任务契约", contract], ["候选 SQL（可选）", candidate]]) {
    const label = element("label", name);
    label.append(field);
    form.append(label);
    if (field === rightSource) form.append(catalog);
    if (field === contract) form.append(example);
  }
  form.append(previewChoice, preflight, submit, showGuidance, guidance, inspection);
  dataset.append(form, status, result);
  form.onsubmit = event => {
    event.preventDefault();
    safe(async () => {
      if (needsPreflight) {
        status.textContent = "请完成新的预检后再执行。";
        return;
      }
      submit.disabled = true;
      source.disabled = true;
      rightSource.disabled = true;
      contract.disabled = true;
      candidate.disabled = true;
      result.replaceChildren();
      status.textContent = "正在校验数据契约…";
      try {
        const response = await request("/v1/contract-runner/run", { method: "POST", body: JSON.stringify({
          ...buildPayload(),
          input_revision: inputRevision,
          preview_limit: preview.checked ? 20 : 0,
        }) }).then(r => r.json());
        if (!form.isConnected) return;
        const messages = {
          PASSED: response.repair ? "已按契约生成并复验修复后的 SQL。" : "契约验证通过。",
          SOURCE_CONTRACT_FAILED: "源表、字段、筛选值或关联键类型与契约不符。",
          INPUT_CONTRACT_FAILED: response.input_checks?.missing_required_period
            ? "基期或对比期缺少必需的输入记录。" : "符合筛选条件的输入记录数低于契约要求。",
          JOIN_DATA_CONTRACT_FAILED: "关联键、历史有效期或必需匹配未通过。",
          OUTPUT_CONTRACT_FAILED: "输出行数、粒度、非空或指标校验未通过。",
          RECONCILIATION_INPUT_FAILED: "双边输入存在空键、重复键或行数不足。",
          RECONCILIATION_MISMATCH: "对账发现超出阈值的差异或无效数值。",
          RECONCILIATION_SNAPSHOT_INCOMPLETE: "当前契约需要完整输入，请选择完整文件或重新登记来源快照。",
        };
        status.textContent = messages[response.status] || response.status;
        const { preview: sample, sql, ...evidence } = response;
        if (response.repairs?.length) {
          const findings = element("ul");
          for (const repair of response.repairs) {
            const title = repairLabels[repair.category] || repair.category;
            const names = repair.affected_joins || repair.affected_outputs || [];
            const outputs = names.length ? `（${names.join("、")}）` : "";
            const observation = repair.verification_status === "INSUFFICIENT_COVERAGE"
              ? "样本覆盖不足，未登记经验" : repairEvidenceLabels[repair.evidence_kind];
            findings.append(element("li", observation ? `${title}${outputs} · ${observation}` : title + outputs));
          }
          result.append(findings);
        }
        if (response.reconciliation_inputs) {
          result.append(element("h3", "双边输入校验"), resultTable(["输入侧", "筛选后行数", "空键行数", "重复键组数", "要求最少行数"],
            Object.entries(response.reconciliation_inputs).map(([side, input]) => [
              side === "left" ? "左侧" : "右侧", input.rows, input.null_key_rows, input.duplicate_key_groups, input.min_rows,
            ])));
        }
        if (response.reconciliation) {
          const labels = { MATCHED: "字段一致", LEFT_ONLY: "仅左侧存在", RIGHT_ONLY: "仅右侧存在",
            MISMATCH: "字段差异", INVALID_VALUE: "无效数值" };
          const { counts, comparisons, limits } = response.reconciliation;
          result.append(element("h3", "对账汇总"), resultTable(["分类", "行数", "允许行数"],
            Object.entries(counts).map(([name, count]) => [labels[name], count, limits[name]])));
          result.append(element("h3", "字段检查"), resultTable(["比较字段", "有效双边样本", "差异行数", "无效行数"],
            Object.entries(comparisons).map(([name, count]) => [
              name, count.comparable_rows, count.different_rows, count.invalid_value_rows,
            ])));
          const groups = response.reconciliation.group_gate;
          if (groups) {
            result.append(element("h3", "分组差异校验"), element("p", `${groups.failed_groups} 个分组超出阈值，最多显示 20 组。`));
            if (groups.examples.length) result.append(resultTable(
              [...groups.key_positions.map(index => `业务键 ${index}`), "仅左侧", "仅右侧", "字段差异"],
              groups.examples.map(group => [...group.keys, group.left_only, group.right_only, group.mismatched])));
          }
        }
        const temporal = (response.join_checks || []).filter(join => join.validity);
        if (temporal.length) {
          result.append(element("h3", "历史版本校验"), resultTable(
            ["关联", "无效版本行", "重叠版本行", "无效事件时间", "无有效版本", "通过"],
            temporal.map(join => [join.alias, join.validity.invalid_history_rows, join.validity.overlapping_history_rows,
              join.validity.invalid_event_time_rows, join.validity.no_active_version_rows, join.passed ? "是" : "否"])));
        }
        if (response.checks?.ratio_checks) {
          const policies = { null: "返回空值", zero: "返回零（分子有值时）", fail: "阻断" };
          const rows = Object.entries(response.checks.ratio_checks).map(([name, check]) => [
            name, policies[check.zero_denominator], check.zero_denominator_rows, check.missing_operand_rows,
            check.non_finite_operand_rows, check.non_finite_rows,
          ]);
          result.append(element("h3", "比率校验"), resultTable(
            ["指标", "零分母处理", "分母为零", "分子或分母缺失", "非有限输入", "非有限结果"], rows));
        }
        if (response.input_checks?.baseline) {
          const { baseline, comparison, baseline_rows, comparison_rows } = response.input_checks;
          const groups = response.checks?.period_checks;
          result.append(element("h3", "期间校验"), resultTable(
            ["期间", "开始日期", "截止日期（不含）", "关联前记录数", "关联后缺数据的分组数"], [
              ["基期", baseline.start, baseline.end, baseline_rows, groups?.baseline_empty_groups],
              ["对比期", comparison.start, comparison.end, comparison_rows, groups?.comparison_empty_groups],
            ]));
        }
        if (sample) {
          result.append(element("h3", response.reconciliation ? "差异预览" : "结果预览"));
          if (sample.rows.length) {
            const table = resultTable(sample.columns, sample.rows.map(row => row.map(value => value ?? "NULL")));
            result.append(table);
            const total = sample.total_rows ?? response.checks?.rows ?? sample.rows.length;
            const range = sample.limited ? `展示 ${sample.rows.length} / ${total} 行` : `共 ${sample.rows.length} 行`;
            result.append(element("p", `${range}，单元格最多显示 ${sample.cell_limit} 个字符。`));
          } else result.append(element("p", response.reconciliation ? "没有发现对账差异。" : "结果为空。"));
        }
        if (sql) result.append(element("h3", "生成的 SQL"), element("pre", sql));
        const details = element("details");
        details.open = response.status !== "PASSED";
        details.append(element("summary", "校验证据"), element("pre", JSON.stringify(evidence, null, 2)));
        result.append(details);
      } catch (error) {
        if (error.status === 409 && inputRevision) clearInspection();
        status.textContent = "本次验证未完成。";
        throw error;
      } finally {
        submit.disabled = false;
        source.disabled = false;
        rightSource.disabled = false;
        contract.disabled = false;
        candidate.disabled = false;
      }
    });
  };
}

async function drawView() {
  workflow.hidden = currentView !== "workflow";
  dataset.hidden = ["workflow", "agent"].includes(currentView);
  agentPanel.hidden = currentView !== "agent";
  if (currentView === "workflow") return drawWorkflow();
  stopWatching();
  if (currentView === "agent") {
    if (!agentFrame.hasAttribute("src")) loadAgent();
    return;
  }
  if (currentView === "scripts") return drawScripts();
  if (currentView === "analysis") return drawBusinessAttribution();
  if (currentView === "repair-knowledge") return drawRepairKnowledge();
  if (currentView === "contract-runner") return drawContractRunner();
  const retailQuality = currentView === "quality" && assetProject === "retail";
  const views = {
    assets: { path: `/v1/assets?${new URLSearchParams({ project_id: assetProject, offset: assetOffset, limit: assetPageSize, search: assetSearch })}`,
      title: "数据资产", columns: ["表", "字段", "版本", "血缘"],
      data: item => [item.name, Object.keys(item.columns).join("、"), {
        source: "固定源库", candidate: "候选", dbt_candidate: "dbt 候选", dbt_validated: "dbt 门禁通过", dbt_prepared: "全仓处理",
        dbt_diagnostic: "dbt 门禁诊断",
      }[item.mode] || item.mode] },
    quality: retailQuality
      ? { path: "/v1/quality/retail/details?prepared=true", title: "Retail 全仓处理结果", columns: ["模型或节点", "规则与字段", "状态", "详情"],
          data: item => [item.model || item.unique_id, [item.rule, item.column].filter(Boolean).join(" · "), item.status, item.message] }
      : { path: "/v1/quality/runs", title: "质量检查", columns: ["运行", "状态", "检查结果"],
      data: item => [item.proposed_corrections?.length && !item.release_eligible ? "候选验证" : "发布门禁", item.status,
        item.quality.filter(rule => rule.violations).map(rule => `${rule.id} (${rule.violations})`).join("、") || "全部通过"] },
    semantics: { path: "/v1/semantic/models", title: "业务语义", columns: ["数据源", "模型", "验证"],
      data: item => [item.datasource, item.model, item.status] },
    jobs: { path: "/v1/jobs", title: "调度运行", columns: ["任务", "执行 ID", "状态", "操作"],
      data: item => [item.job_id, item.run_id, item.retry_of ? `${item.lifecycle_state} · 重试` : item.lifecycle_state] },
    evaluation: { path: "/v1/evaluations", title: "正式测评", columns: ["测试集", "实验组", "运行 ID", "执行结果", "详情"],
      data: item => [item.suite, item.experiment_group || "未登记", item.id, item.returncode === 0 ? "已生成报告" : "执行失败"] },
  };
  const view = views[currentView];
  const payload = await request(view.path).then(r => r.json());
  const rows = retailQuality ? payload.issues : payload;
  const table = element("table");
  const head = element("tr");
  for (const label of view.columns) head.append(element("th", label));
  table.append(head);
  const displayed = retailQuality ? [] : rows;
  const impact = element("div");
  for (const item of displayed) {
    const row = element("tr");
    for (const value of view.data(item)) row.append(element("td", value));
    if (currentView === "assets") {
      const action = element("td");
      const column = element("select");
      column.setAttribute("aria-label", `${item.name} 血缘范围`);
      const tableOption = element("option", "整表");
      tableOption.value = "";
      column.append(tableOption);
      for (const name of Object.keys(item.columns)) {
        column.append(element("option", name));
      }
      const button = element("button", "查询影响", "secondary");
      const projectId = assetProject;
      const registered = element("button", "登记版本", "secondary");
      registered.onclick = () => safe(async () => {
        const id = `${projectId}/${projectId}/${item.name.toLowerCase().replace(".", "/")}`;
        const params = new URLSearchParams({project_id: projectId, asset_id: id});
        const versions = await request(`/v1/assets/registry?${params}`).then(r => r.json());
        impact.replaceChildren(element("h3", item.name), versions.length
          ? resultTable(["版本", "类型", "粒度", "质量状态"], versions.map(version => [
            version.version.slice(0, 12), version.kind === "SOURCE" ? "源表" : "模型",
            version.grain?.join("、") || "待登记",
            {BUILT: "已构建", VALIDATED: "已校验", NOT_EVALUATED: "未测评"}[version.quality_status],
          ]))
          : element("p", "暂无已登记版本"));
      });
      const profile = element("button", "查看画像", "secondary");
      profile.onclick = () => safe(async () => {
        const params = new URLSearchParams({ project_id: projectId, asset_id: item.name });
        const result = await request(`/v1/assets/profile?${params}`).then(r => r.json());
        drawAssetProfile(impact, result);
      });
      button.onclick = () => safe(async () => {
        const params = new URLSearchParams({ project_id: projectId, asset_id: item.name });
        if (column.value) params.set("column", column.value);
        const result = await request(`/v1/lineage/impact?${params}`).then(r => r.json());
        const label = result.column ? `${result.asset}.${result.column}` : result.asset;
        const details = element("ul");
        for (const target of result.downstream) details.append(element("li", target));
        impact.replaceChildren(element("h3", label), result.downstream.length ? details : element("p", "未登记下游依赖"));
        if (result.unresolved?.length) {
          impact.append(element("p", `来源待核实的字段 · ${result.unresolved.join("、")}`));
        }
        if (result.impacted_metrics?.length) {
          impact.append(element("h4", "受影响的指标"), resultTable(["模型", "指标"], result.impacted_metrics.map(item =>
            [item.model, item.metric])));
        }
        if (result.related_jobs?.length) impact.append(element("p", `关联作业 · ${result.related_jobs.join("、")}`));
        if (result.repair_steps?.length) {
          const steps = element("ul");
          for (const step of result.repair_steps) steps.append(element("li", step));
          impact.append(element("h4", "修订建议"), steps);
        }
        impact.scrollIntoView({ block: "nearest" });
      });
      action.append(column, button, profile, registered);
      row.append(action);
    }
    if (currentView === "jobs") {
      const action = element("td");
      if (["candidate", "published"].includes(item.mode)) {
        const refresh = element("button", "刷新状态", "secondary");
        refresh.onclick = () => safe(async () => {
          await request(`/v1/jobs/${item.id}/refresh`, { method: "POST" });
          await drawView();
        });
        action.append(refresh);
      }
      if (item.mode === "candidate" && item.retry_of && item.lifecycle_state === "SUCCESS") {
        const recovery = element("button", "查看恢复证据", "secondary");
        recovery.onclick = () => safe(async () => {
          const result = await request(`/v1/jobs/${item.id}/recovery`).then(r => r.json());
          impact.replaceChildren(element("h3", "故障恢复"),
            resultTable(["失败运行", "成功重试", "重试说明"],
              [[result.failed_run_id, result.successful_run_id, result.retry_reason]]));
          for (const diagnosis of result.diagnoses) {
            impact.append(element("h4", `${diagnosis.task_id} · ${diagnosis.category}`));
            if (diagnosis.evidence.length) impact.append(element("pre", diagnosis.evidence.join("\n")));
          }
          if (result.successful_tasks.length) impact.append(element("p", `通过任务 · ${result.successful_tasks.join("、")}`));
          impact.scrollIntoView({ block: "nearest" });
        });
        action.append(recovery);
      }
      if (item.lifecycle_state === "FAILED") {
        const diagnose = element("button", "查看失败诊断", "secondary");
        diagnose.onclick = () => safe(async () => {
          const data = await request(`/v1/jobs/${item.id}/diagnostic`).then(response => response.json());
          impact.replaceChildren(element("h3", data.run_id));
          if (!data.failures.length) impact.append(element("p", "运行中暂无可诊断的失败任务。"));
          for (const failure of data.failures) {
            impact.append(element("h4", `${failure.task_id} · ${failure.category}`));
            if (failure.evidence.length) impact.append(element("pre", failure.evidence.join("\n")));
            if (failure.repair_draft) impact.append(element("p", failure.repair_draft));
          }
          impact.scrollIntoView({ block: "nearest" });
        });
        action.append(diagnose);
        if (item.mode === "candidate") {
          const retry = element("button", "重试候选", "secondary");
          retry.onclick = () => {
            const form = element("form", undefined, "artifacts");
            const reason = element("input");
            reason.setAttribute("aria-label", "候选重试原因");
            reason.placeholder = "填写已处理的问题或重试原因";
            reason.required = true;
            reason.maxLength = 500;
            const submit = element("button", "提交候选重试", "secondary");
            form.append(reason, submit);
            form.onsubmit = event => {
              event.preventDefault();
              safe(async () => {
                const message = reason.value.trim();
                if (!message) throw new Error("请填写重试原因");
                const key = `data-agent-job-retry-${item.id}-${message}`;
                const id = sessionStorage.getItem(key) || crypto.randomUUID();
                sessionStorage.setItem(key, id);
                submit.disabled = true;
                try {
                  await request(`/v1/jobs/${item.id}/retry`, {
                    method: "POST",
                    body: JSON.stringify({ reason: message }),
                    headers: { "Idempotency-Key": id },
                  });
                  sessionStorage.removeItem(key);
                  await drawView();
                } finally {
                  submit.disabled = false;
                }
              });
            };
            impact.replaceChildren(element("h3", `重试 ${item.run_id}`), form);
            reason.focus();
          };
          action.append(retry);
        }
      }
      row.append(action);
    }
    if (currentView === "evaluation") {
      const cell = row.insertCell();
      const details = element("button", "查看测评", "secondary");
      details.onclick = () => safe(() => drawEvaluationRun(impact, item.id));
      cell.append(details);
    }
    table.append(row);
  }
  const total = retailQuality ? Object.values(payload.statuses).reduce((sum, count) => sum + count, 0) : rows.length;
  dataset.replaceChildren(element("h2", view.title), total ? table : element("p", "暂无实际运行记录"));
  if (retailQuality && total) {
    const passed = (payload.statuses.success || 0) + (payload.statuses.pass || 0);
    table.before(element("p", `${passed} / ${total} 个模型执行成功`));
    if (!rows.length) table.hidden = true;
    dataset.append(drawRetailQualityPage(table, rows, view));
  }
  if (currentView === "quality") dataset.append(qualityRulePanel(assetProject));
  if (["assets", "quality"].includes(currentView)) {
    const label = element("label", "工作区");
    const select = element("select");
    for (const [value, text] of [["lever", "Lever 招聘"], ["retail", "Retail 零售"]]) {
      const option = element("option", text);
      option.value = value;
      select.append(option);
    }
    select.value = assetProject;
    select.onchange = () => safe(async () => { assetProject = select.value; assetOffset = 0; await drawView(); });
    label.append(select);
    dataset.insertBefore(label, dataset.children[1]);
  }
  if (currentView === "assets") {
    const filter = element("form");
    const input = element("input");
    input.type = "search";
    input.value = assetSearch;
    input.placeholder = "按表名筛选";
    input.setAttribute("aria-label", "按表名筛选");
    filter.append(input, element("button", "筛选", "secondary"));
    filter.onsubmit = event => {
      event.preventDefault();
      safe(async () => { assetSearch = input.value.trim(); assetOffset = 0; await drawView(); });
    };
    dataset.insertBefore(filter, dataset.children[2] || null);
    const pages = element("div", undefined, "artifacts");
    for (const [text, delta, disabled] of [
      ["上一页", -assetPageSize, assetOffset === 0],
      ["下一页", assetPageSize, rows.length < assetPageSize],
    ]) {
      const button = element("button", text, "secondary");
      button.disabled = disabled;
      button.onclick = () => safe(async () => { assetOffset += delta; await drawView(); });
      pages.append(button);
    }
    dataset.append(pages, impact);
  }
  if (currentView === "semantics") {
    const metricForm = element("form", undefined, "release-panel");
    const source = element("select");
    source.setAttribute("aria-label", "指标数据源");
    for (const [value, title] of [["lever", "Lever 源需求数"], ["retail", "Retail 源仓库数"]]) {
      const option = element("option", title);
      option.value = value;
      source.append(option);
    }
    const grouping = element("select");
    grouping.setAttribute("aria-label", "指标分组方式");
    grouping.add(new Option("汇总", "false"));
    grouping.add(new Option("按业务维度分组", "true"));
    const results = element("div");
    metricForm.append(source, grouping, element("button", "查询来源指标", "secondary"), results);
    metricForm.onsubmit = event => {
      event.preventDefault();
      safe(async () => {
        const params = new URLSearchParams({ project_id: source.value, grouped: grouping.value });
        const result = await request(`/v1/semantic/metric?${params}`).then(response => response.json());
        results.replaceChildren(resultTable(result.columns, result.rows.map(row => result.columns.map(name => row[name]))));
      });
    };
    dataset.append(metricForm);
    const check = element("button", "Wren 对账 Lever 候选 marts", "secondary");
    check.type = "button";
    check.onclick = () => safe(async () => {
      const result = await request("/v1/semantic/wren/plan", {
        method: "POST",
        body: JSON.stringify({ dataset: "candidate", case: grouping.value === "true" ? "by_status" : "overall" }),
      }).then(response => response.json());
      const message = { MATCH: "Wren 与 Dosi 的结果一致", MISMATCH: "Wren 与 Dosi 的结果存在差异",
        UNSUPPORTED: "该查询继续使用 Dosi" }[result.status];
      results.replaceChildren(element("p", message));
      if (result.columns) {
        const sql = element("details");
        sql.append(element("summary", "查看 Wren 执行计划"), element("pre", result.planned_sql));
        results.append(resultTable(result.columns, result.rows), sql);
      }
    });
    metricForm.insertBefore(check, results);
    const board = element("a", "打开 Superset 招聘候选看板");
    board.href = "/boards/lever";
    board.target = "_blank";
    board.rel = "noopener";
    dataset.append(board);
    const history = element("div");
    const open = element("button", "审核当前数据源的语义与知识", "secondary");
    open.onclick = () => safe(() => drawReviewPanel(history, source.value));
    source.onchange = () => history.replaceChildren();
    dataset.append(open, history);
  }
  if (currentView === "jobs") {
    dataset.append(impact);
    const actions = element("div", undefined, "artifacts");
    for (const [project, text] of [["lever", "运行 Lever 候选作业"], ["retail", "运行 Retail 仓库联调"]]) {
      const start = element("button", text, "secondary");
      start.onclick = () => safe(async () => {
        start.disabled = true;
        try {
          const storageKey = `data-agent-candidate-${project}`;
          const requestId = sessionStorage.getItem(storageKey) || crypto.randomUUID();
          sessionStorage.setItem(storageKey, requestId);
          await request(`/v1/jobs/candidate/${project}`, {
            method: "POST", headers: { "Idempotency-Key": requestId },
          });
          sessionStorage.removeItem(storageKey);
          await drawView();
        } finally {
          start.disabled = false;
        }
      });
      actions.append(start);
    }
    const sync = element("button", "同步每日作业", "secondary");
    sync.onclick = () => safe(async () => {
      await request("/v1/jobs/sync", { method: "POST" });
      await drawView();
    });
    actions.append(sync);
    dataset.insertBefore(actions, dataset.children[1]);
  }
  if (currentView === "evaluation") {
    if (!rows.length) dataset.append(element("p", "暂无正式测评记录"));
    dataset.append(impact);
    await drawEvaluationRequests(dataset, impact);
  }
}

function loadAgent() {
  const path = `/agent/${agentProject.value}`;
  document.getElementById("agent-open").href = path;
  agentFrame.src = path;
}

agentProject.onchange = loadAgent;
document.getElementById("login").onsubmit = event => { event.preventDefault(); stopWatching(); safe(drawView); };
document.getElementById("refresh").onclick = () => safe(drawWorkflow);
const workflowForm = document.getElementById("create");
workflowForm.elements.project_id.onchange = () => {
  const mode = workflowForm.elements.mode;
  const selectedMode = mode.selectedOptions[0];
  const lever = workflowForm.elements.project_id.value === "lever";
  for (const option of mode.options) {
    if (option.value === "candidate") {
      option.text = lever ? "候选验证" : "Retail 跨域开发联调";
      continue;
    }
    option.hidden = option.disabled = option.value.startsWith("retail_") === lever;
  }
  if (!lever && (selectedMode?.disabled || selectedMode?.value === "candidate")) mode.value = "retail_prepare";
  if (lever && selectedMode?.disabled) mode.value = "candidate";
};
workflowForm.elements.project_id.onchange();
workflowForm.onsubmit = event => {
  event.preventDefault();
  safe(async () => {
    const body = Object.fromEntries(new FormData(event.target));
    const response = await request("/v1/workflows", { method: "POST", body: JSON.stringify(body) }).then(r => r.json());
    selected = response.workflow_id;
    await drawWorkflow();
  });
};
for (const button of document.querySelectorAll("[data-view]")) {
  button.onclick = () => safe(async () => {
    for (const other of document.querySelectorAll("[data-view]")) other.removeAttribute("aria-current");
    button.setAttribute("aria-current", "page");
    currentView = button.dataset.view;
    await drawView();
  });
}
if (window.location.hash === "#analysis") {
  document.querySelector('[data-view="analysis"]').click();
} else if (window.location.hash === "#contract-runner") {
  document.querySelector('[data-view="contract-runner"]').click();
}
