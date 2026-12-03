"use strict";

/* Session management reads all open transactions, including idle read-only transactions.
   Metadata lock owners are proven from the node's lock table. KILL text is revalidated, never executed here. */

const SESSION_KIND_LABEL = { mdl_blocker: "持锁阻塞", long_running: "语句运行过久", lock_wait: "等待锁", long_trx: "事务过长", idle_trx: "未提交事务" };
const MONGO_KIND_LABEL = { long_running: "操作运行过久" };
const SESSION_KIND_HINT = {
  mdl_blocker: "锁明细证实：此连接持有冲突的表结构锁，正在阻塞其他连接",
  long_running: "语句执行超过阈值（默认 30 秒）",
  lock_wait: "当前状态或锁明细证实正在等锁，不受时长阈值限制",
  long_trx: "事务持续超过阈值（默认 30 秒）",
  idle_trx: "事务开启后超过阈值（默认 10 秒）没再执行语句，可能漏了 COMMIT",
};
const SESSION_TABS = [["abnormal", "异常会话"], ["active", "活跃会话"], ["all", "全部会话"]];
const SESSION_PAGE_SIZE = 100;
const SESSION_REFRESH_MS = 4_000;
const SESSION_DAS_REFRESH_MS = 30_000;
const SESSION_ERROR_TEXT = {
  DAS_PERMISSION_DENIED: "没有读取 DAS 会话的权限",
  DAS_THROTTLED: "DAS 限流，稍后再刷新",
  DAS_TIMEOUT: "DAS 会话快照超时",
  DAS_UNREACHABLE: "DAS 不可达",
  DAS_FAILED: "DAS 读取失败",
};

const sessionsState = {
  initialized: false,
  autoLoaded: false,
  watch: null,
  instanceHtml: "",
  nodeHtml: "",
  mode: "live",
  data: null,
  history: null,
  retention: null,
  tab: "abnormal",
  filters: { q: "", user: "", client: "", database: "", minSeconds: 0 },
  sort: "seconds",
  page: 0,
  selected: new Set(),
  expanded: new Set(),
  killMode: "connection",
  kill: null,
  killRequest: null,
  sqlDetail: null,
  mongo: [],
};

function sessionIsMongo(instanceId) {
  return String(instanceId || "").startsWith("dds-");
}

// 当前列表是不是 MongoDB 的：以读回来的数据为准，还没读时看下拉框
function sessionsMongoView() {
  const source = sessionsState.mode === "history" ? sessionsState.history : sessionsState.data;
  return sessionIsMongo(source?.instance_id ?? $("#sessions-instance")?.value);
}

function sessionKindLabel(kind, mongo = sessionsMongoView()) {
  return (mongo ? MONGO_KIND_LABEL[kind] : null) || SESSION_KIND_LABEL[kind] || kind;
}

// 列名：MongoDB 一行是一个操作，「用户」位置放驱动、「库」放集合、「命令 / 状态」放操作 / 执行计划、SQL 放命令文档
function sessionLabels(mongo = sessionsMongoView()) {
  return mongo
    ? { id: "opid", user: "驱动", client: "来源", database: "集合", command: "操作 / 计划", sql: "命令", byUser: "按驱动", byDatabase: "按集合" }
    : { id: "会话 ID", user: "用户", client: "来源", database: "库", command: "命令 / 状态", sql: "SQL", byUser: "按用户", byDatabase: "按数据库" };
}

/* ---------------------------- 小工具 ---------------------------- */

function sessionSeconds(value) {
  const seconds = Math.max(0, Math.round(Number(value) || 0));
  if (seconds < 60) return `${seconds} 秒`;
  return humanMicros(seconds * 1_000_000);
}

function sessionKey(row) {
  return `${row.node_id}:${row.session_id}`;
}

function sessionTimeText(us) {
  return us ? formatTime(us, true) : "—";
}

function sessionNodeChip(node) {
  const role = node.role ? `<span class="chip role-${escapeHtml(node.role)}">${escapeHtml(nodeRoleText(node.role))}</span>` : "";
  const zone = nodeZoneText(node.zone);
  const id = String(node.node_id || "");
  return `<span class="session-node"><code title="${escapeHtml(id)}">…${escapeHtml(id.slice(-8))}</code> ${role}${zone ? ` <span class="muted">${escapeHtml(zone)}</span>` : ""}</span>`;
}

function sessionKindChips(row) {
  const chips = (row.kinds || []).map((kind) => `<span class="chip warn" title="${escapeHtml(sessionsMongoView() ? "操作已运行超过阈值（默认 30 秒）" : SESSION_KIND_HINT[kind] || "")}">${escapeHtml(sessionKindLabel(kind))}</span>`);
  if (row.holder && row.holder_basis === "metadata_locks") {
    const objects = [...new Set((row.blocking || []).map(b => `${b.schema}.${b.table}`))].join("、");
    chips.push(`<span class="chip session-holder" title="${escapeHtml(objects)}：已授予的锁正在阻塞其他连接">已证实持锁</span>`);
  } else if (row.holder) {
    chips.push('<span class="chip" title="旧版历史的时长推断，不是锁关系证据">历史候选</span>');
  }
  if (row.protected) chips.push(`<span class="chip" title="${escapeHtml(row.protected)}：不生成 ${sessionsMongoView() ? "killOp" : "KILL"} 语句">受保护</span>`);
  return chips.join(" ");
}

function sessionRows(data) {
  return (data?.nodes || []).filter((node) => node.status === "ok").flatMap((node) =>
    (node.sessions || []).map((row) => ({ ...row, node_id: node.node_id, role: node.role, zone: node.zone, observed_at_us: node.observed_at_us })));
}

function sessionInTab(row, tab) {
  if (tab === "abnormal") return (row.kinds || []).length > 0 || Boolean(row.holder);
  if (tab === "active") return Boolean(row.active);
  return true;
}

function sessionMatches(row, filters) {
  if (filters.user && row.user !== filters.user) return false;
  if (filters.client && row.client !== filters.client) return false;
  if (filters.database && row.database !== filters.database) return false;
  if (filters.minSeconds && Number(row.seconds || 0) < filters.minSeconds) return false;
  const q = String(filters.q || "").trim().toLowerCase();
  if (!q) return true;
  return [row.user, row.client, row.database, row.sql, row.state, row.command, row.session_id, row.node_id, row.connection].some((value) => String(value ?? "").toLowerCase().includes(q));
}

function sessionSorted(rows, sort) {
  const by = { seconds: (r) => Number(r.seconds || 0), trx: (r) => Number(r.trx_seconds || 0), id: (r) => Number(r.session_id || 0) };
  const pick = by[sort] || by.seconds;
  return [...rows].sort((a, b) => (Boolean(b.holder) - Boolean(a.holder)) || ((b.kinds || []).length > 0) - ((a.kinds || []).length > 0) || pick(b) - pick(a)
    || String(a.node_id).localeCompare(String(b.node_id)) || Number(a.session_id || 0) - Number(b.session_id || 0));
}

function sessionVisible() {
  const rows = sessionRows(sessionsState.data).filter((row) => sessionInTab(row, sessionsState.tab) && sessionMatches(row, sessionsState.filters));
  return sessionSorted(rows, sessionsState.sort);
}

function sessionPage() {
  const visible = sessionVisible();
  const pages = Math.max(1, Math.ceil(visible.length / SESSION_PAGE_SIZE));
  sessionsState.page = Math.min(sessionsState.page, pages - 1);
  return { visible, pages, rows: visible.slice(sessionsState.page * SESSION_PAGE_SIZE, (sessionsState.page + 1) * SESSION_PAGE_SIZE) };
}

/* ---------------------------- 概览与统计 ---------------------------- */

function sessionTotals(data) {
  const ok = (data?.nodes || []).filter((node) => node.status === "ok");
  const sum = (pick) => ok.reduce((total, node) => total + Number(pick(node) || 0), 0);
  const kinds = {};
  for (const kind of Object.keys(SESSION_KIND_LABEL)) kinds[kind] = sum((node) => node.overview?.kinds?.[kind]);
  return {
    nodes: ok.length,
    total: sum((node) => node.overview?.total),
    running: sum((node) => node.overview?.running),
    active: sum((node) => node.overview?.active),
    abnormal: sum((node) => node.overview?.abnormal),
    longest: ok.reduce((peak, node) => Math.max(peak, Number(node.overview?.max_active_seconds || 0)), 0),
    kinds,
  };
}

function sessionSummaryHtml(data) {
  const totals = sessionTotals(data);
  const mongo = sessionsMongoView();
  const kindHint = Object.entries(totals.kinds).filter(([, count]) => count).map(([kind, count]) => `${sessionKindLabel(kind, mongo)} ${humanCount(count)}`).join(" · ");
  const tiles = statTiles([
    { label: mongo ? "异常操作" : "异常会话", value: humanCount(totals.abnormal), hint: kindHint || (mongo ? "没有异常操作" : "没有异常会话") },
    mongo ? { label: "运行中操作", value: humanCount(totals.running), hint: "currentOp 里 active 的操作" }
      : { label: "运行中会话", value: humanCount(totals.running), hint: `活跃（含未结束事务）${humanCount(totals.active)}` },
    mongo ? { label: "连接与操作", value: humanCount(totals.total), hint: `${humanCount(totals.nodes)} 个成员 · 含空闲连接和后台线程` }
      : { label: "会话总数", value: humanCount(totals.total), hint: `${humanCount(totals.nodes)} 个节点` },
    { label: "运行中最长", value: sessionSeconds(totals.longest) },
  ]);
  const rows = (data?.nodes || []).map((node) => {
    if (node.status !== "ok") {
      const pending = node.status === "pending";
      const reason = pending ? "读取中…" : SESSION_ERROR_TEXT[node.code] || node.message || node.code || "读取失败";
      return [sessionNodeChip(node), '<span class="muted">—</span>', "—", "—", "—", "—", `<span class="chip${pending ? "" : " warn"}" title="${escapeHtml(node.message || "")}">${escapeHtml(reason)}</span>`];
    }
    const overview = node.overview || {};
    const holders = node.holders || {};
    const waiting = holders.waiters ? ` <span class="chip warn" title="有会话在等锁，最久已等 ${escapeHtml(sessionSeconds(holders.oldest_wait_s))}">${humanCount(holders.waiters)} 个在等锁</span>` : "";
    return [sessionNodeChip(node), humanCount(overview.total), humanCount(overview.running), humanCount(overview.active),
      `<strong>${humanCount(overview.abnormal)}</strong>${waiting}`, sessionSeconds(overview.max_active_seconds),
      `${escapeHtml(sessionTimeText(node.observed_at_us))}${node.cached ? ' <span class="muted">（缓存）</span>' : ""}`];
  });
  return `${tiles}${analyticsTable(mongo ? ["成员", "连接与操作", "运行中", "活跃", "异常", "运行中最长", "快照时间 / 状态"]
    : ["节点", "会话总数", "运行中", "活跃", "异常", "运行中最长", "快照时间 / 状态"], rows, "没有节点")}`;
}

function sessionHolderHtml(data) {
  const nodes = (data?.nodes || []).filter(n => n.status === "ok" && n.holders?.waiters);
  if (!nodes.length) return "";
  const lines = nodes.map(node => {
    const h = node.holders;
    const detail = h.status === "ok" ? `已证实 ${humanCount(h.confirmed || 0)} 个持锁连接。`
      : `锁关系${h.status === "partial" ? "不完整" : "未取得"}，不按时长猜持锁者。`;
    return `<li>${sessionNodeChip(node)}：${humanCount(h.waiters)} 个等待，最长 ${escapeHtml(sessionSeconds(h.oldest_wait_s))}；${detail}</li>`;
  });
  const roots = sessionRows(data).filter(r => r.holder && r.holder_basis === "metadata_locks" && !r.protected);
  return `<div class="notice warning compact-notice session-holders"><div><strong>先解除持锁阻塞</strong>
    <ul class="session-holder-list">${lines.join("")}</ul>
    <span>空闲读事务也会占锁；复制线程和排队查询不是应优先结束的连接。</span>
    ${roots.length ? `<button type="button" class="button primary compact" data-session-unblock title="重新核对真实持锁者，只生成 KILL CONNECTION，不执行">生成解锁语句（${humanCount(roots.length)}）</button>` : ""}</div></div>`;
}

function sessionStatsHtml(data) {
  const merged = { user: new Map(), client: new Map(), database: new Map() };
  for (const node of (data?.nodes || []).filter((item) => item.status === "ok")) {
    for (const dimension of Object.keys(merged)) {
      for (const row of node.stats?.[dimension] || []) {
        const entry = merged[dimension].get(row.key) || { key: row.key, total: 0, active: 0, abnormal: 0 };
        entry.total += row.total; entry.active += row.active; entry.abnormal += row.abnormal;
        merged[dimension].set(row.key, entry);
      }
    }
  }
  const labels = sessionLabels();
  const titles = { user: [labels.byUser, "user"], client: ["按访问来源", "client"], database: [labels.byDatabase, "database"] };
  const blocks = Object.entries(titles).map(([dimension, [title, field]]) => {
    const rows = [...merged[dimension].values()].sort((a, b) => b.abnormal - a.abnormal || b.active - a.active || b.total - a.total || String(a.key).localeCompare(String(b.key))).slice(0, 12);
    const picked = sessionsState.filters[field];
    const body = rows.map((row) => `<tr class="session-stat-row${picked === row.key ? " is-picked" : ""}" data-session-filter="${field}" data-session-value="${escapeHtml(row.key)}" title="点击只看这个${title.slice(1)}">
      <td>${field === "client" && row.key ? ipCell(row.key) : escapeHtml(row.key || "（空）")}</td><td>${humanCount(row.total)}</td><td>${humanCount(row.active)}</td><td>${row.abnormal ? `<strong>${humanCount(row.abnormal)}</strong>` : "0"}</td></tr>`).join("");
    return `<div class="session-stat"><h3>${title}</h3><div class="table-wrap"><table class="data-table analytics-table"><thead><tr><th>${escapeHtml(title.slice(1))}</th><th>总数</th><th>活跃</th><th>异常</th></tr></thead><tbody>${body || '<tr><td colspan="4" class="muted">无</td></tr>'}</tbody></table></div></div>`;
  });
  return `<div class="session-stats">${blocks.join("")}</div>`;
}

/* ---------------------------- 会话列表 ---------------------------- */

function sessionSqlWarning(row) {
  if (row.sql_truncated || Number(row.sql_chars) > Array.from(String(row.sql || "")).length) return "文本已截断";
  if (row.sql_chars == null) return "旧版记录可能截断";
  return "";
}

function showSessionSql(row) {
  if (!row) return;
  sessionsState.sqlDetail = String(row.sql || "");
  const warning = sessionSqlWarning(row);
  $("#detail-title").textContent = sessionsMongoView() ? "会话命令原文" : "会话 SQL 原文";
  $("#detail-body").innerHTML = `<p class="analytics-note">${escapeHtml(warning || "已保存上游返回的全部文本")} · ${humanCount(Array.from(sessionsState.sqlDetail).length)} 字符。上游未返回的部分无法补齐。</p>
    <textarea class="session-kill-text session-sql-text" readonly rows="16" spellcheck="false" aria-label="会话原文">${escapeHtml(sessionsState.sqlDetail)}</textarea>
    <div class="session-kill-actions"><button type="button" class="button primary compact" data-session-copy-sql>复制原文</button></div>`;
  $("#detail-body").querySelector?.("[data-session-copy-sql]")?.addEventListener("click", copySessionSql);
  showDetailDrawer();
}

// The async clipboard API exists only on https and localhost, and this page is served over plain http: there a copy selects the
// read-only textarea and asks the browser to copy the selection. When the browser refuses, the text stays selected for Ctrl+C.
async function copyText(text, area) {
  if (typeof navigator !== "undefined" && navigator.clipboard?.writeText) {
    try { await navigator.clipboard.writeText(text); return true; } catch (_) { /* fall back to the selection */ }
  }
  if (!area) return false;
  try {
    area.focus?.();
    area.select();
    area.setSelectionRange?.(0, String(text).length);
    return Boolean(document.execCommand?.("copy"));
  } catch (_) { return false; }
}

async function copySessionSql() {
  const text = sessionsState.sqlDetail;
  if (text == null) return;
  if (await copyText(text, $("textarea.session-sql-text"))) toast("已复制原文", "success");
  else toast("复制失败，请手动选中文本复制", "error", 6000);
}

function sessionRowHtml(row) {
  const key = sessionKey(row);
  const picked = sessionsState.selected.has(key);
  const flagged = (row.kinds || []).length > 0 || row.holder;
  const sql = String(row.sql || "");
  const held = [...new Set((row.blocking || []).map(b => `${b.schema}.${b.table}`))];
  const lockDetail = held.length ? `<div class="analytics-note">持锁表：${held.map(escapeHtml).join("、")}<br>阻塞连接：${[...new Set(row.blocking.map(b => b.waiting_session_id))].map(escapeHtml).join("、")}</div>` : "";
  const open = sessionsState.expanded.has(key);
  const shown = open ? sql : sql.replace(/\s+/g, " ").slice(0, 120);
  const more = sql.length > 120 || row.sql_chars > sql.length;
  const mongo = sessionsMongoView();
  const trx = mongo ? "" : `<td>${row.trx_seconds ? `${escapeHtml(sessionSeconds(row.trx_seconds))}` : '<span class="muted">—</span>'}</td>`;
  const id = mongo && row.connection ? `${escapeHtml(row.session_id ?? "—")}<br><span class="muted">${escapeHtml(row.connection)}</span>` : escapeHtml(row.session_id ?? "—");
  return `<tr class="session-row${flagged ? " is-flagged" : ""}${picked ? " is-picked" : ""}">
    <td class="session-check"><input type="checkbox" data-session-pick="${escapeHtml(key)}" aria-label="选择会话 ${escapeHtml(row.session_id)}"${picked ? " checked" : ""}${row.protected ? ` disabled title="${escapeHtml(row.protected)}：不生成 ${sessionsMongoView() ? "killOp" : "KILL"} 语句"` : ""}></td>
    <td>${sessionNodeChip(row)}</td>
    <td>${id}</td>
    <td>${escapeHtml(row.user)}</td><td>${ipCell(row.client)}</td><td>${escapeHtml(row.database)}</td>
    <td>${escapeHtml(row.command)}${row.state ? `<br><span class="muted">${escapeHtml(row.state)}</span>` : ""}</td>
    <td>${escapeHtml(sessionSeconds(row.seconds))}</td>${trx}
    <td>${sessionKindChips(row) || '<span class="muted">—</span>'}</td>
    <td class="session-sql">${sql ? `<button type="button" class="slow-sql-link" data-session-sql="${escapeHtml(key)}" title="${more || open ? "点击展开 / 收起" : ""}"><code class="sql-cell${open ? " is-open" : ""}">${escapeHtml(shown)}</code></button><button type="button" class="button ghost compact" data-session-show-sql="${escapeHtml(key)}" title="查看及复制上游原文">原文</button>${sessionSqlWarning(row) ? `<span class="chip warn">${escapeHtml(sessionSqlWarning(row))}</span>` : ""}` : `<span class="muted">${row.holder ? '空闲事务仍占锁' : '—'}</span>`}${lockDetail}</td>
  </tr>`;
}

function sessionListParts() {
  const all = sessionRows(sessionsState.data);
  const counts = Object.fromEntries(SESSION_TABS.map(([tab]) => [tab, all.filter((row) => sessionInTab(row, tab)).length]));
  const compact = (sessionsState.data?.nodes || []).filter(node => node.session_scope === "active");
  counts.all += (sessionsState.data?.nodes || []).filter(node => node.status === "ok").reduce((n, node) =>
    n + Math.max(0, Number(node.overview?.listed_total || 0) - node.sessions.length), 0);
  const tabNames = sessionsMongoView() ? { abnormal: "异常操作", active: "运行中操作", all: "全部" } : {};
  const tabs = SESSION_TABS.map(([tab, label]) => `<button type="button" data-session-tab="${tab}" class="${sessionsState.tab === tab ? "is-active" : ""}">${tabNames[tab] || label} ${humanCount(counts[tab])}</button>`).join("");
  const { visible, pages, rows: pageRows } = sessionPage();
  // A pick belongs to the list on screen. A session this page does not show (another tab or filter, another page, or a refresh
  // that moved it) is dropped here, so the count, the header box and the KILL text all read the same set.
  const shown = new Set(pageRows.filter((row) => !row.protected).map(sessionKey));
  for (const key of [...sessionsState.selected]) if (!shown.has(key)) sessionsState.selected.delete(key);
  const selectable = [...shown];
  const pickedHere = selectable.filter((key) => sessionsState.selected.has(key)).length;
  const pickAll = `<input type="checkbox" data-session-pick-all aria-label="全选本页可结束的会话" title="${selectable.length ? `全选 / 取消本页 ${humanCount(selectable.length)} 个可结束的会话` : "本页没有可结束的会话"}"${selectable.length && pickedHere === selectable.length ? " checked" : ""}${pickedHere && pickedHere < selectable.length ? " data-indeterminate" : ""}${selectable.length ? "" : " disabled"}>`;
  const filters = sessionsState.filters;
  const labels = sessionLabels();
  const mongo = sessionsMongoView();
  const chips = ["user", "client", "database"].filter((field) => filters[field]).map((field) =>
    `<button type="button" class="chip session-filter-chip" data-session-clear="${field}" title="取消">${escapeHtml(labels[field])}：${escapeHtml(filters[field])} ×</button>`).join(" ");
  const selected = sessionsState.selected.size;
  const truncated = (sessionsState.data?.nodes || []).some((node) => node.truncated);
  const header = `<div class="section-heading session-list-head"><div class="segmented" id="sessions-tabs" aria-label="会话范围">${tabs}</div>
    <div class="session-actions">
      <div class="session-inline"><label for="sessions-sort">排序</label><select id="sessions-sort"><option value="seconds"${sessionsState.sort === "seconds" ? " selected" : ""}>执行时间</option>${mongo ? "" : `<option value="trx"${sessionsState.sort === "trx" ? " selected" : ""}>事务时长</option>`}<option value="id"${sessionsState.sort === "id" ? " selected" : ""}>${labels.id}</option></select></div>
      <button type="button" class="button secondary compact" data-session-export title="导出当前活跃${mongo ? "操作" : "会话"}（CSV）">导出活跃${mongo ? "操作" : "会话"}</button>
      <button type="button" class="button primary compact" data-session-kill${selected ? "" : " disabled"} title="只生成语句，不在本页执行">${mongo ? "生成 killOp 语句" : "生成 KILL 语句"}${selected ? `（${humanCount(selected)}）` : ""}</button>
    </div></div>`;
  const fields = `<label class="field"><span>关键词</span><input id="sessions-q" type="search" value="${escapeHtml(filters.q)}" placeholder="${mongo ? "驱动 / 来源 / 集合 / 命令 / 计划 / opid / 连接" : "用户 / 来源 / 库 / SQL / 状态 / 会话号"}" autocomplete="off"></label>
      <label class="field"><span>执行时间 ≥（秒）</span><input id="sessions-min" type="number" min="0" step="1" value="${filters.minSeconds || ""}" placeholder="0"></label>`;
  const body = pageRows.length ? `<div class="table-wrap"><table class="data-table analytics-table session-table"><thead><tr><th class="session-check">${pickAll}</th><th>节点</th><th>${labels.id}</th><th>${labels.user}</th><th>${labels.client}</th><th>${labels.database}</th><th>${labels.command}</th><th>执行时间</th>${mongo ? "" : "<th>事务时长</th>"}<th>异常原因</th><th>${labels.sql}</th></tr></thead>
      <tbody>${pageRows.map(sessionRowHtml).join("")}</tbody></table></div>` : `<p class="analytics-empty">${sessionsState.tab === "abnormal" ? `当前快照里没有异常${mongo ? "操作" : "会话"}` : `没有符合条件的${mongo ? "操作" : "会话"}`}。</p>`;
  const pager = pages > 1 ? `<div class="session-pager"><button type="button" class="button secondary compact" data-session-page="-1"${sessionsState.page === 0 ? " disabled" : ""}>上一页</button>
      <span>第 ${sessionsState.page + 1} / ${pages} 页 · 共 ${humanCount(visible.length)} 条</span><button type="button" class="button secondary compact" data-session-page="1"${sessionsState.page >= pages - 1 ? " disabled" : ""}>下一页</button></div>` : "";
  const note = truncated ? '<p class="analytics-note">某些节点的会话太多，列表只保留异常会话、持锁会话和各自最长的一部分；上面的统计覆盖全部会话。</p>' : "";
  const loading = sessionsState.tab === "all" && compact.length ? '<p class="analytics-note">正在读全部会话，先显示已读到的会话。</p>' : "";
  return {header, fields, chips, results: `${loading}${body}${pager}${note}`};
}

/* ---------------------------- 实时页 ---------------------------- */

function sessionsPrimaryInstance() {
  return state.status?.primaryInstance?.instanceId || "";
}

function sessionInstances() {
  const seen = new Map();
  for (const item of state.status?.slowLogs || []) {
    if (item.instanceId && item.nodeId && !seen.has(item.instanceId)) seen.set(item.instanceId, item.label || item.instanceId);
  }
  // MongoDB 实例来自 /api/sessions/status（成员由服务后台向云上查询，第一次查到之前没有成员）
  for (const item of sessionsState.mongo || []) {
    if (item.instance_id && (item.nodes || []).length && !seen.has(item.instance_id)) seen.set(item.instance_id, `${item.label || item.instance_id}（MongoDB）`);
  }
  for (const item of state.status?.instanceRegistry || []) {
    if (item.engine === 'starrocks') seen.set(item.id, `${item.label}（StarRocks）`);
  }
  return [...seen.entries()];
}

function sessionNodesOf(instanceId) {
  if (sessionIsMongo(instanceId)) {
    const found = (sessionsState.mongo || []).find((item) => item.instance_id === instanceId);
    return (found?.nodes || []).map((node) => ({ nodeId: node.node_id, role: node.role, zone: node.zone }));
  }
  const nodes = new Map();
  for (const item of state.status?.slowLogs || []) {
    if (item.instanceId === instanceId && item.nodeId && !nodes.has(item.nodeId)) nodes.set(item.nodeId, item);
  }
  return [...nodes.values()].sort((a, b) => ((a.role === "primary" ? 0 : a.role === "secondary" ? 1 : 2) - (b.role === "primary" ? 0 : b.role === "secondary" ? 1 : 2)) || String(a.nodeId).localeCompare(String(b.nodeId)));
}

// The status poll calls this every few seconds: a list is only rewritten when its options changed, so an open dropdown stays open.
function syncSessionControls() {
  const instances = sessionInstances();
  const instance = $("#sessions-instance");
  if (instance) {
    const html = instances.map(([id, label]) => `<option value="${escapeHtml(id)}">${escapeHtml(label)}</option>`).join("");
    if (html !== sessionsState.instanceHtml) {
      const keep = instance.value || "";
      const primary = sessionsPrimaryInstance();
      sessionsState.instanceHtml = html;
      instance.innerHTML = html;
      instance.value = [keep, primary, instances[0]?.[0] || ""].find((id) => id && instances.some(([known]) => known === id)) || "";
    }
  }
  const picked = instance?.value || "";
  const node = $("#sessions-node");
  if (node) {
    const items = sessionNodesOf(picked);
    const html = `<option value="">全部节点</option>${items.map((item) =>
      `<option value="${escapeHtml(item.nodeId)}">${escapeHtml([nodeRoleText(item.role), nodeZoneText(item.zone), item.nodeId].filter(Boolean).join(" · "))}</option>`).join("")}`;
    if (html !== sessionsState.nodeHtml) {
      const keep = node.value || "";
      sessionsState.nodeHtml = html;
      node.innerHTML = html;
      node.value = items.some((item) => item.nodeId === keep) ? keep : "";
    }
  }
  // MongoDB 只有「操作运行过久」一种异常：事务两项阈值不适用
  for (const field of $$("[data-session-mysql-only]")) field.hidden = sessionIsMongo(picked);
}

function sessionsLiveVisible() {
  return state.view === "sessions" && sessionsState.mode === "live" && !document.hidden;
}

function stopSessionWatch() {
  const watch = sessionsState.watch;
  if (!watch) return;
  sessionsState.watch = null;
  clearTimeout(watch.paint);
  for (const slot of watch.nodes) {
    clearTimeout(slot.timer);
    slot.controller?.abort();
  }
}

function sessionWatchCurrent(watch) {
  return sessionsState.watch === watch && sessionsLiveVisible() && Boolean($("#sessions-instance")?.value) &&
    watch.query === sessionsQueryString();
}

function queueSessionWatchRender(watch) {
  if (watch.paint != null) return;
  watch.paint = setTimeout(() => {
    watch.paint = null;
    if (!sessionWatchCurrent(watch)) return;
    const nodes = watch.nodes.map(slot => slot.result || {...slot.label, status: "pending"});
    const previous = sessionsState.data;
    const data = {instance_id: watch.instance, engine: "mysql", nodes, partial: nodes.some(n => n.status === "error")};
    // A refresh must not retarget a checked row to a replacement connection with the same id.
    if (sessionsState.selected.size) {
      const oldRows = new Map(sessionRows(previous).filter(r => sessionsState.selected.has(sessionKey(r))).map(r => [sessionKey(r), r]));
      const uuids = snapshot => new Map((snapshot?.nodes || []).map(n => [n.node_id, n.identity?.server_uuid]));
      const oldUuids = uuids(previous), newUuids = uuids(data);
      sessionsState.selected = new Set(sessionRows(data).filter(row => {
        const old = oldRows.get(sessionKey(row));
        if (!old || row.protected) return false;
        if (old.observed_at_us === row.observed_at_us && oldUuids.get(row.node_id) === newUuids.get(row.node_id)) return true;
        return Boolean(row.client_endpoint && newUuids.get(row.node_id) &&
          newUuids.get(row.node_id) === oldUuids.get(row.node_id) &&
          ["user", "client_endpoint", "thread_id", "trx_started", "holder"].every(key => old[key] === row[key]));
      }).map(sessionKey));
    }
    sessionsState.data = data;
    renderSessionsLive();
  }, 0);
}

function readSessionWatchNode(watch, slot) {
  if (!sessionWatchCurrent(watch)) return Promise.resolve();
  if (slot.pending) return slot.pending;
  clearTimeout(slot.timer);
  const query = new URLSearchParams(watch.query);
  query.set("nodeId", slot.label.node_id);
  const compact = sessionsState.tab !== "all";
  if (compact) query.set("scope", "active");
  const started = performance.now();
  const controller = slot.controller = new AbortController();
  slot.pending = (async () => {
    try {
      const data = await api(`/api/sessions?${query}`, {signal: controller.signal});
      const result = data.nodes?.find(n => n.node_id === slot.label.node_id);
      if (data.instance_id !== watch.instance || !result) throw new Error("没有读到所选节点");
      if (sessionWatchCurrent(watch)) slot.result = result;
    } catch (error) {
      if (sessionWatchCurrent(watch)) slot.result = {...slot.label, status: "error", code: error.code, message: error.message};
    }
    if (sessionWatchCurrent(watch)) queueSessionWatchRender(watch);
  })().finally(() => {
    slot.pending = slot.controller = null;
    if (!sessionWatchCurrent(watch)) return;
    const fast = slot.result?.source === "mysql" || slot.result?.code === "SESSION_NODE_BUSY";
    const interval = fast ? SESSION_REFRESH_MS : SESSION_DAS_REFRESH_MS;
    // Healthy nodes have their own timers and do not wait for fallback reads.
    const expand = compact && sessionsState.tab === "all" && slot.result?.session_scope === "active";
    slot.timer = setTimeout(() => readSessionWatchNode(watch, slot), expand ? 0 : Math.max(0, interval - (performance.now() - started)));
  });
  return slot.pending;
}

function syncSessionWatch() {
  const instance = $("#sessions-instance")?.value || "";
  const nodeId = $("#sessions-node")?.value || "";
  const selectedNodes = sessionsLiveVisible() && instance && !sessionIsMongo(instance)
    ? sessionNodesOf(instance).filter(n => !nodeId || n.nodeId === nodeId) : [];
  if (!selectedNodes.length) { stopSessionWatch(); return null; }
  const query = sessionsQueryString();
  const key = JSON.stringify([query, selectedNodes.map(n => n.nodeId)]);
  if (sessionsState.watch?.key === key) return sessionsState.watch;
  stopSessionWatch();
  const watch = sessionsState.watch = {key, query, instance, nodes: selectedNodes.map(n => ({
    label: {node_id: n.nodeId, role: n.role, zone: n.zone},
  }))};
  queueSessionWatchRender(watch);
  for (const slot of watch.nodes) readSessionWatchNode(watch, slot);
  return watch;
}

// Other engines keep the original one-time load.
function maybeAutoLoadSessions() {
  if (syncSessionWatch() || !sessionsLiveVisible() || sessionsState.autoLoaded || !($("#sessions-instance")?.value)) return;
  sessionsState.autoLoaded = true;
  withBusy($("#sessions-refresh"), runSessions, "读取中…").catch((error) => toast(error.message, "error", 6000));
}

// refreshStatus() calls this inside its own try block: a fault on this page must not turn the service indicator red.
function onSessionsStatus() {
  try {
    syncSessionControls();
    if (sessionsState.initialized) maybeAutoLoadSessions();
  } catch (error) {
    console.error("sessions: status sync failed", error);
  }
}

function sessionThresholdQuery(mongo = false) {
  const params = new URLSearchParams();
  const fields = [["#sessions-blocking", "blockingSeconds"], ["#sessions-trx", "trxSeconds"], ["#sessions-idle", "idleTrxSeconds"]];
  for (const [id, name] of mongo ? fields.slice(0, 1) : fields) {
    const value = String($(id)?.value || "").trim();
    if (value) params.set(name, value);
  }
  return params;
}

function sessionsQueryString() {
  const instance = $("#sessions-instance")?.value || "";
  if (!instance) throw new Error("请先选择一个实例");
  const params = sessionThresholdQuery(sessionIsMongo(instance));
  params.set("instance", instance);
  const node = $("#sessions-node")?.value || "";
  if (node) params.set("nodeId", node);
  return params.toString();
}

function sessionSourceText(data) {
  const ok = data.nodes.filter((node) => node.status === "ok");
  const direct = ok.filter((node) => node.source === "mysql" || node.source === "mongo").length;
  const fallback = ok.filter((node) => node.fallback).length;
  const stale = ok.filter((node) => node.stale_seconds != null);
  const parts = [];
  if (direct) parts.push(`${humanCount(direct)} 个节点直连读取`);
  if (fallback) parts.push(`${humanCount(fallback)} 个节点直连失败，已回落 DAS`);
  else if (sessionsState.watch && ok.length > direct) parts.push(`${humanCount(ok.length - direct)} 个节点从 DAS 读取`);
  if (stale.length) parts.push(`${humanCount(stale.length)} 个节点没有直连通道，沿用 ${humanCount(Math.max(...stale.map((node) => Number(node.stale_seconds) || 0)))} 秒前的快照`);
  return parts.length ? ` · ${parts.join("，")}` : "";
}

function renderSessionsLive() {
  const data = sessionsState.data;
  $("#sessions-live").hidden = false;
  $("#sessions-history").hidden = true;
  if (!data) return;
  const current = data.nodes.filter((node) => node.status === "ok" && node.stale_seconds == null);
  const when = Math.min(...(current.length ? current : data.nodes.filter((node) => node.status === "ok")).map((node) => Number(node.observed_at_us) || Infinity));
  const pending = data.nodes.some(node => node.status === "pending");
  const snapshot = Number.isFinite(when) ? `快照时间 ${formatTime(when)}${sessionSourceText(data)}${data.partial ? " · 有节点读取失败" : ""}`
    : pending ? "正在读取节点…" : "没有读到任何节点";
  $("#sessions-meta").textContent = sessionsState.watch ? `实时 · 直连每 ${SESSION_REFRESH_MS / 1000} 秒 · ${snapshot}` : snapshot;
  $("#sessions-summary").innerHTML = sessionSummaryHtml(data);
  $("#sessions-holders").innerHTML = sessionHolderHtml(data);
  $("#sessions-stats").innerHTML = sessionStatsHtml(data);
  renderSessionsList();
}

function sessionListHtml({header, fields, chips, results} = sessionListParts()) {
  return `<div data-session-list-header>${header}</div><div class="session-filters">${fields}<div class="session-filter-chips" data-session-list-chips>${chips}</div></div><div data-session-list-results>${results}</div>`;
}

function renderSessionsList() {
  if (sessionsState.mode !== "live") return;
  const list = $("#sessions-list");
  const parts = sessionListParts();
  const section = (name) => list.querySelector?.(`[data-session-list-${name}]`);
  const mongo = sessionsMongoView();
  if (!section("results") || list.sessionListMongo !== mongo) {
    list.innerHTML = sessionListHtml(parts);
    list.sessionListMongo = mongo;
  } else {
    const {header, chips, results} = parts;
    for (const [name, html] of Object.entries({header, chips, results})) {
      const target = section(name);
      if (target.sessionHtml !== html) { target.innerHTML = html; target.sessionHtml = html; }
    }
  }
  const pickAll = list.querySelector?.("[data-session-pick-all]");      // the half-picked state is a property, not an attribute
  if (pickAll) pickAll.indeterminate = pickAll.hasAttribute("data-indeterminate");
}

async function loadSessions() {
  const query = sessionsQueryString();
  const generation = sessionsState.requestGeneration = (sessionsState.requestGeneration || 0) + 1;
  const data = await api(`/api/sessions?${query}`);
  if (generation !== sessionsState.requestGeneration || sessionsState.mode !== "live" ||
      !$("#sessions-instance")?.value || query !== sessionsQueryString()) return;
  sessionsState.data = data;
  // picks are trimmed to the rows on screen when the list is drawn (sessionListHtml)
  sessionsState.page = 0;
  renderSessionsLive();
  refreshSessionsRetention();
}

/* ---------------------------- 留存状态与历史 ---------------------------- */

function sessionRetentionHtml(status) {
  if (!status) return null;
  const nodes = status.nodes || [];
  const failing = nodes.filter((node) => node.consecutive_failures);
  const lastOk = Math.max(0, ...nodes.map((node) => Number(node.last_ok_us) || 0));
  const store = status.store || {};
  if (!status.enabled) {
    return { kind: "warning", html: "<strong>留存已关闭</strong><span>配置文件 data/session-retention.json 里 enabled 为 false：现在只有实时快照，事后看不到当时的异常会话。把它改回 true（或删掉该文件）即可，下个周期生效，不用重启。</span>" };
  }
  const state = failing.length
    ? `${humanCount(failing.length)} / ${humanCount(nodes.length)} 个节点最近读取失败（${escapeHtml(SESSION_ERROR_TEXT[String(failing[0].last_error?.code || "").toUpperCase()] || failing[0].last_error?.code || "未知原因")}），失败时服务自动退避重试`
    : `${humanCount(nodes.length)} 个节点读取正常`;
  return { kind: failing.length ? "warning" : "info", html: `<strong>留存已开启</strong><span>每 ${humanCount(status.interval_seconds)} 秒读一次每个节点，只存异常会话，保留 ${humanCount(status.retention_days)} 天 · ${state}${lastOk ? ` · 最近一次 ${escapeHtml(formatTime(lastOk, true))}` : ""} · 已存 ${humanCount(store.abnormal_sessions)} 条异常会话、${humanCount(store.snapshots)} 次快照</span>` };
}

async function refreshSessionsRetention() {
  try {
    sessionsState.retention = await api("/api/sessions/status");
  } catch (error) {
    sessionsState.retention = null;
    return;
  }
  sessionsState.mongo = sessionsState.retention?.mongo || [];
  syncSessionControls();
  const strip = $("#sessions-retention");
  const view = sessionRetentionHtml(sessionsState.retention);
  if (!strip || !view) return;
  strip.hidden = false;
  strip.className = `notice ${view.kind} compact-notice`;
  strip.innerHTML = `<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7h.01"/></svg><div>${view.html}</div>`;
}

function sessionHistoryWindow() {
  const start = new Date($("#sessions-start")?.value).getTime();
  const end = new Date($("#sessions-end")?.value).getTime();
  if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) throw new Error("请选择有效的开始和结束时间");
  return [start * 1000, end * 1000];
}

function setSessionHistoryWindow(startUs, endUs) {
  $("#sessions-start").value = toLocalInput(new Date(startUs / 1000));
  $("#sessions-end").value = toLocalInput(new Date(endUs / 1000));
  $("#sessions-window").value = "custom";
}

function applySessionWindow(hours) {
  const end = Date.now();
  setSessionHistoryWindow((end - hours * 3_600_000) * 1000, end * 1000);
  $("#sessions-window").value = String(hours);
}

function sessionHistoryHtml(data) {
  const interval = Number(data.retention?.interval_seconds) || 60;
  const expected = Math.max(1, Math.round((data.end_us - data.start_us) / (interval * 1_000_000)));
  const coverage = new Map((data.coverage || []).map((item) => [item.node_id, item]));
  const lines = (data.nodes || []).map((node) => {
    const item = coverage.get(node.node_id);
    const count = item ? item.snapshots : 0;
    const ratio = count / expected;
    return `<li>${sessionNodeChip(node)}：${humanCount(count)} 次快照（这个窗口里应有约 ${humanCount(expected)} 次）${ratio < 0.7 ? ' <span class="chip warn" title="空白不等于没有异常">留存有缺口</span>' : ""}</li>`;
  }).join("");
  const thin = (data.nodes || []).some((node) => (coverage.get(node.node_id)?.snapshots || 0) / expected < 0.7);
  const head = `<div class="notice ${thin ? "warning" : "info"} compact-notice"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7h.01"/></svg><div><strong>留存覆盖</strong>
    <ul class="session-holder-list">${lines || "<li>这个窗口里没有任何快照。</li>"}</ul>${thin ? "<span>快照少于应有数量的 70%：留存刚开启，或者那段时间读取失败过。看不到异常不代表当时没有异常。</span>" : ""}</div></div>`;
  const mongo = sessionIsMongo(data.instance_id);
  const labels = sessionLabels(mongo);
  const rows = (data.sessions || []).map((row, index) => {
    const span = Math.max(0, Number(row.last_us) - Number(row.first_us));
    const kinds = (row.kinds || []).map((kind) => `<span class="chip warn" title="${escapeHtml(mongo ? "" : SESSION_KIND_HINT[kind] || "")}">${escapeHtml(sessionKindLabel(kind, mongo))}</span>`).join(" ");
    const holder = row.holder ? ' <span class="chip session-holder" title="当时有会话在等锁，这个会话可能是持锁者（推断）">疑似持锁</span>' : "";
    const sql = String(row.sql || "").replace(/\s+/g, " ").slice(0, 160);
    return [sessionNodeChip(data.nodes.find((node) => node.node_id === row.node_id) || { node_id: row.node_id }), escapeHtml(row.session_id),
      escapeHtml(row.user), ipCell(row.client, row.last_us), escapeHtml(row.database),
      `${escapeHtml(sessionTimeText(row.first_us))}<br><span class="muted">→ ${escapeHtml(sessionTimeText(row.last_us))}（${escapeHtml(span ? sessionSeconds(span / 1_000_000) : "单次快照")}）</span>`,
      `${escapeHtml(sessionSeconds(row.max_seconds))}${row.max_trx_seconds ? `<br><span class="muted">事务 ${escapeHtml(sessionSeconds(row.max_trx_seconds))}</span>` : ""}`,
      `${kinds}${holder}`, `${escapeHtml(row.command)}${row.state ? `<br><span class="muted">${escapeHtml(row.state)}</span>` : ""}`,
      sql ? `<button type="button" class="slow-sql-link" data-session-history-sql="${index}" title="查看及复制留存原文"><code class="sql-cell">${escapeHtml(sql)}</code></button>${sessionSqlWarning(row) ? `<span class="chip warn">${escapeHtml(sessionSqlWarning(row))}</span>` : ""}` : '<span class="muted">—</span>',
      `<button type="button" class="button ghost compact" data-session-around="${escapeHtml(String(row.first_us))}" title="以这一刻为中心看前后 2 分钟里的所有异常会话">同时段</button>`];
  });
  const table = `<div class="session-history-table">${analyticsTable(["节点", labels.id, labels.user, labels.client, labels.database, "首次 → 最后看到", "最长执行", "异常原因", labels.command, labels.sql, ""], rows, `这个窗口里没有留存到异常${mongo ? "操作" : "会话"}`)}</div>`;
  const more = data.truncated ? '<p class="analytics-note">只列出最近的一部分；缩小时间窗或选一个节点可以看到更多。</p>' : "";
  return `${head}${table}${more}`;
}

async function loadSessionHistory() {
  const instance = $("#sessions-instance")?.value || "";
  if (!instance) throw new Error("请先选择一个实例");
  const [start, end] = sessionHistoryWindow();
  const params = new URLSearchParams({ instance, startEpochUs: String(start), endEpochUs: String(end), limit: "300" });
  const node = $("#sessions-node")?.value || "";
  if (node) params.set("nodeId", node);
  sessionsState.history = await api(`/api/sessions/history?${params}`);
  renderSessionsHistory();
  refreshSessionsRetention();
}

function renderSessionsHistory() {
  $("#sessions-live").hidden = true;
  $("#sessions-history").hidden = false;
  const data = sessionsState.history;
  $("#sessions-meta").textContent = data ? `${formatTime(data.start_us)} → ${formatTime(data.end_us)}` : "";
  $("#sessions-history").innerHTML = data ? sessionHistoryHtml(data) : "";
}

function setSessionsMode(mode) {
  sessionsState.mode = mode;
  for (const button of $$("[data-session-mode]")) button.classList?.toggle("is-active", button.dataset.sessionMode === mode);
  for (const field of $$("[data-session-live-only]")) field.hidden = mode !== "live";
  for (const field of $$("[data-session-history-only]")) field.hidden = mode !== "history";
  if (mode === "history" && !$("#sessions-start")?.value) applySessionWindow(1);
  if (mode === "live") renderSessionsLive(); else renderSessionsHistory();
  maybeAutoLoadSessions();
}

async function runSessions() {
  if (typeof isStarRocksInstance === 'function' && isStarRocksInstance($('#sessions-instance').value)) return runStarRocksSessions();
  if (sessionsState.mode === "history") return loadSessionHistory();
  const watch = syncSessionWatch();
  if (!watch) return loadSessions();
  await Promise.all(watch.nodes.map(slot => readSessionWatchNode(watch, slot)));
  if (sessionWatchCurrent(watch)) refreshSessionsRetention();
}

/* ---------------------------- KILL 语句与导出 ---------------------------- */

function sessionSelectedRows() {
  // only the rows on screen: a pick the page does not show is never sent (sessionListHtml drops those)
  const wanted = sessionsState.selected;
  return sessionPage().rows.filter((row) => wanted.has(sessionKey(row)));
}

async function generateSessionKill(purpose = "selected") {
  const rows = purpose === "mdl_blockers" ? sessionRows(sessionsState.data).filter(r => r.holder && r.holder_basis === "metadata_locks" && !r.protected) : sessionSelectedRows();
  if (!rows.length) throw new Error("请先勾选要结束的会话");
  const instance = sessionsState.data.instance_id;
  const byNode = new Map();
  for (const row of rows) byNode.set(row.node_id, [...(byNode.get(row.node_id) || []), row]);
  // one request for every node: the answer is one text, every line with its node's hint
  const nodes = [...byNode].map(([nodeId, picked]) => {
    const node = sessionsState.data.nodes.find((item) => item.node_id === nodeId);
    return {
      node_id: nodeId, snapshot_us: node.observed_at_us, identity: node.identity,
      sessions: picked.map((row) => ({ session_id: row.session_id, user: row.user, client: row.client, database: row.database, command: row.command,
        seconds: row.seconds, trx_seconds: row.trx_seconds, kinds: row.kinds, holder: row.holder, thread_id: row.thread_id, client_endpoint: row.client_endpoint, trx_started: row.trx_started, ...(row.connection ? { connection: row.connection, command_name: row.command_name } : {}) })),
    };
  });
  sessionsState.killRequest = { instance, mode: purpose === "mdl_blockers" ? "connection" : sessionsState.killMode, purpose, nodes };
  await refreshSessionKill();
}

async function refreshSessionKill() {
  sessionsState.kill = null;
  if ($("#detail-body")) $("#detail-body").innerHTML = '<p class="analytics-note">正在重新核对连接和锁关系…</p>';
  try {
    sessionsState.kill = await api("/api/sessions/kill-statements", { method: "POST", body: JSON.stringify(sessionsState.killRequest) });
    sessionsState.killMode = sessionsState.kill.mode || sessionsState.killMode;
    showSessionKill();
  } catch (error) {
    if ($("#detail-body")) $("#detail-body").innerHTML = `<p class="analytics-note">${escapeHtml(error.message)}。旧语句已清除。</p>`;
    throw error;
  }
}

// MongoDB：每个成员一段，各自直连该成员执行（opid 只在本成员有效），每段一个复制按钮
function mongoKillHtml(item) {
  const nodes = item.nodes || [];
  const warn = nodes.some((node) => node.role === "primary" && node.text) ? '<p class="session-kill-warn">含<strong>主节点</strong>的操作：结束写入操作会直接影响线上，执行前请再核对一遍 opid。</p>' : "";
  const skipped = (item.skipped || []).length ? `<p class="analytics-note">跳过 ${humanCount(item.skipped.length)} 个：${escapeHtml(item.skipped.map((row) => `${row.session_id}（${row.reason}）`).join("、"))}。</p>` : "";
  const blocks = nodes.filter((node) => node.text).map((node, index) => `<section class="detail-block"><div class="session-kill-nodes"><span class="session-kill-node">${sessionNodeChip(node)}<span class="muted">${humanCount(node.session_ids.length)} 个操作 · 快照 ${escapeHtml(sessionTimeText(node.snapshot_us))}</span></span></div>
      <p class="analytics-note">连接：<code>${escapeHtml(node.connect)}</code></p>
      <textarea class="session-kill-text" readonly rows="${Math.min(16, Math.max(4, String(node.text).split("\n").length + 2))}" spellcheck="false" aria-label="killOp 语句">${escapeHtml(node.text)}</textarea>
      <div class="session-kill-actions"><button type="button" class="button primary compact" data-session-copy="${index}">复制这一段</button></div></section>`).join("");
  return `<p class="analytics-note">只生成 killOp 语句，不执行，没有别的命令。opid 只在它所在的成员上有效，每段要用 mongosh <strong>直连该成员</strong>（directConnection=true）执行；连错成员会结束别人的操作。需要有 killop 权限的账号；killOp 只结束操作，连接保留。</p>
    ${warn}${blocks || '<p class="analytics-empty">没有可生成的语句。</p>'}${skipped}`;
}

function sessionKillHtml() {
  const mode = sessionsState.killMode;
  const item = sessionsState.kill;
  if (item.engine === "mongo") return mongoKillHtml(item);
  const modes = item.purpose === "mdl_blockers" ? '<p class="analytics-note">解锁使用 KILL CONNECTION，不能改成只终止语句。</p>' : `<div class="segmented" id="sessions-kill-mode"><button type="button" data-session-killmode="connection" class="${mode === "connection" ? "is-active" : ""}" title="KILL CONNECTION：断开连接，结束未提交事务并释放锁">结束连接</button><button type="button" data-session-killmode="query" class="${mode === "query" ? "is-active" : ""}" title="KILL QUERY：只终止当前语句，连接和事务还在，对空闲事务无效">终止语句</button></div>`;
  const nodes = item.nodes || [];
  const warn = nodes.some((node) => node.role === "primary") ? '<p class="session-kill-warn">含<strong>主节点</strong>的会话：杀错会话会直接影响线上写入，执行前请再核对一遍会话号。</p>' : "";
  const unrouted = nodes.filter((node) => node.hint === "");
  const unroutedNote = unrouted.length ? `<p class="session-kill-warn">节点 ${escapeHtml(unrouted.map((node) => node.node_id).join("、"))} 的 ID 不能写进 Hint：它的语句请直连该节点执行。</p>` : "";
  const skipped = (item.skipped || []).length ? `<p class="analytics-note">跳过 ${humanCount(item.skipped.length)} 个已变化或受保护会话：${escapeHtml(item.skipped.map((row) => `${row.session_id}（${row.reason}）`).join("、"))}。</p>` : "";
  const chips = nodes.map((node) => `<span class="session-kill-node">${sessionNodeChip(node)}<span class="muted">${humanCount(node.statements.length)} 条 · 快照 ${escapeHtml(sessionTimeText(node.snapshot_us))}${node.identity?.endpoint ? ` · 读取地址 ${escapeHtml(node.identity.endpoint)}` : ""}</span></span>`).join("");
  return `<p class="analytics-note">只生成 KILL 语句，不执行，没有别的 SQL。每条带节点定位，须在该实例的代理连接执行，不能在主库直连地址执行；DBX连接名称不代表实际地址。保留注释（mysql命令行加 -c）。生成和复制都重新核对，连接随后自行结束仍可能失效。</p>
    ${modes}<section class="detail-block">${warn}${unroutedNote}<div class="session-kill-nodes">${chips}</div>
      <textarea class="session-kill-text" readonly rows="${Math.min(32, Math.max(8, String(item.text).split("\n").length + 1))}" spellcheck="false" aria-label="KILL 语句">${escapeHtml(item.text)}</textarea>
      <div class="session-kill-actions"><button type="button" class="button primary compact" data-session-copy${item.statements.length ? "" : " disabled"}>核对并复制</button>
      <span class="muted">${humanCount(item.statements.length)} 条 KILL · ${humanCount(nodes.length)} 个节点</span></div>${skipped}</section>`;
}

function showSessionKill() {
  $("#detail-title").textContent = sessionsState.kill?.engine === "mongo" ? "killOp 语句（MongoDB）" : "KILL 语句";
  $("#detail-body").innerHTML = sessionKillHtml();
  showDetailDrawer();
}

async function regenerateSessionKill(mode) {
  const previous = sessionsState.killMode;
  sessionsState.killMode = mode;
  try { await generateSessionKill(); } catch (error) { sessionsState.killMode = previous; throw error; }   // the text on screen is still the old mode's
}

async function copySessionKill(index = "") {
  let item = sessionsState.kill;
  if (!item) return;
  if (item.engine !== "mongo" && sessionsState.killRequest) {
    await refreshSessionKill();
    item = sessionsState.kill;
    if (!item.statements.length) { toast("所选连接已结束或解除阻塞，没有需要复制的语句", "info"); return; }
  }
  const block = item.engine === "mongo" ? (item.nodes || []).filter((node) => node.text)[Number(index) || 0] : null;
  const text = block ? block.text : item.text;
  const areas = $$("#detail-body textarea.session-kill-text");
  const area = areas[Number(index) || 0] || areas[0] || $("textarea.session-kill-text");
  if (await copyText(text, area)) toast(block ? "已复制这一段 killOp 语句" : "已复制 KILL 语句", "success");
  else toast("浏览器拒绝了复制，文本已选中，请按 Ctrl+C", "error", 6000);
}

function sessionCsvCell(value) {
  let text = String(value ?? "");
  if (/^[=+\-@\t\r]/.test(text)) text = `'${text}`;   // a spreadsheet must not run a session's SQL as a formula
  return /[",\n\r]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
}

function sessionsCsv(rows, mongo = false) {
  const head = mongo ? ["成员", "角色", "opid", "连接", "驱动", "来源", "集合", "操作", "执行计划", "执行秒", "异常原因", "命令"]
    : ["节点", "角色", "会话ID", "用户", "来源", "数据库", "命令", "状态", "执行秒", "事务秒", "事务ID", "异常原因", "SQL"];
  const kinds = (row) => (row.kinds || []).map((kind) => sessionKindLabel(kind, mongo)).join("/");
  const lines = rows.map((row) => (mongo
    ? [row.node_id, nodeRoleText(row.role), row.session_id, row.connection, row.user, row.client, row.database, row.command, row.state, row.seconds, kinds(row),
      String(row.sql || "").replace(/\s+/g, " ")]
    : [row.node_id, nodeRoleText(row.role), row.session_id, row.user, row.client, row.database, row.command, row.state, row.seconds,
      row.trx_seconds, row.trx_id, kinds(row), String(row.sql || "").replace(/\s+/g, " ")]));
  return [head, ...lines].map((line) => line.map(sessionCsvCell).join(",")).join("\r\n");
}

function exportActiveSessions() {
  const rows = sessionSorted(sessionRows(sessionsState.data).filter((row) => row.active), "seconds");
  const mongo = sessionsMongoView();
  if (!rows.length) { toast(mongo ? "当前快照里没有运行中的操作" : "当前快照里没有活跃会话", "info"); return; }
  const blob = new Blob(["\uFEFF", sessionsCsv(rows, mongo)], { type: "text/csv;charset=utf-8" });
  const link = document.createElement("a");
  link.href = URL.createObjectURL(blob);
  link.download = `${mongo ? "mongo-ops" : "sessions"}-active-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "")}.csv`;
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

/* ---------------------------- 事件 ---------------------------- */

function sessionsFilterBy(field, value) {
  sessionsState.filters[field] = sessionsState.filters[field] === value ? "" : value;
  sessionsState.page = 0;
  if (sessionsState.mode === "live") renderSessionsLive();
}

function sessionsClick(event) {
  const target = event.target;
  const find = (selector) => target.closest?.(selector);
  const mode = find("[data-session-mode]");
  if (mode) { setSessionsMode(mode.dataset.sessionMode); return; }
  const tab = find("[data-session-tab]");
  if (tab) {
    sessionsState.tab = tab.dataset.sessionTab;
    sessionsState.page = 0;
    renderSessionsList();
    const watch = sessionsState.watch;
    if (sessionsState.tab === "all" && watch) {
      for (const slot of watch.nodes) if (slot.result?.session_scope === "active") readSessionWatchNode(watch, slot);
    }
    return;
  }
  const filter = find("[data-session-filter]");
  if (filter) { sessionsFilterBy(filter.dataset.sessionFilter, filter.dataset.sessionValue); return; }
  const clear = find("[data-session-clear]");
  if (clear) { sessionsState.filters[clear.dataset.sessionClear] = ""; renderSessionsLive(); return; }
  const historySql = find("[data-session-history-sql]");
  if (historySql) { showSessionSql(sessionsState.history?.sessions?.[Number(historySql.dataset.sessionHistorySql)]); return; }
  const liveSql = find("[data-session-show-sql]");
  if (liveSql) { showSessionSql(sessionRows(sessionsState.data).find((row) => sessionKey(row) === liveSql.dataset.sessionShowSql)); return; }
  if (find("[data-session-copy-sql]")) { copySessionSql(); return; }
  const sql = find("[data-session-sql]");
  if (sql) {
    const key = sql.dataset.sessionSql;
    if (sessionsState.expanded.has(key)) sessionsState.expanded.delete(key); else sessionsState.expanded.add(key);
    renderSessionsList();
    return;
  }
  const page = find("[data-session-page]");
  if (page) { sessionsState.page = Math.max(0, sessionsState.page + Number(page.dataset.sessionPage)); renderSessionsList(); return; }
  if (find("[data-session-export]")) { exportActiveSessions(); return; }
  if (find("[data-session-unblock]")) { generateSessionKill("mdl_blockers").catch(error => toast(error.message, "error", 6000)); return; }
  if (find("[data-session-kill]")) { generateSessionKill().catch((error) => toast(error.message, "error", 6000)); return; }
  const around = find("[data-session-around]");
  if (around) {
    const at = Number(around.dataset.sessionAround);
    setSessionHistoryWindow(at - 120_000_000, at + 120_000_000);
    loadSessionHistory().catch((error) => toast(error.message, "error", 6000));
  }
}

// The KILL text is drawn into the shared detail drawer, which sits outside #view-sessions: a click inside it never reaches
// sessionsClick, so the drawer has its own listener (until 1.41.3 the copy button and the KILL / KILL QUERY switch did nothing).
function sessionsDrawerClick(event) {
  const find = (selector) => event.target.closest?.(selector);
  const killMode = find("[data-session-killmode]");
  if (killMode) { regenerateSessionKill(killMode.dataset.sessionKillmode).catch((error) => toast(error.message, "error", 6000)); return; }
  const copy = find("[data-session-copy]");
  if (copy) copySessionKill(copy.dataset.sessionCopy).catch(error => toast(error.message, "error", 6000));
}

function sessionsChange(event) {
  const target = event.target;
  if (target.dataset?.sessionPickAll !== undefined) {
    for (const row of sessionPage().rows) {                         // every session on this page that may be ended
      if (row.protected) continue;
      if (target.checked) sessionsState.selected.add(sessionKey(row)); else sessionsState.selected.delete(sessionKey(row));
    }
    renderSessionsList();
    return;
  }
  if (target.dataset?.sessionPick !== undefined) {
    const key = target.dataset.sessionPick;
    if (target.checked) sessionsState.selected.add(key); else sessionsState.selected.delete(key);
    renderSessionsList();
    return;
  }
  if (target.id === "sessions-sort") { sessionsState.sort = target.value; sessionsState.page = 0; renderSessionsList(); return; }
  if (target.id === 'sessions-instance' || target.id === 'sessions-node') {
    if (target.id === 'sessions-instance') syncSessionControls();
    sessionsState.requestGeneration = (sessionsState.requestGeneration || 0) + 1;
    stopSessionWatch();
    sessionsState.data = null; sessionsState.history = null; sessionsState.kill = null;
    sessionsState.selected.clear(); sessionsState.page = 0;
    for (const selector of ['#sessions-summary','#sessions-holders','#sessions-stats','#sessions-list','#sessions-history']) $(selector).innerHTML = '';
    $('#sessions-meta').textContent = '选择已改变，旧快照与勾选已清除';
    if (sessionsLiveVisible() && !syncSessionWatch()) $('#sessions-meta').textContent += '，请点击刷新';
    return;
  }
  if (["sessions-blocking", "sessions-trx", "sessions-idle"].includes(target.id)) syncSessionWatch();
  if (target.id === "sessions-window" && target.value !== "custom") applySessionWindow(Number(target.value));
}

function sessionsInput(event) {
  const target = event.target;
  if (target.id === "sessions-q") { sessionsState.filters.q = target.value; sessionsState.page = 0; renderSessionsList(); }
  if (target.id === "sessions-min") { sessionsState.filters.minSeconds = Math.max(0, Number(target.value) || 0); sessionsState.page = 0; renderSessionsList(); }
}

function initSessionsView() {
  if (sessionsState.initialized) { onSessionsStatus(); return; }
  sessionsState.initialized = true;
  syncSessionControls();
  const view = $("#view-sessions");
  view?.addEventListener("click", sessionsClick);
  $("#detail-drawer")?.addEventListener("click", sessionsDrawerClick);
  view?.addEventListener("change", sessionsChange);
  view?.addEventListener("input", sessionsInput);
  document.addEventListener("visibilitychange", maybeAutoLoadSessions);
  $("#sessions-form")?.addEventListener("submit", async (event) => {
    event.preventDefault();
    try { await withBusy($("#sessions-refresh"), runSessions, "读取中…"); } catch (error) { toast(error.message, "error", 6000); }
  });
  setSessionsMode("live");
  refreshSessionsRetention();
}
