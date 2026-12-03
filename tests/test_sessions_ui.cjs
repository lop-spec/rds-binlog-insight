const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const web = (name) => fs.readFileSync(path.join(__dirname, '../web', name), 'utf8');
const sources = ['workspace.js', 'app.js', 'sessions.js'].map(web).join('\n');
const html = web('index.html');

function context({status = null, api = async () => ({}), clock = null} = {}) {
  const nodes = {}, lists = {}, calls = [], toasts = [], downloads = [], events = {};
  const node = (selector) => (nodes[selector] ??= {innerHTML: '', textContent: '', hidden: false, value: '', className: '', options: [],
    classList: {toggle() {}}, addEventListener() {}, dataset: {}});
  class Blob { constructor(parts, options) { this.parts = parts; this.type = options?.type; } }
  const c = vm.createContext({console, URLSearchParams, Date, Promise, Number, Object, Math, JSON, Infinity, String, Set, Map, Blob,
    URL: {createObjectURL: (blob) => { downloads.push(blob); return 'blob:x'; }, revokeObjectURL() {}}, AbortController, performance: {now: () => clock?.now || 0},
    setTimeout: (fn, delay) => clock?.set(fn, delay) ?? 0, clearTimeout: id => clock?.clear(id),
    document: {hidden: false, addEventListener(name, fn) { events[name] = fn; }, querySelector: node, querySelectorAll: (selector) => lists[selector] || [],
      createElement: () => ({click() { downloads.push('clicked'); }, remove() {}}), body: {append() {}}}});
  vm.runInContext(sources, c);
  c.api = async (url, options) => { calls.push([url, options]); return api(url, options); };
  c.toast = (message, kind) => toasts.push([kind, message]);
  c.showDetailDrawer = () => { nodes.drawerShown = true; };
  if (status) vm.runInContext(`state.status = ${JSON.stringify(status)}`, c);
  return {c, nodes, lists, calls, toasts, downloads, events, run: (code) => vm.runInContext(code, c)};
}

const SNAP = 1_790_000_000_000_000;
const row = (id, extra = {}) => ({session_id: id, user: 'app', client: '10.0.0.1', database: 'shop', command: 'Sleep', state: '', seconds: 0, trx_id: '', trx_seconds: 0,
  sql: '', sql_chars: 0, active: false, running: false, waiting: false, kinds: [], protected: '', holder: false, ...extra});
const node = (id, role, sessions, extra = {}) => ({node_id: id, role, zone: 'cn-example-b', status: 'ok', cached: false, observed_at_us: SNAP, instance_id: 'rm-x',
  thresholds: {blocking_s: 30, trx_s: 30, idle_trx_s: 10}, truncated: false,
  overview: {total: 1170, listed_total: sessions.length, active: sessions.filter((r) => r.active).length, running: sessions.filter((r) => r.running).length,
    max_active_seconds: Math.max(0, ...sessions.filter((r) => r.running).map((r) => r.seconds)), abnormal: sessions.filter((r) => r.kinds.length).length,
    kinds: {long_running: sessions.filter((r) => r.kinds.includes('long_running')).length, lock_wait: 0, long_trx: sessions.filter((r) => r.kinds.includes('long_trx')).length,
      idle_trx: sessions.filter((r) => r.kinds.includes('idle_trx')).length}},
  holders: {waiters: 0, oldest_wait_s: 0, candidates: 0},
  stats: {user: [{key: 'app', total: 1100, active: 5, abnormal: 1}, {key: 'etl', total: 70, active: 2, abnormal: 1}],
    client: [{key: '10.0.0.1', total: 900, active: 4, abnormal: 1}, {key: '10.0.0.9', total: 270, active: 3, abnormal: 1}],
    database: [{key: 'shop', total: 1000, active: 5, abnormal: 1}, {key: 'dw', total: 170, active: 2, abnormal: 1}], more: {}},
  sessions, ...extra});
const idle = row(312, {command: 'Sleep', seconds: 905, trx_id: '9', trx_seconds: 905, active: true, kinds: ['long_trx', 'idle_trx'], holder: true, holder_basis: 'metadata_locks', blocking: [{schema:'shop', table:'products', waiting_session_id:99}], thread_id:312, client_endpoint:'10.0.0.1:51000', trx_started:'2026-01-01 00:00:00'});
const slow = row(44, {user: 'etl', client: '10.0.0.9', database: 'dw', command: 'Query', state: 'executing', seconds: 70, sql: 'SELECT * FROM big', sql_chars: 17, active: true, running: true, kinds: ['long_running']});
const repl = row(9, {user: 'repl', command: 'Binlog Dump GTID', seconds: 99999, protected: '复制线程（Binlog Dump）'});
const quiet = row(7, {seconds: 3});
const payload = (extra = {}) => ({instance_id: 'rm-x', thresholds: {blocking_s: 30, trx_s: 30, idle_trx_s: 10}, partial: false, generated_us: SNAP,
  nodes: [node('rn-primary00000001', 'primary', [slow, quiet, repl]), node('rn-secondary0000b', 'secondary', [idle, row(8, {seconds: 1})])], ...extra});

test('the page is wired: nav item, view, assets, no inline script or style', () => {
  assert.match(html, /<button class="nav-item" data-view="sessions"/);
  assert.match(html, /<section id="view-sessions" class="view">/);
  assert.match(html, /<script src="\/assets\/sessions\.js\?v=[^"]+" defer><\/script>/);
  const ids = [...html.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(new Set(ids).size, ids.length, 'duplicate DOM IDs');
  for (const id of ['sessions-form', 'sessions-instance', 'sessions-node', 'sessions-refresh', 'sessions-summary', 'sessions-stats', 'sessions-list', 'sessions-history', 'sessions-retention']) {
    assert.ok(ids.includes(id), id);
  }
  // the service sends style-src 'self': a generated style attribute would be dropped by the browser
  assert.doesNotMatch(web('sessions.js'), /style="|onclick=|onchange=/);
  assert.match(web('app.js'), /sessions: \["SESSION CONTROL", "会话管理"\]/);
});

test('the summary adds the nodes up and names each abnormal kind; a failed node says why and does not hide the others', () => {
  const {run, c} = context();
  const data = payload();
  data.nodes.push({node_id: 'rn-third0000000003', role: 'secondary', zone: 'cn-example-a', status: 'error', code: 'DAS_THROTTLED', message: 'Throttling.User'});
  data.partial = true;
  c.data = data;
  const out = run('sessionSummaryHtml(data)');
  assert.match(out, /<span>异常会话<\/span><strong>2<\/strong><em>语句运行过久 1 · 事务过长 1 · 未提交事务 1<\/em>/);
  assert.match(out, /<span>运行中会话<\/span><strong>1<\/strong>/);
  assert.match(out, /<span>会话总数<\/span><strong>2,340<\/strong><em>2 个节点<\/em>/);
  assert.match(out, /<span>运行中最长<\/span><strong>1 分 10 秒<\/strong>/);
  assert.match(out, /DAS 限流，稍后再刷新/);
  assert.match(out, /<code title="rn-primary00000001">…00000001<\/code>/);   // node ids are shortened, the full id stays in the title
  assert.match(out, /title="rn-primary00000001"/);
  assert.match(out, /chip role-primary/);
});

test('sessions waiting for a lock are called out per node with the oldest wait; a quiet node shows nothing', () => {
  const {run, c} = context();
  const data = payload();
  data.nodes[1].holders = {waiters: 16, oldest_wait_s: 4077, candidates: 0, confirmed: 1, status: "ok"};
  c.data = data;
  const out = run('sessionHolderHtml(data)');
  assert.match(out, /先解除持锁阻塞/);
  assert.match(out, /16 个等待，最长 1 小时 8 分/);
  assert.match(out, /已证实 1 个持锁连接/);
  assert.match(out, /复制线程和排队查询不是应优先结束的连接/);
  data.nodes[1].holders = {waiters: 3, oldest_wait_s: 90, candidates: 0};
  assert.match(run('sessionHolderHtml(data)'), /不按时长猜持锁者/);
  data.nodes[1].holders = {waiters: 0, oldest_wait_s: 0, candidates: 0};
  assert.equal(run('sessionHolderHtml(data)'), '');
});

test('statistics merge the nodes, put abnormal first, and a click filters the list (a second click clears it)', () => {
  const {run, c} = context();
  c.data = payload();
  run('sessionsState.data = data');
  const out = run('sessionStatsHtml(data)');
  assert.match(out, /<h3>按用户<\/h3>/);
  assert.match(out, /<h3>按访问来源<\/h3>/);
  assert.match(out, /<h3>按数据库<\/h3>/);
  assert.match(out, /data-session-filter="user" data-session-value="app"[^>]*>\s*<td>app<\/td><td>2,200<\/td><td>10<\/td><td><strong>2<\/strong><\/td>/);
  run('sessionsFilterBy("user", "etl")');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionsState.filters)')), {q: '', user: 'etl', client: '', database: '', minSeconds: 0});
  assert.match(run('sessionStatsHtml(data)'), /session-stat-row is-picked" data-session-filter="user" data-session-value="etl"/);
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [44]);   // etl's slow query is abnormal: it is on the default tab
  run('sessionsState.tab = "all"');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [44]);
  run('sessionsFilterBy("user", "etl")');
  assert.equal(run('sessionsState.filters.user'), '');
});

test('tabs count what they hold and the abnormal one lists flagged and lock-holder sessions first', () => {
  const {run, c} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.tab = "abnormal"');
  const out = run('sessionListHtml()');
  assert.match(out, /data-session-tab="abnormal" class="is-active">异常会话 2</);
  assert.match(out, /data-session-tab="active" class="">活跃会话 2</);
  assert.match(out, /data-session-tab="all" class="">全部会话 5</);
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [312, 44]);     // the holder first, then the slow one
  run('sessionsState.tab = "all"');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [312, 44, 9, 7, 8]);
  run('sessionsState.sort = "id"; sessionsState.tab = "all"');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [312, 44, 9, 8, 7]);   // flagged stay on top, then by id
});

test('rows show the reasons, escape what the server sent, and a protected session cannot be picked', () => {
  const {run, c} = context();
  const evil = row(5, {user: '<img onerror=alert(1)>', sql: 'SELECT "<script>x</script>" FROM t', sql_chars: 33, command: 'Query', seconds: 80, active: true, running: true, kinds: ['long_running']});
  const data = payload();
  data.nodes[0].sessions.push(evil);
  c.data = data;
  run('sessionsState.data = data; sessionsState.tab = "all"');
  const out = run('sessionListHtml()');
  assert.doesNotMatch(out, /<img onerror|<script>x/);
  assert.match(out, /&lt;img onerror=alert\(1\)&gt;/);
  assert.match(out, /chip warn" title="语句执行超过阈值（默认 30 秒）">语句运行过久/);
  assert.match(out, /chip session-holder"[^>]*>已证实持锁/);
  assert.match(out, /持锁表：shop.products/);
  assert.match(out, /<input type="checkbox" data-session-pick="rn-primary00000001:9" aria-label="选择会话 9" disabled title="复制线程（Binlog Dump）：不生成 KILL 语句">/);
  assert.match(out, /受保护/);
  assert.doesNotMatch(out, /data-session-pick="rn-secondary0000b:312" aria-label="选择会话 312" disabled/);
});

test('filters: keyword over user, source, database, SQL and state; minimum seconds; pagination keeps the page in range', () => {
  const {run, c} = context();
  const many = Array.from({length: 250}, (_, i) => row(1000 + i, {seconds: i, user: i % 2 ? 'odd' : 'even', sql: i === 3 ? 'SELECT needle' : ''}));
  const data = payload();
  data.nodes = [node('rn-primary00000001', 'primary', many)];
  c.data = data;
  run('sessionsState.data = data; sessionsState.tab = "all"');
  assert.equal(run('sessionVisible().length'), 250);
  run('sessionsState.filters.q = "NEEDLE"');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionVisible().map((r) => r.session_id))')), [1003]);
  run('sessionsState.filters.q = ""; sessionsState.filters.minSeconds = 240');
  assert.equal(run('sessionVisible().length'), 10);
  run('sessionsState.filters.minSeconds = 0; sessionsState.filters.q = "odd"');
  assert.equal(run('sessionVisible().length'), 125);
  run('sessionsState.filters.q = ""; sessionsState.page = 9');
  const out = run('sessionListHtml()');
  assert.match(out, /第 3 \/ 3 页 · 共 250 条/);                                          // page 9 was clamped to the last
  assert.equal(run('sessionsState.page'), 2);
  assert.match(out, /data-session-page="1" disabled/);
});

test('picking sessions enables the KILL button with the count; a refresh drops selections that are gone', () => {
  const {run, c} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.tab = "abnormal"');
  assert.match(run('sessionListHtml()'), /data-session-kill disabled/);
  run('sessionsChange({target: {dataset: {sessionPick: "rn-primary00000001:44"}, checked: true}})');
  run('sessionsChange({target: {dataset: {sessionPick: "rn-gone:1"}, checked: true}})');
  assert.match(run('sessionListHtml()'), /data-session-kill title="只生成语句，不在本页执行">生成 KILL 语句（1）/);
  assert.match(run('sessionListHtml()'), /session-row is-flagged is-picked/);
  run('sessionsChange({target: {dataset: {sessionPick: "rn-primary00000001:44"}, checked: false}})');
  assert.match(run('sessionListHtml()'), /data-session-kill disabled/);
});

test('the header checkbox picks every session on the page that may be ended, and clears them; protected rows are left out; half-picked is marked', () => {
  const {run, c} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.tab = "all"; sessionsState.selected = new Set()');
  let out = run('sessionListHtml()');
  assert.match(out, /<th class="session-check"><input type="checkbox" data-session-pick-all aria-label="全选本页可结束的会话" title="全选 \/ 取消本页 4 个可结束的会话"><\/th>/);
  run('sessionsChange({target: {dataset: {sessionPickAll: ""}, checked: true}})');
  assert.deepEqual(JSON.parse(run('JSON.stringify([...sessionsState.selected].sort())')),
    ['rn-primary00000001:44', 'rn-primary00000001:7', 'rn-secondary0000b:312', 'rn-secondary0000b:8']);   // 9 is protected: never picked
  out = run('sessionListHtml()');
  assert.match(out, /data-session-pick-all [^>]*" checked>/);
  assert.doesNotMatch(out, /data-indeterminate/);
  assert.match(out, /生成 KILL 语句（4）/);
  run('sessionsChange({target: {dataset: {sessionPick: "rn-primary00000001:7"}, checked: false}})');
  out = run('sessionListHtml()');
  assert.doesNotMatch(out, /data-session-pick-all [^>]*" checked>/);
  assert.match(out, /data-session-pick-all [^>]*" data-indeterminate>/);
  run('sessionsChange({target: {dataset: {sessionPickAll: ""}, checked: false}})');
  assert.equal(run('sessionsState.selected.size'), 0);
  // on the abnormal tab only its rows are on the page
  run('sessionsState.tab = "abnormal"');
  run('sessionsChange({target: {dataset: {sessionPickAll: ""}, checked: true}})');
  assert.deepEqual(JSON.parse(run('JSON.stringify([...sessionsState.selected].sort())')), ['rn-primary00000001:44', 'rn-secondary0000b:312']);
  // only protected rows on the page: the box is disabled
  run('sessionsState.tab = "all"; sessionsState.filters.q = "repl"');
  assert.match(run('sessionListHtml()'), /data-session-pick-all [^>]*title="本页没有可结束的会话" disabled>/);
});

test('a pick belongs to the list on screen: switching tab drops the picks the new tab does not show, so the count and the KILL request never include them', async () => {
  const {run, c, calls} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.selected = new Set(); sessionsState.tab = "all"');
  run('sessionsChange({target: {dataset: {sessionPick: "rn-primary00000001:7"}, checked: true}})');   // quiet session 7: on the all tab only
  assert.match(run('sessionListHtml()'), /生成 KILL 语句（1）/);
  run('sessionsState.tab = "abnormal"');
  assert.match(run('sessionListHtml()'), /data-session-kill disabled/);
  assert.equal(run('sessionsState.selected.size'), 0);
  await assert.rejects(run('generateSessionKill()'), /请先勾选要结束的会话/);
  assert.equal(calls.length, 0);
  run('sessionsState.tab = "all"');
  assert.match(run('sessionListHtml()'), /data-session-kill disabled/);                             // the pick did not come back
});

test('a refresh that moves a picked session out of the list drops the pick', () => {
  const {run, c} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.selected = new Set(); sessionsState.tab = "abnormal"');
  run('sessionsChange({target: {dataset: {sessionPick: "rn-primary00000001:44"}, checked: true}})');
  assert.match(run('sessionListHtml()'), /生成 KILL 语句（1）/);
  const later = payload();                                                                          // the next snapshot: 44 is no longer abnormal
  later.nodes[0].sessions[0] = {...later.nodes[0].sessions[0], kinds: [], holder: false};
  c.data = later;
  run('sessionsState.data = data; renderSessionsList()');
  assert.equal(run('sessionsState.selected.size'), 0);
  assert.match(run('sessionListHtml()'), /data-session-kill disabled/);
});

test('KILL statements: one request for every node with what the page showed, each node\'s snapshot time, and the mode; one text, escaped, copied, regenerated per mode', async () => {
  const written = (url, options) => {
    const body = JSON.parse(options.body);
    const nodes = body.nodes.map((n) => ({node_id: n.node_id, role: n.node_id.startsWith('rn-primary') ? 'primary' : 'secondary', zone: 'cn-example-b',
      hint: n.node_id.startsWith('rn-primary') ? 'FORCE_MASTER' : '', snapshot_us: n.snapshot_us, session_ids: n.sessions.map((s) => s.session_id),
      statements: n.sessions.map((s) => `KILL ${s.session_id};`), skipped: []}));
    const statements = nodes.flatMap((n) => n.statements);
    return {text: `-- ${body.mode}\n${statements.join('\n')}\n-- <b>x</b>\n`, checks: [], statements, mode: body.mode, session_ids: [], generated_us: SNAP, nodes,
      skipped: [{node_id: 'rn-primary00000001', session_id: 9, reason: '复制线程（Binlog Dump）'}]};
  };
  const {run, c, calls, nodes, toasts} = context({api: async (url, options) => written(url, options)});
  c.data = payload();
  c.data.nodes[1].holders = {waiters: 16, oldest_wait_s: 4077, candidates: 0, confirmed: 1, status: "ok"};            // sessions wait for a lock on the standby only
  // on the all tab every pick is on screen; a pick the page does not show is not sent (see the picks tests above)
  run('sessionsState.data = data; sessionsState.tab = "all"; sessionsState.selected = new Set(["rn-primary00000001:44", "rn-primary00000001:9", "rn-secondary0000b:312"])');
  await run('generateSessionKill()');
  assert.equal(calls.length, 1);                                                           // every node in one request: one text comes back
  const [url, options] = calls[0];
  assert.equal(url, '/api/sessions/kill-statements');
  assert.equal(options.method, 'POST');
  const body = JSON.parse(options.body);
  assert.deepEqual(Object.keys(body).sort(), ['instance', 'mode', 'nodes', 'purpose']);
  assert.equal(body.instance, 'rm-x');
  assert.equal(body.mode, 'connection');
  const primary = body.nodes.find((n) => n.node_id === 'rn-primary00000001'), standby = body.nodes.find((n) => n.node_id === 'rn-secondary0000b');
  assert.equal(body.nodes.length, 2);
  assert.equal(primary.snapshot_us, SNAP);
  assert.equal('lock_waiters' in primary || 'lock_waiters' in standby, false);             // no lock check is written any more: nothing to decide
  assert.deepEqual(primary.sessions.map((s) => s.session_id).sort((a, b) => a - b), [9, 44]);
  assert.deepEqual(standby.sessions.map((s) => s.session_id), [312]);
  assert.deepEqual(Object.keys(primary.sessions[0]).sort(), ['client', 'command', 'database', 'holder', 'kinds', 'seconds', 'session_id', 'trx_seconds', 'user']);
  assert.equal(nodes.drawerShown, true);
  const html = nodes['#detail-body'].innerHTML;
  assert.equal(nodes['#detail-title'].textContent, 'KILL 语句');
  assert.match(html, /只生成 KILL 语句，不执行，没有别的 SQL。每条带节点定位/);
  assert.doesNotMatch(html, /检查语句|核对语句|先跑|ro<\/code>|schema_table_lock_waits/);       // the text is KILL only, so the page does not send anyone to run a check first
  assert.match(html, /含<strong>主节点<\/strong>的会话：杀错会话会直接影响线上写入/);
  assert.match(html, /跳过 1 个已变化或受保护会话：9（复制线程（Binlog Dump））/);
  assert.match(html, /节点 rn-secondary0000b 的 ID 不能写进 Hint/);                         // only the node whose answer had no hint
  assert.doesNotMatch(html, /节点 rn-primary00000001 的 ID/);
  assert.equal(html.match(/<textarea class="session-kill-text"/g).length, 1);            // one text and one copy button, whatever the nodes
  assert.equal(html.match(/data-session-copy/g).length, 1);
  assert.match(html, /3 条 KILL · 2 个节点/);
  assert.match(html, /<code title="rn-primary00000001">…00000001<\/code> <span class="chip role-primary">主节点<\/span>[^]*?<span class="muted">2 条 · 快照 /);
  assert.match(html, /<code title="rn-secondary0000b">…ary0000b<\/code>[^]*?<span class="muted">1 条 · 快照 /);
  assert.match(html, /-- &lt;b&gt;x&lt;\/b&gt;/);
  assert.doesNotMatch(html, /<b>x<\/b>/);
  assert.match(html, /data-session-killmode="connection" class="is-active"/);
  // KILL QUERY regenerates the text with the other mode
  await run('regenerateSessionKill("query")');
  assert.equal(JSON.parse(calls.at(-1)[1].body).mode, 'query');
  assert.match(nodes['#detail-body'].innerHTML, /data-session-killmode="query" class="is-active"/);
  // copy: the clipboard gets exactly the generated text
  let copied = '';
  c.navigator = {clipboard: {writeText: async (text) => { copied = text; }}};
  await run('copySessionKill()');
  assert.match(copied, /^-- query\n(KILL \d+;\n)+-- <b>x<\/b>\n$/);
  assert.deepEqual(copied.split('\n').filter((line) => line.startsWith('KILL ')).sort(), ['KILL 312;', 'KILL 44;', 'KILL 9;']);
  await new Promise((resolve) => setImmediate(resolve));
  assert.ok(toasts.some(([kind, message]) => kind === 'success' && /已复制/.test(message)));
});

function killContext() {
  const written = (url, options) => {
    const body = JSON.parse(options.body);
    const nodes = body.nodes.map((n) => ({node_id: n.node_id, role: 'secondary', zone: 'cn-example-b', hint: 'FORCE_NODE=x', snapshot_us: n.snapshot_us,
      session_ids: n.sessions.map((s) => s.session_id), statements: n.sessions.map((s) => `KILL ${s.session_id};`), skipped: []}));
    const statements = nodes.flatMap((n) => n.statements);
    return {text: `${statements.join('\n')}\n`, checks: [], statements, mode: body.mode, session_ids: [], generated_us: SNAP, nodes, skipped: []};
  };
  const listeners = [];
  const ctx = context({api: async (url, options) => (options ? written(url, options) : {})});
  ctx.nodes['#detail-drawer'] = {addEventListener(type, handler) { listeners.push([type, handler]); }};
  ctx.listeners = listeners;
  ctx.c.data = payload();
  ctx.run('sessionsState.data = data; sessionsState.tab = "all"; sessionsState.selected = new Set(["rn-secondary0000b:312"])');
  return ctx;
}
const clickOn = (selector, dataset = {}) => ({target: {closest: (wanted) => (wanted === selector ? {dataset} : null)}});

test('the KILL drawer is outside the sessions view, so its copy button and mode switch are wired on the drawer itself', async () => {
  const sessionsView = html.slice(html.indexOf('<section id="view-sessions"'), html.indexOf('</section>', html.indexOf('<section id="view-sessions"')));
  assert.ok(html.includes('id="detail-drawer"') && !sessionsView.includes('id="detail-drawer"'), 'the drawer is not part of #view-sessions');
  const {run, listeners, calls, toasts, c} = killContext();
  run('initSessionsView()');
  const onDrawer = listeners.filter(([type]) => type === 'click');
  assert.equal(onDrawer.length, 1, 'one click listener on the drawer');
  const handler = onDrawer[0][1];
  await run('generateSessionKill()');
  // the copy button inside the drawer reaches the copy
  let copied = '';
  c.navigator = {clipboard: {writeText: async (text) => { copied = text; }}};
  handler(clickOn('[data-session-copy]', {sessionCopy: ''}));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(copied, 'KILL 312;\n');
  assert.deepEqual(toasts.at(-1), ['success', '已复制 KILL 语句']);
  // so does the KILL / KILL QUERY switch: it asks for the text again with the other mode
  const before = calls.length;
  handler(clickOn('[data-session-killmode]', {sessionKillmode: 'query'}));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls.length, before + 1);
  assert.equal(JSON.parse(calls.at(-1)[1].body).mode, 'query');
  // a click on something else in a drawer (another page's content) does nothing here
  handler({target: {closest: () => null}});
  assert.equal(calls.length, before + 1);
});

test('a KILL / KILL QUERY switch the server refuses (an old snapshot) clears the old KILL text when revalidation fails', async () => {
  let refuse = false;
  const answer = {text: '/*FORCE_NODE=x*/ KILL 312;\n', checks: [], statements: ['/*FORCE_NODE=x*/ KILL 312;'], mode: 'connection', session_ids: [312], generated_us: SNAP,
    nodes: [{node_id: 'rn-secondary0000b', role: 'secondary', zone: 'cn-example-b', hint: 'FORCE_NODE=x', snapshot_us: SNAP, session_ids: [312], statements: ['k'], skipped: []}], skipped: []};
  const {run, nodes} = (() => {
    const ctx = context({api: async () => { if (refuse) throw new Error('快照已过期，请刷新并重新核对；未生成KILL'); return answer; }});
    ctx.c.data = payload();
    ctx.run('sessionsState.data = data; sessionsState.tab = "all"; sessionsState.selected = new Set(["rn-secondary0000b:312"])');
    return ctx;
  })();
  await run('generateSessionKill()');
  assert.match(nodes['#detail-body'].innerHTML, /data-session-killmode="connection" class="is-active"/);
  refuse = true;
  await assert.rejects(run('regenerateSessionKill("query")'), /快照已过期/);
  assert.equal(run('sessionsState.killMode'), 'connection');
  assert.match(nodes['#detail-body'].innerHTML, /旧语句已清除/);
  assert.equal(run('sessionsState.kill'), null);
});

test('the sessions view no longer handles the drawer buttons a second time', async () => {
  const {run, calls, toasts, c} = killContext();
  await run('generateSessionKill()');
  c.navigator = {clipboard: {writeText: async () => {}}};
  const copies = toasts.length, requests = calls.length;
  run('sessionsClick({target: {closest: (s) => s === "[data-session-copy]" ? {dataset: {sessionCopy: ""}} : s === "[data-session-killmode]" ? {dataset: {sessionKillmode: "query"}} : null}})');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(toasts.length, copies);
  assert.equal(calls.length, requests);
});

test('copying the KILL text over plain http selects the text and asks the browser to copy it, and says so when the browser refuses', async () => {
  const {run, c, nodes, toasts} = killContext();
  await run('generateSessionKill()');
  assert.equal(c.navigator, undefined, 'there is no async clipboard on http');
  let selected = 0, range = null;
  nodes['textarea.session-kill-text'] = {focus() {}, select() { selected += 1; }, setSelectionRange(from, to) { range = [from, to]; }};
  c.document.execCommand = (command) => command === 'copy';
  await run('copySessionKill()');
  assert.equal(selected, 1);
  assert.deepEqual(range, [0, 'KILL 312;\n'.length]);
  assert.deepEqual(toasts.at(-1), ['success', '已复制 KILL 语句']);
  c.document.execCommand = () => false;                                                  // the browser refuses: never report success
  await run('copySessionKill()');
  assert.equal(toasts.at(-1)[0], 'error');
  assert.match(toasts.at(-1)[1], /文本已选中，请按 Ctrl\+C/);
  assert.equal(selected, 2);                                                              // the text stays selected for Ctrl+C
  c.document.execCommand = () => { throw new Error('not allowed'); };
  await run('copySessionKill()');
  assert.equal(toasts.at(-1)[0], 'error');
  // a rejected async clipboard falls back to the selection as well
  c.navigator = {clipboard: {writeText: async () => { throw new Error('denied'); }}};
  c.document.execCommand = () => true;
  await run('copySessionKill()');
  assert.deepEqual(toasts.at(-1), ['success', '已复制 KILL 语句']);
});

test('the snapshot line says which nodes were read from the database and which fell back to DAS', () => {
  const {run, c, nodes} = context();
  const data = payload();
  data.nodes[0].source = 'mysql';
  data.nodes[1].source = 'das';
  data.nodes[1].fallback = 'direct_connect_failed';
  c.data = data;
  run('sessionsState.data = data; renderSessionsLive()');
  assert.match(nodes['#sessions-meta'].textContent, /^快照时间 .* · 1 个节点直连读取，1 个节点直连失败，已回落 DAS$/);
  data.nodes[1].fallback = undefined;
  run('renderSessionsLive()');
  assert.match(nodes['#sessions-meta'].textContent, /^快照时间 .* · 1 个节点直连读取$/);
  data.nodes.forEach((node) => { delete node.source; });
  run('renderSessionsLive()');
  assert.doesNotMatch(nodes['#sessions-meta'].textContent, /直连/);
});

test('MongoDB members read directly count as direct, and a member served from the stored snapshot is named and left out of the headline time', () => {
  const {run, c, nodes} = context();
  const data = payload();
  data.nodes[0].source = 'mongo';
  data.nodes[1].source = 'das';
  data.nodes[1].stale_seconds = 47;
  data.nodes[1].observed_at_us = SNAP - 47_000_000;                                        // older than the node read just now
  c.data = data;
  run('sessionsState.data = data; renderSessionsLive()');
  const text = nodes['#sessions-meta'].textContent;
  assert.match(text, /· 1 个节点直连读取，1 个节点没有直连通道，沿用 47 秒前的快照$/);
  assert.ok(text.includes(run('formatTime(' + SNAP + ')')), 'the headline is the time of the node read now, not the stored one');
  data.nodes[0].status = 'error';                                                            // when only the stored one is left it is the headline
  run('renderSessionsLive()');
  assert.ok(nodes['#sessions-meta'].textContent.includes(run('formatTime(' + (SNAP - 47_000_000) + ')')));
});

test('nothing selected is a message, not a request', async () => {
  const {run, c, calls} = context();
  c.data = payload();
  run('sessionsState.data = data; sessionsState.selected = new Set()');
  await assert.rejects(run('generateSessionKill()'), /请先勾选要结束的会话/);
  assert.equal(calls.length, 0);
});

test('CSV export quotes, keeps a spreadsheet from running SQL as a formula, and lists only active sessions', () => {
  const {run, c, downloads} = context();
  assert.equal(run('sessionCsvCell("a,b")'), '"a,b"');
  assert.equal(run('sessionCsvCell(\'say "hi"\')'), '"say ""hi"""');
  assert.equal(run('sessionCsvCell("=cmd|\' /C calc\'!A0")'), "'=cmd|' /C calc'!A0");
  assert.equal(run('sessionCsvCell("+1")'), "'+1");
  assert.equal(run('sessionCsvCell(null)'), '');
  const data = payload();
  data.nodes[0].sessions.push(row(66, {command: 'Query', seconds: 5, active: true, running: true, sql: 'SELECT 1,\n2', user: '=evil'}));
  c.data = data;
  run('sessionsState.data = data');
  run('exportActiveSessions()');
  assert.equal(downloads.at(-1), 'clicked');
  const blob = downloads.find((item) => item && item.parts);
  const text = blob.parts[1];
  assert.equal(blob.parts[0], '﻿');
  const lines = text.split('\r\n');
  assert.equal(lines[0], '节点,角色,会话ID,用户,来源,数据库,命令,状态,执行秒,事务秒,事务ID,异常原因,SQL');
  assert.equal(lines.length, 1 + 3);                                                      // 44, 66 and 312 are active; quiet sessions are left out
  assert.ok(lines.some((line) => line.includes("'=evil")));
  assert.ok(lines.some((line) => line.includes('"SELECT 1, 2"')));
  assert.ok(lines.every((line) => !/\n/.test(line)));
});

test('history: coverage per node with a warning for a thin one, rows with their span and "same time" buttons, empty and truncated states', () => {
  const {run, c} = context();
  const hour = 3600 * 1_000_000;
  const data = {instance_id: 'rm-x', start_us: SNAP, end_us: SNAP + hour, truncated: true,
    retention: {interval_seconds: 60, nodes: []}, nodes: [{node_id: 'rn-primary00000001', role: 'primary', zone: 'cn-example-a'}, {node_id: 'rn-secondary0000b', role: 'secondary', zone: 'cn-example-b'}],
    coverage: [{node_id: 'rn-primary00000001', snapshots: 59, first_us: SNAP, last_us: SNAP + hour, most_abnormal: 3}, {node_id: 'rn-secondary0000b', snapshots: 10, first_us: SNAP, last_us: SNAP + 600_000_000, most_abnormal: 1}],
    sessions: [{node_id: 'rn-secondary0000b', session_id: 312, first_us: SNAP + 60_000_000, last_us: SNAP + 3_600_000_000, seen: 60, user: 'app', client: '10.0.0.1', database: 'shop',
      command: 'Sleep', state: '', max_seconds: 3600, max_trx_seconds: 3700, kinds: ['long_trx', 'idle_trx'], holder: true, holder_basis: 'metadata_locks', blocking: [{schema:'shop', table:'products', waiting_session_id:99}], thread_id:312, client_endpoint:'10.0.0.1:51000', trx_started:'2026-01-01 00:00:00', sql: ''}]};
  c.data = data;
  const out = run('sessionHistoryHtml(data)');
  assert.match(out, /59 次快照（这个窗口里应有约 60 次）/);
  assert.match(out, /10 次快照（这个窗口里应有约 60 次） <span class="chip warn" title="空白不等于没有异常">留存有缺口/);
  assert.match(out, /快照少于应有数量的 70%/);
  assert.match(out, /疑似持锁/);
  assert.match(out, /→ [^<]+（59 分钟）|→ [^<]+（59 分 0 秒）|→ [^<]+（1 小时 0 分）|→ [^<]+（59 分/);
  assert.match(out, /data-session-around="1790000060000000"/);
  assert.match(out, /只列出最近的一部分/);
  data.sessions = []; data.truncated = false; data.coverage = [];
  const silent = run('sessionHistoryHtml(data)');
  assert.match(silent, /0 次快照（这个窗口里应有约 60 次） <span class="chip warn"/);        // a node with no snapshot at all is a gap, not a quiet node
  data.nodes = [];
  const empty = run('sessionHistoryHtml(data)');
  assert.match(empty, /这个窗口里没有任何快照/);
  assert.match(empty, /这个窗口里没有留存到异常会话/);
});

test('the retention strip says on, off, or failing, and what to do', () => {
  const {run, c} = context();
  const on = {enabled: true, interval_seconds: 60, retention_days: 7, nodes: [{node_id: 'a', last_ok_us: SNAP, consecutive_failures: 0}, {node_id: 'b', last_ok_us: SNAP, consecutive_failures: 0}], store: {abnormal_sessions: 12, snapshots: 3400}};
  c.on = on;
  let view = run('sessionRetentionHtml(on)');
  assert.equal(view.kind, 'info');
  assert.match(view.html, /留存已开启/);
  assert.match(view.html, /每 60 秒读一次每个节点，只存异常会话，保留 7 天 · 2 个节点读取正常/);
  assert.match(view.html, /已存 12 条异常会话、3,400 次快照/);
  on.nodes[1] = {node_id: 'b', last_ok_us: SNAP, consecutive_failures: 3, last_error: {code: 'das_throttled'}};
  view = run('sessionRetentionHtml(on)');
  assert.equal(view.kind, 'warning');
  assert.match(view.html, /1 \/ 2 个节点最近读取失败（DAS 限流，稍后再刷新）/);
  c.off = {...on, enabled: false};
  view = run('sessionRetentionHtml(off)');
  assert.match(view.html, /留存已关闭/);
  assert.match(view.html, /data\/session-retention\.json/);
  assert.equal(run('sessionRetentionHtml(null)'), null);
});

test('the instance and node lists come from the collected nodes, primary first, defaulting to the primary instance', () => {
  const status = {primaryInstance: {instanceId: 'rm-prod'}, slowLogs: [
    {instanceId: 'rm-test', nodeId: 'rn-t1', label: 'demo-test', role: 'primary', zone: 'cn-example-a'},
    {instanceId: 'rm-prod', nodeId: 'rn-b', label: 'demo-main', role: 'secondary', zone: 'cn-example-b'},
    {instanceId: 'rm-prod', nodeId: 'rn-p', label: 'demo-main', role: 'primary', zone: 'cn-example-a'},
    {instanceId: 'rm-prod', nodeId: 'rn-b', label: 'demo-main', role: 'secondary', zone: 'cn-example-b'},
    {instanceId: 'rm-prod', nodeId: '', label: 'demo-main'}]};
  const {run, nodes} = context({status});
  nodes['#sessions-instance'] = {innerHTML: '', value: '', options: []};
  nodes['#sessions-node'] = {innerHTML: '', value: ''};
  run('syncSessionControls()');
  assert.equal(nodes['#sessions-instance'].value, 'rm-prod');
  assert.match(nodes['#sessions-instance'].innerHTML, /<option value="rm-test">demo-test<\/option>/);
  const options = [...nodes['#sessions-node'].innerHTML.matchAll(/<option value="([^"]*)">([^<]*)<\/option>/g)].map((m) => [m[1], m[2]]);
  assert.deepEqual(options, [['', '全部节点'], ['rn-p', '主节点 · 可用区 A · rn-p'], ['rn-b', '备节点 · 可用区 B · rn-b']]);
});

test('the request carries the instance, the node and only the thresholds that were filled in; no instance is an error', async () => {
  const {run, nodes, calls} = context({api: async () => payload()});
  nodes['#sessions-instance'] = {value: 'rm-x'};
  nodes['#sessions-node'] = {value: 'rn-secondary0000b'};
  nodes['#sessions-blocking'] = {value: '45'};
  nodes['#sessions-trx'] = {value: ''};
  nodes['#sessions-idle'] = {value: ' 5 '};
  await run('loadSessions()');
  assert.equal(new URL(calls[0][0], 'http://x').pathname, '/api/sessions');
  const params = new URL(calls[0][0], 'http://x').searchParams;
  assert.deepEqual([params.get('instance'), params.get('nodeId'), params.get('blockingSeconds'), params.get('trxSeconds'), params.get('idleTrxSeconds')], ['rm-x', 'rn-secondary0000b', '45', null, '5']);
  assert.match(nodes['#sessions-summary'].innerHTML, /异常会话/);
  assert.match(nodes['#sessions-meta'].textContent, /快照时间/);
  nodes['#sessions-instance'].value = '';
  assert.throws(() => run('sessionsQueryString()'), /请先选择一个实例/);
});

test('delegated clicks: tabs, stats rows, SQL expand and the mode switch work from data attributes', () => {
  const {run, c, nodes} = context();
  nodes['#sessions-history'] = {hidden: true, innerHTML: ''};
  c.data = payload();
  run('sessionsState.data = data');
  const target = (attrs) => ({closest: (selector) => (Object.keys(attrs).some((k) => selector.includes(k)) ? {dataset: attrs[Object.keys(attrs).find((k) => selector.includes(k))]} : null)});
  run('sessionsClick').call(null, {target: target({'data-session-tab': {sessionTab: 'all'}})});
  assert.equal(run('sessionsState.tab'), 'all');
  run('sessionsClick')({target: target({'data-session-filter': {sessionFilter: 'database', sessionValue: 'dw'}})});
  assert.equal(run('sessionsState.filters.database'), 'dw');
  run('sessionsClick')({target: target({'data-session-clear': {sessionClear: 'database'}})});
  assert.equal(run('sessionsState.filters.database'), '');
  run('sessionsClick')({target: target({'data-session-sql': {sessionSql: 'rn-primary00000001:44'}})});
  assert.equal(run('sessionsState.expanded.has("rn-primary00000001:44")'), true);
  assert.match(run('sessionListHtml()'), /sql-cell is-open/);
  run('sessionsClick')({target: target({'data-session-sql': {sessionSql: 'rn-primary00000001:44'}})});
  assert.equal(run('sessionsState.expanded.has("rn-primary00000001:44")'), false);
  run('sessionsClick')({target: target({'data-session-mode': {sessionMode: 'history'}})});
  assert.equal(run('sessionsState.mode'), 'history');
});

function timers() {
  const pending = new Map();
  let sequence = 0;
  return {
    now: 0,
    set(fn, delay) { pending.set(++sequence, {at: this.now + delay, fn}); return sequence; },
    clear(id) { pending.delete(id); },
    async advance(ms) {
      const finish = this.now + ms;
      const settle = () => new Promise(resolve => setImmediate(resolve));
      await settle();
      while (true) {
        const [id, entry] = [...pending.entries()].sort((a,b) => a[1].at - b[1].at)[0] || [];
        if (!entry || entry.at > finish) break;
        this.now = entry.at; pending.delete(id); entry.fn(); await settle();
      }
      this.now = finish;
    },
  };
}

const watchStatus = {primaryInstance:{instanceId:'rm-x'}, slowLogs:[
  {instanceId:'rm-x', nodeId:'rn-primary00000001', role:'primary'},
  {instanceId:'rm-x', nodeId:'rn-secondary0000b', role:'secondary'},
  {instanceId:'rm-test', nodeId:'rn-test', role:'primary'},
]};
const retention = {enabled:true, interval_seconds:60, retention_days:7, nodes:[], store:{}};
const liveRead = url => url.startsWith('/api/sessions?');
const params = url => new URL(url,'http://fixture').searchParams;
const oneNode = (url, rows = [], n = {}) => {
  const q = params(url);
  const scope = q.get('scope');
  return {instance_id:q.get('instance'), nodes:[node(q.get('nodeId'),'primary',rows,
    {source:'mysql', ...(scope === 'active' ? {session_scope:scope} : {}), ...n})]};
};

test('a real nav click starts the live watch on status arrival; quiet then blocked appears in the next four-second tick', async () => {
  const clock = timers();
  let waiting = false, resolveSlow;
  const {run, nodes, calls} = context({clock, api: (url) => {
    if (!liveRead(url)) return retention;
    if (params(url).get('nodeId') === 'rn-secondary0000b') return new Promise(resolve => { resolveSlow = () => resolve(oneNode(url, [], {source:'das'})); });
    return oneNode(url, waiting ? [row(85,{active:true, waiting:true, kinds:['lock_wait'], seconds:0})] : [],
      {observed_at_us: SNAP + clock.now * 1000, holders:{waiters:Number(waiting), oldest_wait_s:0, confirmed:0, status:'ok'}});
  }});
  run('window = {scrollTo() {}}; switchView("sessions")');
  await clock.advance(0);
  assert.equal(calls.filter(([u]) => liveRead(u)).length, 0);
  run(`state.status = ${JSON.stringify(watchStatus)}; onSessionsStatus()`);
  await clock.advance(0);
  assert.match(nodes['#sessions-summary'].innerHTML, /读取中/);
  assert.equal(calls.filter(([u]) => liveRead(u)).length, 2);
  assert.equal(params(calls.find(([u]) => liveRead(u))[0]).get('scope'),'active');
  waiting = true;
  await clock.advance(3999);
  assert.doesNotMatch(nodes['#sessions-holders'].innerHTML, /个等待/);
  await clock.advance(1);
  assert.match(nodes['#sessions-holders'].innerHTML, /1 个等待，最长 0 秒/);
  assert.match(nodes['#sessions-list'].innerHTML, /选择会话 85/);
  assert.equal(calls.filter(([u]) => liveRead(u)).length, 3, 'a pending slow node was never requested twice');
  waiting = false;
  await clock.advance(4000);
  assert.equal(nodes['#sessions-holders'].innerHTML,'');
  resolveSlow(); await clock.advance(0);
  assert.match(nodes['#sessions-meta'].textContent, /从 DAS 读取/);
  assert.equal(calls.filter(([u]) => liveRead(u) && params(u).get('nodeId') === 'rn-secondary0000b').length, 1);
});

test('scope changes, all-rows mode, history and visibility use the same watch and discard old responses', async () => {
  const clock = timers();
  let finish;
  const {run, nodes, calls, events, c} = context({clock, status:watchStatus, api: (url) => {
    if (!liveRead(url)) return retention;
    if (params(url).get('nodeId') === 'rn-secondary0000b') return new Promise(resolve => { finish = () => resolve(oneNode(url,[row(86,{active:true,kinds:['lock_wait']})])); });
    return oneNode(url, params(url).has('scope') ? [] : [quiet]);
  }});
  const reads = () => calls.filter(([u]) => liveRead(u));
  run('window = {scrollTo() {}}; switchView("sessions")');
  await clock.advance(0);
  const oldSignal = reads()[1][1].signal;
  nodes['#sessions-instance'].value = 'rm-test';
  run('sessionsChange({target:{id:"sessions-instance"}})');
  await clock.advance(0);
  assert.equal(oldSignal.aborted,true);
  finish(); await clock.advance(0);
  assert.equal(run('sessionsState.data.instance_id'),'rm-test');
  assert.deepEqual(JSON.parse(run('JSON.stringify(sessionsState.data.nodes.map(n=>n.node_id))')),['rn-test']);
  run('sessionsClick({target:{closest:q=>q === "[data-session-tab]" ? {dataset:{sessionTab:"all"}} : null}})');
  await clock.advance(0);
  assert.equal(params(reads().at(-1)[0]).has('scope'),false);
  assert.match(nodes['#sessions-list'].innerHTML,/选择会话 7/);
  c.document.hidden = true; events.visibilitychange();
  const before = reads().length;
  await clock.advance(8000);
  assert.equal(reads().length,before);
  c.document.hidden = false; events.visibilitychange();
  await clock.advance(0);
  assert.equal(reads().length,before+1);
  run('setSessionsMode("history"); onSessionsStatus()');
  await clock.advance(8000);
  assert.equal(reads().length,before+1);
  run('setSessionsMode("live")'); await clock.advance(0);
  assert.equal(reads().length,before+2);
  run('switchView("audit")'); await clock.advance(8000);
  assert.equal(reads().length,before+2);
});

test('switching scope clears old snapshots and rejects a slow answer for the old instance', async () => {
  let finish;
  const {run,c,nodes} = context({api: () => new Promise(resolve => { finish = resolve; })});
  nodes['#sessions-instance'] = {value:'rm-x'}; nodes['#sessions-node'] = {value:''};
  c.data=payload(); run('sessionsState.data=data; sessionsState.selected=new Set(["rn-primary00000001:44"])');
  const pending=run('loadSessions()');
  nodes['#sessions-node'].value='rn-secondary0000b';
  run('sessionsChange({target:{id:"sessions-node"}})');
  assert.equal(run('sessionsState.data'),null);
  assert.equal(run('sessionsState.selected.size'),0);
  assert.equal(nodes['#sessions-summary'].innerHTML,'');
  finish(payload()); await pending;
  assert.equal(run('sessionsState.data'),null);
  assert.match(nodes['#sessions-meta'].textContent,/旧快照与勾选已清除/);
});

test('mobile session tabs and actions wrap instead of collapsing or clipping', () => {
  const css=web('app.css');
  assert.match(css,/\.session-list-head > #sessions-tabs\s*\{[^}]*flex:\s*1 0 100%[^}]*flex-wrap:\s*wrap/);
  assert.match(css,/\.session-list-head \.session-actions\s*\{[^}]*flex-wrap:\s*wrap/);
});

test('history SQL opens the selected original, escapes it and copies every character', async () => {
  const {run, c, nodes} = context();
  const sql = 'SELECT "<script>x</script>",\n  ' + '商品🧪'.repeat(9000) + '\nGROUP BY c_id LIMIT 50;';
  c.data = {instance_id: 'rm-x', start_us: SNAP, end_us: SNAP + 60_000_000, nodes: [], coverage: [],
    sessions: [{...slow, node_id: 'rn-x', first_us: SNAP, last_us: SNAP, max_seconds: 99, sql, sql_chars: Array.from(sql).length, sql_truncated: false}]};
  run('sessionsState.mode = "history"; sessionsState.history = data');
  const out = run('sessionHistoryHtml(data)');
  assert.match(out, /data-session-history-sql="0"/);
  assert.doesNotMatch(out, /GROUP BY c_id LIMIT 50/); // the list remains a short preview
  run('sessionsClick({target:{closest:s => s === "[data-session-history-sql]" ? {dataset:{sessionHistorySql:"0"}} : null}})');
  assert.equal(nodes.drawerShown, true);
  assert.equal(nodes['#detail-title'].textContent, '会话 SQL 原文');
  assert.match(nodes['#detail-body'].innerHTML, /GROUP BY c_id LIMIT 50;/);
  assert.doesNotMatch(nodes['#detail-body'].innerHTML, /<script>x/);
  assert.match(nodes['#detail-body'].innerHTML, /&lt;script&gt;x&lt;\/script&gt;/);
  let copied;
  c.navigator = {clipboard: {writeText: async value => { copied = value; }}};
  await run('copySessionSql()');
  assert.equal(copied, sql);
  c.warningRow = {sql: 'prefix', sql_chars: 5000};
  assert.equal(run('sessionSqlWarning(warningRow)'), '文本已截断');
  c.warningRow = {sql: 'legacy', sql_chars: null, sql_truncated: null};
  assert.equal(run('sessionSqlWarning(warningRow)'), '旧版记录可能截断');
  c.warningRow = {sql: 'upstream prefix', sql_chars: 15, sql_truncated: true};
  assert.equal(run('sessionSqlWarning(warningRow)'), '文本已截断');
});

test('SQL copy falls back on HTTP and never reports a rejected copy as success', async () => {
  const {run,c,nodes,toasts} = context();
  c.data = {...slow, sql: 'SELECT 1;'};
  run('showSessionSql(data)');
  c.navigator = {clipboard: {writeText: async () => { throw new Error('denied'); }}};
  let selected = false;
  nodes['textarea.session-sql-text'] = {select() { selected = true; }};
  c.document.execCommand = () => true;
  await run('copySessionSql()');
  assert.equal(selected, true);
  assert.deepEqual(toasts.at(-1), ['success', '已复制原文']);
  c.document.execCommand = () => false;
  await run('copySessionSql()');
  assert.equal(toasts.at(-1)[0], 'error');
});

/* ---------------------------- MongoDB ---------------------------- */

const MONGO = 'dds-example0000000';
const HOST1 = 'dds-example00000001.mongodb.cn-example.rds.aliyuncs.com';
const mongoRow = (opid, extra = {}) => row(opid, {connection: `conn${Math.abs(opid)}`, command_name: 'aggregate', user: 'mongo-go-driver@2.4.0', client: '10.0.0.2',
  database: 'appdb.orders_70', command: 'command', state: 'IXSCAN { shop_id: 1 }', sql: '{"aggregate": "orders_70"}', ...extra});
const mongoPayload = () => ({instance_id: MONGO, engine: 'mongo', thresholds: {blocking_s: 30}, partial: false, generated_us: SNAP, nodes: [
  {...node('100000001', 'primary', [mongoRow(503368306, {seconds: 45, active: true, running: true, kinds: ['long_running']}), mongoRow(7, {active: true, running: true})]), host: HOST1, instance_id: MONGO},
  {...node('100000003', 'hidden', [row(0, {session_id: null, user: '', command: '', protected: '没有 opid'})]), host: '', instance_id: MONGO}]});
const mongoStatus = {enabled: true, interval_seconds: 60, retention_days: 7, nodes: [], store: {}, mongo: [{instance_id: MONGO, label: 'demo-mongo', nodes: [
  {node_id: '100000001', role: 'primary', zone: 'cn-example-a', host: HOST1}, {node_id: '100000002', role: 'secondary', zone: 'cn-example-a', host: 'h2'},
  {node_id: '100000003', role: 'hidden', zone: 'cn-example-a', host: ''}]}]};

test('MongoDB instances join the list from the retention status, members primary first, and the transaction thresholds are hidden for them', async () => {
  const status = {primaryInstance: {instanceId: 'rm-prod'}, slowLogs: [{instanceId: 'rm-prod', nodeId: 'rn-p', label: 'demo-main', role: 'primary'}]};
  const {run, nodes, lists} = context({status, api: async () => mongoStatus});
  nodes['#sessions-instance'] = {innerHTML: '', value: '', options: []};
  nodes['#sessions-node'] = {innerHTML: '', value: ''};
  const trx = {hidden: false}, idle = {hidden: false};
  lists['[data-session-mysql-only]'] = [trx, idle];
  await run('refreshSessionsRetention()');
  assert.match(nodes['#sessions-instance'].innerHTML, /<option value="dds-example0000000">demo-mongo（MongoDB）<\/option>/);
  assert.equal(nodes['#sessions-instance'].value, 'rm-prod');                              // the RDS primary instance stays the default
  assert.equal(trx.hidden, false);
  nodes['#sessions-instance'].value = MONGO;
  run('syncSessionControls()');
  const options = [...nodes['#sessions-node'].innerHTML.matchAll(/<option value="([^"]*)">([^<]*)<\/option>/g)].map((m) => [m[1], m[2]]);
  assert.deepEqual(options, [['', '全部节点'], ['100000001', '主节点 · 可用区 A · 100000001'], ['100000002', '备节点 · 可用区 A · 100000002'],
    ['100000003', '隐藏节点 · 可用区 A · 100000003']]);
  assert.deepEqual([trx.hidden, idle.hidden], [true, true]);
});

test('a MongoDB snapshot reads with operation labels, only the blocking threshold, and opid with its connection', async () => {
  const {run, nodes, calls} = context({api: async () => mongoPayload()});
  nodes['#sessions-instance'] = {value: MONGO};
  nodes['#sessions-node'] = {value: ''};
  nodes['#sessions-blocking'] = {value: '20'};
  nodes['#sessions-trx'] = {value: '9'};
  await run('loadSessions()');
  const params = new URL(calls[0][0], 'http://x').searchParams;
  assert.deepEqual([params.get('instance'), params.get('blockingSeconds'), params.get('trxSeconds')], [MONGO, '20', null]);
  assert.match(nodes['#sessions-summary'].innerHTML, /异常操作/);
  assert.match(nodes['#sessions-summary'].innerHTML, /隐藏节点/);
  assert.match(nodes['#sessions-stats'].innerHTML, /按驱动[^]*按集合/);
  run('sessionsState.tab = "all"; renderSessionsList()');
  const list = nodes['#sessions-list'].innerHTML;
  assert.match(list, /<th>opid<\/th><th>驱动<\/th><th>来源<\/th><th>集合<\/th><th>操作 \/ 计划<\/th><th>执行时间<\/th><th>异常原因<\/th><th>命令<\/th>/);
  assert.doesNotMatch(list, /事务时长/);
  assert.match(list, /<td>503368306<br><span class="muted">conn503368306<\/span><\/td>/);
  assert.match(list, /操作运行过久/);
  assert.match(list, /生成 killOp 语句/);
  assert.match(list, /disabled title="没有 opid：不生成 killOp 语句"/);
});

test('MongoDB killOp: the request carries connection and command name; one block per member with its own connect line and copy button', async () => {
  const answer = {engine: 'mongo', mode: 'killop', kills: 1, generated_us: SNAP, text: 'all', checks: [], statements: [], session_ids: [503368306],
    skipped: [{node_id: '100000001', session_id: 7, reason: '驱动探活 / 认证'}],
    nodes: [{node_id: '100000001', role: 'primary', zone: 'cn-example-a', host: HOST1, connect: `mongosh "mongodb://${HOST1}:3717/admin?directConnection=true" -u <账号> -p`,
      text: 'db.adminCommand({killOp: 1, op: 503368306});\n', snapshot_us: SNAP, session_ids: [503368306], statements: ['k'], checks: [], skipped: []}]};
  const {run, c, calls, nodes} = context({api: async () => answer});
  c.data = mongoPayload();
  run('sessionsState.data = data; sessionsState.tab = "all"; sessionsState.selected = new Set(["100000001:503368306", "100000001:7"])');
  await run('generateSessionKill()');
  const body = JSON.parse(calls[0][1].body);
  assert.equal(body.instance, MONGO);
  const sent = body.nodes[0].sessions.find((s) => s.session_id === 503368306);
  assert.equal(sent.connection, 'conn503368306');
  assert.equal(sent.command_name, 'aggregate');
  assert.equal(nodes['#detail-title'].textContent, 'killOp 语句（MongoDB）');
  const html = nodes['#detail-body'].innerHTML;
  assert.match(html, /直连该成员/);
  assert.match(html, /只生成 killOp 语句，不执行，没有别的命令/);
  assert.doesNotMatch(html, /第一行核对|currentOp|forEach|务必先跑核对/);                 // killOp lines only: no check script is announced
  assert.doesNotMatch(html, /data-session-killmode/);                                    // one mode only: killOp
  assert.match(html, /mongosh &quot;mongodb:\/\/dds-example00000001\.mongodb/);
  assert.match(html, /db.adminCommand\(\{killOp: 1, op: 503368306}\);/);
  assert.equal(html.match(/data-session-copy="0"/g).length, 1);
  assert.match(html, /跳过 1 个：7（驱动探活 \/ 认证）/);
  let copied = '';
  c.navigator = {clipboard: {writeText: async (text) => { copied = text; }}};
  run('copySessionKill("0")');
  assert.equal(copied, answer.nodes[0].text);
});

test('MongoDB CSV export uses operation columns', () => {
  const {run, c, downloads} = context();
  c.data = mongoPayload();
  run('sessionsState.data = data; exportActiveSessions()');
  const text = downloads[0].parts[1];
  assert.match(text, /^成员,角色,opid,连接,驱动,来源,集合,操作,执行计划,执行秒,异常原因,命令/);
  assert.match(text, /100000001,主节点,503368306,conn503368306,mongo-go-driver@2\.4\.0/);
});
