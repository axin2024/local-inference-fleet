'use strict';

const byId = (id) => document.getElementById(id);
const value = (id) => byId(id).value.trim();
const set = (id, text) => { byId(id).textContent = text; };
const list = (items) => items ?? [];
const bytes = (amount) => amount == null ? '—' : (amount / 1048576).toLocaleString('zh-CN', { maximumFractionDigits: 1 }) + ' MiB';
const date = (stamp) => stamp ? new Date(stamp).toLocaleString('zh-CN') : '—';
let credential = '';
let activeTab = 'overview';
let identity;
let auth = new AbortController();
let nodes = [];
let packs = [];
let inference;
let timelineObject = '';
let timelineBefore;
let requestPage = new URLSearchParams();
let requestBefore;
let pendingBatch;
let pendingRoute;
let lastBatch;
let batchRetries = new Map();
let capacityView;
let lastPlan;
let legacyPreview;

function notice(message, level = '') {
  const target = byId('notice');
  target.textContent = message;
  target.dataset.level = level;
  target.hidden = !message;
}

async function request(path, options = {}) {
  const session = auth;
  const headers = new Headers(options.headers);
  headers.set('Authorization', 'Bearer ' + credential);
  if (options.body !== undefined) headers.set('Content-Type', 'application/json');
  const signal = options.signal ? AbortSignal.any([session.signal, options.signal]) : session.signal;
  const response = await fetch(path, { ...options, headers, signal, cache: 'no-store' });
  session.signal.throwIfAborted();
  if (!response.ok) {
    const payload = await response.json().catch(() => ({}));
    session.signal.throwIfAborted();
    const error = new Error(payload.error?.message ?? payload.message ?? ('HTTP ' + response.status));
    error.status = response.status;
    error.receipt = payload.reservation_id ? payload : undefined;
    throw error;
  }
  return response;
}

async function json(path, body) {
  const session = auth;
  const options = body === undefined ? {} : { method: 'POST', body: JSON.stringify(body) };
  const result = await (await request(path, options)).json();
  session.signal.throwIfAborted();
  return result;
}

function table(id, titles, rows) {
  const target = byId(id);
  target.replaceChildren();
  if (!rows.length) {
    target.textContent = '暂无记录';
    return;
  }
  const element = document.createElement('table');
  const header = element.createTHead().insertRow();
  for (const title of titles) {
    const cell = document.createElement('th');
    cell.scope = 'col';
    cell.textContent = title;
    header.append(cell);
  }
  const body = element.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const entry of values) {
      const cell = row.insertCell();
      if (entry instanceof Node) cell.append(entry);
      else cell.textContent = entry ?? '—';
    }
  }
  target.append(element);
}

function summaries(id, entries) {
  const container = byId(id);
  container.replaceChildren();
  if (!entries.length) container.textContent = '暂无记录';
  for (const [title, details] of entries) {
    const item = document.createElement('div');
    item.className = 'entry';
    const heading = document.createElement('strong');
    heading.textContent = title;
    const detail = document.createElement('p');
    detail.textContent = details;
    item.append(heading, detail);
    container.append(item);
  }
}

function options(id, items) {
  const select = byId(id);
  const old = select.value;
  select.replaceChildren(new Option('请选择', ''));
  for (const [label, identifier] of items) select.append(new Option(label, identifier));
  if (items.some(([, identifier]) => old === identifier)) select.value = old;
}

function drainButton(item) {
  if (item.state !== 'ready') return '—';
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'secondary';
  button.textContent = '停止接收新请求';
  button.addEventListener('click', () => handle(async () => {
    await json('/api/instances/' + encodeURIComponent(item.id) + '/drain', {});
    notice('实例已开始排空');
    await overview();
  }));
  return button;
}

async function overview() {
  const [nodeResult, instanceResult, packResult] = await Promise.all([
    json('/api/nodes'), json('/api/instances'), json('/api/packs'),
  ]);
  nodes = list(nodeResult);
  packs = list(packResult);
  const instances = list(instanceResult);
  const ready = instances.filter((item) => item.state === 'ready');
  set('online', nodes.filter((item) => item.available).length);
  set('ready', ready.length);
  set('slots', ready.reduce((sum, item) => sum + item.slots - item.used_slots, 0));
  set('versions', packs.length);
  table('nodes', ['节点', '状态', '设备', '内存预算', '显存预算', '磁盘空闲 / 分发预算', '最近心跳'], nodes.map((item) => [
    item.id, item.available ? '在线' : item.retired ? '已退役' : '离线', item.device,
    bytes(item.ram_bytes), bytes(item.vram_bytes), bytes(item.disk_free_bytes) + ' / ' + bytes(item.disk_budget_bytes), date(item.last_heartbeat),
  ]));
  table('instances', ['实例', '节点', '状态', '执行', '槽位', '探针 ms', '复用 / 下载', '操作'], instances.map((item) => [
    item.id, item.node, item.failure ? item.state + ' / ' + deploymentFailure(item) : item.state, item.execution,
    item.used_slots + ' / ' + item.slots, item.probe_ms, bytes(item.reused_bytes) + ' / ' + bytes(item.fetched_bytes), drainButton(item),
  ]));
  summaries('packs', packs.map(({ manifest, digest }) => [
    [manifest.model, manifest.version, manifest.quantization].join(' · '),
    manifest.license + ' · ' + digest,
  ]));
  options('deploy-node', nodes.filter((item) => item.available).map((item) => [item.id, item.id]));
  const versions = packs.map(({ manifest, digest }) => [manifest.model + ' / ' + manifest.version, digest]);
  options('deploy-pack', versions);
  options('batch-pack', versions);
  const selected = new Set(Array.from(byId('batch-nodes').selectedOptions, (option) => option.value));
  byId('batch-nodes').replaceChildren(...nodes.map((item) => new Option(
    item.id + (item.available ? '' : ' · 离线'), item.id, false, selected.has(item.id),
  )));
}

async function metrics() {
  const [record] = await Promise.all([json('/api/metrics'), renderRequests(reportFilter(true))]);
  table('hardware', ['节点', '时间', '空闲磁盘', '分发预算', '设备利用率'], list(record.hardware).map((item) => [
    item.node, date(item.time), bytes(item.disk_free_bytes), bytes(item.disk_budget_bytes),
    item.device_usage_ppm == null ? '缺采样' : (item.device_usage_ppm / 10000).toFixed(1) + '%',
  ]));
  summaries('benchmarks', list(record.benchmarks).map((item) => [
    item.node + ' · ' + date(item.created_at), JSON.stringify(item.result),
  ]));
}

async function capacity() {
  const [record, fair] = await Promise.all([json('/api/capacity'), json('/api/capacity/fair-windows')]);
  capacityView = record;
  set('capacity-outstanding', '未释放的预留 ' + record.outstanding_reservations);
  options('plan-pool', record.pools.map((p) => [p.pool + ' / ' + p.model, p.pool]));
  table('capacity-pools', ['池 / 修订', '模型', '当前副本范围', '每副本槽位', '引擎', '传输域'], record.pools.map((p) => [
    p.pool + ' / ' + p.revision, p.model, p.min_replicas + '–' + p.max_replicas, p.slots_per_replica, p.engine, p.transfer_domain,
  ]));
  table('capacity-classes', ['等级 / 修订', '状态', '优先级', '队列 / 首字目标 ms', '预留预算（输入 / 输出）', '应用', '允许替代'], record.service_classes.map((c) => [
    c.service_class + ' / ' + c.service_class_rev, c.enabled ? '启用' : '关闭', c.priority,
    c.max_queue_ms + ' / ' + c.target_ttft_ms, c.input_budget + ' / ' + c.output_budget, c.applications.join(', '), c.fallbacks.join(', '),
  ]));
  table('capacity-profiles', ['画像', '量化 / 引擎', '设备', '来源', '槽位 / 样本', '冷启动 / 热启动 ms', '预填充 / 解码 Token/s', '样本时间'], record.profiles.map((p) => [
    p.profile_id, p.quantization + ' / ' + p.engine, p.device, p.source === 'measured' ? '实测' : '估算', p.slots + ' / ' + p.samples,
    (p.cold_ms ?? '—') + ' / ' + (p.warm_ms ?? '—'), (p.prefill_tokens_per_second ?? '—') + ' / ' + (p.decode_tokens_per_second ?? '—'), date(p.measured_at),
  ]));
  table('capacity-reservations', ['预留', '等级', '模型 / 池', '状态', '原因', '预留输入 / 输出', '释放时间'], record.recent_reservations.map((r) => [
    r.reservation_id, r.service_class, r.model + ' / ' + (r.actual_pool ?? r.pool), r.state, r.queue_reason,
    r.input_tokens + ' / ' + r.max_output_tokens, date(r.released_at),
  ]));
  table('capacity-actions', ['池 / 决策', '操作', '原因', '实例状态', '预热 / 探针 ms', '时间'], record.actions.map((a) => [
    a.pool + ' / ' + a.scaling_id, a.action, a.reason, [a.instance_state, a.instance_failure].filter(Boolean).join(' / '),
    (a.warmup_ms ?? '—') + ' / ' + (a.probe_ms ?? '—'), date(a.created_at),
  ]));
  table('capacity-windows', ['采样时间', '资源池', '就绪 / 预热', '排队 / 执行', '观测首字 / 目标 ms'], record.windows.map((w) => [
    date(w.window_start), w.pool, w.ready_replicas + ' / ' + w.warming_replicas, w.pending + ' / ' + w.active,
    (w.observed_ttft_ms ?? '—') + ' / ' + (w.target_ttft_ms ?? '—'),
  ]));
  table('capacity-fair', ['调度组', '窗口', '权重', '获准请求'], fair.map((w) => [w.group, w.window_sequence, w.weight, w.admitted]));
  table('capacity-evaluations', ['评估', '任务 / 域', '样本', '主 / 替代 / 门槛（基点）', '状态', '操作'], record.evaluations.map((e) => [
    e.evaluation_id, e.task + ' / ' + e.transfer_domain, e.samples, [e.primary_score_bps, e.alternate_score_bps, e.minimum_score_bps].join(' / '),
    e.revoked_at ? '已撤销' : '已生效', evaluationAction(e),
  ]));
  const admin = identity.role === 'admin';
  for (const option of byId('capacity-type').options) option.disabled = !admin && option.value !== 'profiles';
  if (!admin) byId('capacity-type').value = 'profiles';
  updateConfigType();
}

function evaluationAction(e) {
  if (e.revoked_at || identity.role !== 'admin') return '—';
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'secondary';
  button.textContent = '撤销';
  button.addEventListener('click', () => handle(async () => {
    await json('/api/capacity/evaluations/' + e.evaluation_id + '/revoke', {});
    await capacity();
  }));
  return button;
}

function updateConfigType() {
  const named = ['pools', 'classes'].includes(value('capacity-type'));
  byId('capacity-name-label').hidden = !named;
  byId('capacity-name').required = named;
  byId('capacity-load-config').textContent = named ? '读取当前配置' : '填写样例';
}

function loadCapacityConfig() {
  const kind = value('capacity-type');
  const name = value('capacity-name');
  const templates = {
    pools: { revision: 0, pack: '', engine: '', transfer_domain: 'local', nodes: [], allow_cpu: true, min_replicas: 1,
      max_replicas: 1, window_ms: 2000, cooldown_ms: 6000, max_context: 2048,
      tariff: { revision: 1, input_micros_per_million: 0, output_micros_per_million: 0 } },
    classes: { service_class_rev: 0, enabled: true, priority: 'interactive', max_queue_ms: 2500, target_ttft_ms: 1000,
      input_budget: 50000, output_budget: 10000, transfer_domain: 'local', applications: [], pools: [], fallbacks: [] },
    profiles: { pack: '', engine: '', device: '', source: 'estimated', slots: 1, samples: 0 },
    evaluations: { primary_pack: '', alternate_pack: '', task: 'chat', transfer_domain: 'local', report_sha256: '',
      samples: 0, primary_score_bps: 0, alternate_score_bps: 0, minimum_score_bps: 0 },
  };
  const prior = kind === 'pools' ? capacityView?.pools.find((p) => p.pool === name) :
    kind === 'classes' ? capacityView?.service_classes.find((c) => c.service_class === name) : undefined;
  byId('capacity-body').value = JSON.stringify(prior ?? templates[kind], null, 2);
}

async function showReservation(id, target) {
  const record = await json('/inference/reservations/' + encodeURIComponent(id));
  set(target, JSON.stringify(record, null, 2));
  byId(target).hidden = false;
}

function renderPlan(plan) {
  lastPlan = plan;
  const measured = plan.samples.filter((sample) => sample.service_time_source === 'recorded-execution').length;
  set('plan-meta', '历史样本 ' + plan.samples.length + ' · 复用实测服务时间 ' + measured + ' · ' + plan.trace_sha256);
  const policies = [['固定', plan.fixed], ['弹性', plan.elastic]];
  table('plan-result', ['策略', '就绪峰值 / 上限', '完成', '等待超时', '取消', '首字超目标', '首字 P95 ms'], policies.map(([label, r]) => [
    label, r.peak_ready_replicas + ' / ' + r.maximum_replicas, r.completed, r.queue_timeouts, r.cancelled, r.missed_ttft_slo, r.ttft_p95_ms,
  ]));
  table('plan-actions', ['试算毫秒', '弹性操作', '目标副本'], plan.elastic.actions.map((a) => [a.at_ms, a.action, a.replicas]));
  byId('export-plan').hidden = false;
}

function reportFilter(withState) {
  const params = new URLSearchParams();
  if (value('filter-model')) params.set('model', value('filter-model'));
  if (withState && value('filter-state')) params.set('state', value('filter-state'));
  for (const name of ['from', 'until']) {
    if (value('filter-' + name)) params.set(name, new Date(value('filter-' + name)).toISOString());
  }
  return params;
}

async function renderRequests(params) {
  const record = await json('/api/requests?' + params.toString());
  requestPage = new URLSearchParams(params);
  requestPage.delete('before');
  requestBefore = record.next_before;
  byId('requests-older').hidden = requestBefore === undefined;
  table('requests', ['请求', '模型 / 版本', '节点 / 引擎', '状态', '排队 ms', '首字 ms', '生成 ms', '生成 Token', '完成时间'],
    list(record.requests).map((item) => [
      item.id, [item.model, item.attempt?.model_version].filter(Boolean).join(' / '),
      [item.node, item.attempt?.engine_ref].filter(Boolean).join(' / '), item.error_kind ? item.state + ' / ' + item.error_kind : item.state,
      item.queue_ms, item.first_token_ms, item.generation_ms, item.generated_tokens, date(item.ended_at),
    ]));
}

async function timeline(object, before) {
  const path = '/api/timeline/' + encodeURIComponent(object);
  const result = await json(before ? path + '?before=' + before : path);
  timelineObject = object;
  timelineBefore = result.next_before;
  byId('timeline-older').hidden = timelineBefore === undefined;
  table('timeline-events', ['时间', '操作者', '事件', '详情'], list(result.events).map((item) => [
    date(item.happened_at), item.actor, item.action, JSON.stringify(item.detail),
  ]));
}

async function handle(action) {
  try {
    await action();
  } catch (error) {
    if (error.name !== 'AbortError') notice(error.message, 'error');
  }
}

function showTab(tab) {
  activeTab = tab;
  for (const section of document.querySelectorAll('.tab')) section.hidden = !canView(section.id) || section.id !== tab;
  for (const button of document.querySelectorAll('[data-tab]')) {
    button.hidden = identity !== undefined && !canView(button.dataset.tab);
    if (button.dataset.tab === tab) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  }
}

function canView(tab) {
  if (tab === 'inference') return identity?.role === 'application' || identity?.role === 'admin';
  return identity?.role === 'operator' || identity?.role === 'admin';
}

function resetSession() {
  auth.abort();
  auth = new AbortController();
  identity = undefined;
  nodes = [];
  packs = [];
  pendingBatch = undefined;
  pendingRoute = undefined;
  lastBatch = undefined;
  batchRetries.clear();
  timelineObject = '';
  timelineBefore = undefined;
  requestPage = new URLSearchParams();
  requestBefore = undefined;
  inference = undefined;
  capacityView = undefined;
  lastPlan = undefined;
  legacyPreview = undefined;
  byId('cancel').disabled = true;
  for (const id of ['nodes', 'instances', 'packs', 'requests', 'hardware', 'benchmarks', 'timeline-events', 'batch-results', 'result', 'result-meta', 'usage', 'usage-range']) {
    byId(id).replaceChildren();
  }
  for (const id of ['route-output', 'request-receipt', 'timeline-older', 'batch-retry', 'requests-older']) {
    byId(id).hidden = true;
    if (id === 'route-output' || id === 'request-receipt') set(id, '');
  }
  for (const form of document.querySelectorAll('.tab form')) form.reset();
  for (const id of ['deploy-node', 'deploy-pack', 'batch-nodes', 'batch-pack']) byId(id).replaceChildren();
  for (const id of ['online', 'ready', 'slots', 'versions']) set(id, '—');
  for (const id of ['plan-pool', 'capacity-outstanding', 'capacity-pools', 'capacity-classes', 'capacity-profiles', 'capacity-reservations',
    'capacity-actions', 'capacity-windows', 'capacity-fair', 'capacity-evaluations', 'plan-meta', 'plan-result', 'plan-actions']) byId(id).replaceChildren();
  for (const id of ['capacity-reservation', 'infer-reservation-receipt', 'export-plan', 'legacy-adopt', 'legacy-result']) byId(id).hidden = true;
  set('capacity-reservation', '');
  set('infer-reservation-receipt', '');
  set('legacy-result', '');
  notice('');
}
function eventAction(id, name, action) {
  byId(id).addEventListener(name, (event) => {
    event.preventDefault();
    handle(action);
  });
}

for (const button of document.querySelectorAll('[data-tab]')) {
  button.addEventListener('click', () => handle(async () => {
    showTab(button.dataset.tab);
    if (!canView(activeTab)) return;
    if (activeTab === 'operations') await metrics();
    if (activeTab === 'capacity') await capacity();
    if (activeTab === 'overview' || activeTab === 'release') await overview();
  }));
}

eventAction('connect', 'submit', async () => {
  resetSession();
  credential = value('credential');
  byId('credential').value = '';
  showTab(activeTab);
  set('scope', '未连接');
  identity = await json('/api/identity');
  showTab(canView(activeTab) ? activeTab : identity.role === 'application' ? 'inference' : 'overview');
  set('scope', identity.tenant + ' / ' + identity.actor + ' / ' + identity.role);
  notice('连接成功');
  if (canView(activeTab) && activeTab === 'operations') await metrics();
  if (canView(activeTab) && activeTab === 'capacity') await capacity();
  if (canView(activeTab) && (activeTab === 'overview' || activeTab === 'release')) await overview();
});
eventAction('reload', 'click', overview);
eventAction('refresh-metrics', 'click', metrics);
eventAction('capacity-refresh', 'click', capacity);
eventAction('capacity-reservation-search', 'submit', () => showReservation(value('capacity-reservation-id'), 'capacity-reservation'));
eventAction('infer-inspect-reservation', 'submit', () => showReservation(value('infer-reservation-id'), 'infer-reservation-receipt'));
byId('capacity-type').addEventListener('change', updateConfigType);
eventAction('capacity-load-config', 'click', loadCapacityConfig);
eventAction('capacity-config', 'submit', async () => {
  const kind = value('capacity-type');
  const suffix = ['pools', 'classes'].includes(kind) ? '/' + encodeURIComponent(value('capacity-name')) : '';
  await json('/api/capacity/' + kind + suffix, JSON.parse(value('capacity-body')));
  await capacity();
  loadCapacityConfig();
  notice('已保存容量配置');
});
eventAction('capacity-plan', 'submit', async () => {
  renderPlan(await json('/api/capacity/plan', { pool: value('plan-pool'),
    from: new Date(value('plan-from')).toISOString(), until: new Date(value('plan-until')).toISOString(),
    fixed_replicas: Number(value('plan-fixed')), elastic_maximum: Number(value('plan-maximum')) }));
});
eventAction('legacy-preview', 'submit', async () => {
  const model = value('legacy-model');
  const domain = value('legacy-domain');
  const url = '/api/capacity/legacy-routes/' + encodeURIComponent(model);
  const plan = await json(url, { transfer_domain: domain });
  legacyPreview = { model, domain, url, digest: plan.preview_sha256 };
  set('legacy-result', JSON.stringify(plan, null, 2));
  byId('legacy-result').hidden = false;
  byId('legacy-adopt').hidden = plan.conflicts.length > 0 || identity.role !== 'admin';
});
eventAction('legacy-adopt', 'click', async () => {
  const preview = legacyPreview;
  if (!preview || preview.model !== value('legacy-model') || preview.domain !== value('legacy-domain')) {
    throw new Error('请先查看当前模型与传输域的对照结果');
  }
  await json(preview.url, { transfer_domain: preview.domain, preview_sha256: preview.digest });
  legacyPreview = undefined;
  byId('legacy-adopt').hidden = true;
  await capacity();
  notice('已采用固定池映射');
});
eventAction('export-plan', 'click', () => {
  if (!lastPlan) return;
  const uri = URL.createObjectURL(new Blob([JSON.stringify(lastPlan, null, 2) + '\n'], { type: 'application/json' }));
  const link = document.createElement('a');
  link.href = uri;
  link.download = 'capacity-plan-' + lastPlan.input.pool + '.json';
  link.click();
  setTimeout(() => URL.revokeObjectURL(uri), 1000);
});
eventAction('filter-requests', 'submit', () => renderRequests(reportFilter(true)));
eventAction('requests-older', 'click', () => {
  const params = new URLSearchParams(requestPage);
  params.set('before', requestBefore);
  return renderRequests(params);
});
eventAction('load-usage', 'click', async () => {
  const params = reportFilter(false);
  const until = params.get('until') ?? new Date().toISOString();
  const from = params.get('from') ?? new Date(Date.parse(until) - 86400000).toISOString();
  params.set('from', from);
  params.set('until', until);
  const rows = await json('/api/usage?' + params.toString());
  set('usage-range', date(from) + ' 至 ' + date(until));
  table('usage', ['模型 / 版本', '状态', '请求数', '输入 Token', '生成 Token', '有输出采样的请求'], rows.map((item) => [
    item.model + ' / ' + item.model_version, item.state, item.requests, item.prompt_tokens,
    item.generated_tokens, item.attempts_with_generated_tokens,
  ]));
});
eventAction('export-metrics', 'click', async () => {
  const response = await request('/api/metrics/export');
  const url = URL.createObjectURL(await response.blob());
  const link = document.createElement('a');
  link.href = url;
  link.download = 'fleet-metrics.json';
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});
eventAction('timeline-search', 'submit', () => timeline(value('timeline-id')));
eventAction('timeline-older', 'click', () => timeline(timelineObject, timelineBefore));
eventAction('inspect-request', 'submit', async () => {
  const receipt = await json('/api/requests/' + encodeURIComponent(value('inspect-request-id')));
  set('request-receipt', JSON.stringify(receipt, null, 2));
  byId('request-receipt').hidden = false;
});
eventAction('deploy', 'submit', async () => {
  const node = nodes.find((item) => item.id === value('deploy-node'));
  if (!node?.available) throw new Error('请选择在线节点');
  const result = await json('/api/instances', {
    node: node.id,
    node_epoch: node.epoch,
    pack: value('deploy-pack'),
    allow_cpu: byId('allow-cpu').checked,
    retry_of: value('retry-of'),
  });
  notice('已创建部署 ' + result.id);
  await overview();
});

async function displayBatch(batch) {
  const session = auth;
  const items = await Promise.all(batch.items.map(async (item) => {
    if (!item.instance) return item;
    const instance = await json('/api/instances/' + encodeURIComponent(item.instance.id));
    return { ...item, instance };
  }));
  session.signal.throwIfAborted();
  lastBatch = { ...batch, items };
  byId('batch-id').value = batch.id;
  byId('batch-retry').hidden = items.every((item) => item.instance && !['failed', 'evicted'].includes(item.instance.state));
  table('batch-results', ['节点', '实例', '进度', '提交后估算可用 RAM / 显存', '失败原因'], items.map((item) => [
    item.node, item.instance?.id, item.instance?.state ?? '拒绝',
    item.estimated_free ? bytes(item.estimated_free.ram_bytes) + ' / ' + bytes(item.estimated_free.vram_bytes) : '—',
    item.error_message ?? (item.instance && deploymentFailure(item.instance)),
  ]));
}

function deploymentFailure(instance) {
  if (instance.disk_shortfall_bytes) return '磁盘缺少 ' + instance.disk_shortfall_bytes.toLocaleString('zh-CN') + ' 字节';
  return instance.failure;
}

eventAction('deploy-batch', 'submit', async () => {
  const selected = Array.from(byId('batch-nodes').selectedOptions, (option) => option.value);
  const data = { pack: value('batch-pack'), engine: value('batch-engine'), allow_cpu: byId('batch-cpu').checked,
    targets: selected.map((id) => {
      const node = nodes.find((item) => item.id === id);
      const retry = batchRetries.get(id);
      return { node: id, node_epoch: node.epoch, retry_of: retry?.pack === value('batch-pack') ? retry.id : undefined };
    }),
  };
  for (const [id, field] of [['batch-ram', 'max_ram_bytes'], ['batch-vram', 'max_vram_bytes']]) {
    if (value(id)) data[field] = Number(value(id)) * 1048576;
  }
  const serialized = JSON.stringify(data);
  if (pendingBatch?.serialized !== serialized) pendingBatch = { key: crypto.randomUUID(), serialized };
  const result = await json('/api/deployment-batches', { ...data, request_key: pendingBatch.key });
  byId('batch-id').value = result.id;
  await displayBatch(result);
  notice(result.replayed ? '已查回原批次' : '已创建批次 ' + result.id);
});
eventAction('find-batch', 'submit', async () => {
  const batch = await json('/api/deployment-batches/' + encodeURIComponent(value('batch-id')));
  await displayBatch(batch);
});
eventAction('batch-retry', 'click', async () => {
  if (!lastBatch) return;
  const rejected = new Set();
  batchRetries.clear();
  const { selection, items } = lastBatch;
  for (const row of items) {
    if (row.instance && !['failed', 'evicted'].includes(row.instance.state)) continue;
    rejected.add(row.node);
    if (row.instance) batchRetries.set(row.node, { pack: selection.pack, id: row.instance.id });
  }
  pendingBatch = undefined;
  await overview();
  for (const option of byId('batch-nodes').options) option.selected = rejected.has(option.value);
  byId('batch-pack').value = selection.pack;
  byId('batch-engine').value = selection.engine ?? '';
  byId('batch-cpu').checked = selection.allow_cpu;
  byId('batch-ram').value = selection.max_ram_bytes == null ? '' : selection.max_ram_bytes / 1048576;
  byId('batch-vram').value = selection.max_vram_bytes == null ? '' : selection.max_vram_bytes / 1048576;
});

function routePath() {
  if (!value('route-model')) throw new Error('请输入模型标识');
  return '/api/routes/' + encodeURIComponent(value('route-model'));
}
function displayRoute(route) {
  set('route-output', JSON.stringify(route, null, 2));
  byId('route-output').hidden = false;
  byId('route-revision').value = route.revision ?? 0;
  byId('weights').value = list(route.weights).map((item) => item.pack + ' ' + item.percent).join('\n');
}
eventAction('route-detail', 'click', async () => {
  try {
    displayRoute(await json(routePath()));
  } catch (error) {
    if (error.status !== 404) throw error;
    displayRoute({ revision: 0, weights: [] });
  }
});
eventAction('route', 'submit', async () => {
  const body = { expected_revision: Number(value('route-revision')) };
  if (value('rollback')) {
    body.rollback_revision = Number(value('rollback'));
  } else {
    body.weights = value('weights').split('\n').filter((line) => line.trim()).map((line) => {
      const [pack, percent, extra] = line.trim().split(/\s+/);
      if (!/^[0-9a-f]{64}$/.test(pack) || !/^[0-9]{1,3}$/.test(percent) || extra) {
        throw new Error('请按“模型包摘要 比例”格式填写每行');
      }
      return { pack, percent: Number(percent) };
    });
  }
  const path = routePath();
  const serialized = JSON.stringify([path, body]);
  if (pendingRoute?.serialized !== serialized) pendingRoute = { key: crypto.randomUUID(), serialized };
  const result = await json(path, { ...body, request_key: pendingRoute.key });
  displayRoute(result);
  pendingRoute = undefined;
  byId('rollback').value = '';
  notice(result.replayed ? '已查回原路由修订' : '新路由修订已发布');
});

async function readStream(response) {
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '';
  let finished = false;
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      pending += chunk.value;
      let end;
      while ((end = pending.indexOf('\n\n')) >= 0) {
        const event = pending.slice(0, end).split('\n');
        pending = pending.slice(end + 2);
        const failed = event.includes('event: fleet_error');
        for (const line of event) {
          if (!line.startsWith('data:')) continue;
          const data = line.slice(5).trim();
          if (data === '[DONE]') { finished = true; continue; }
          const item = JSON.parse(data);
          if (failed) throw new Error('生成中断 / ' + (item.type ?? '未知原因'));
          if (item.error) throw new Error(item.error.message ?? '生成端中断');
          byId('result').append(item.choices?.[0]?.delta?.content ?? '');
        }
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  if (!finished) throw new Error('连接结束，缺少生成完成回执');
}

eventAction('prompt-form', 'submit', async () => {
  if (inference) return;
  inference = new AbortController();
  const current = inference;
  byId('cancel').disabled = false;
  set('result', '');
  set('result-meta', '');
  byId('request-receipt').hidden = true;
  byId('infer-reservation-receipt').hidden = true;
  byId('infer-reservation-id').value = '';
  notice('');
  let reservation;
  try {
    const stream = byId('stream').checked;
    const model = value('infer-model');
    const prompt = value('prompt');
    const maxTokens = Number(value('max-tokens'));
    const timeout = value('infer-timeout');
    const serviceClass = value('infer-class');
    const version = value('infer-version');
    const fallbacks = value('infer-fallbacks').split(',').map((item) => item.trim()).filter(Boolean);
    const headers = { 'X-Fleet-Timeout-Ms': timeout };
    if (serviceClass) {
      if (version) throw new Error('服务等级已指定资源池，请清除固定版本');
      const response = await request('/inference/reservations', { method: 'POST', signal: current.signal,
        headers: { 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify({
          service_class: serviceClass, model, allowed_fallbacks: fallbacks,
          input_tokens: new TextEncoder().encode(prompt).length + 48, max_output_tokens: maxTokens,
          deadline: new Date(Date.now() + Number(timeout) - 50).toISOString(),
        }) });
      reservation = (await response.json()).reservation_id;
      current.signal.throwIfAborted();
      headers['X-Fleet-Reservation'] = reservation;
      byId('infer-reservation-id').value = reservation;
      set('result-meta', reservation);
    } else {
      if (fallbacks.length) throw new Error('请先指定可使用替代模型的服务等级');
      if (version) headers['X-Fleet-Version'] = version;
    }
    const response = await request('/v1/chat/completions', {
      method: 'POST', headers, signal: current.signal,
      body: JSON.stringify({ model, messages: [{ role: 'user', content: prompt }], max_tokens: maxTokens, stream }),
    });
    byId('inspect-request-id').value = response.headers.get('X-Fleet-Request') ?? '';
    set('result-meta', ['X-Fleet-Request', 'X-Fleet-Reservation', 'X-Fleet-Node', 'X-Fleet-Model-Version', 'X-Fleet-Engine', 'X-Fleet-Route-Revision', 'X-Fleet-Evaluation']
      .map((header) => response.headers.get(header)).filter(Boolean).join(' · '));
    if (stream) await readStream(response);
    else set('result', (await response.json()).choices?.[0]?.message?.content ?? '');
  } catch (error) {
    if (inference === current && reservation) {
      // A request may have been cancelled before the stream was attached.
      await json('/inference/reservations/' + reservation + '/cancel', {}).catch(() => {});
    }
    if (inference === current && error.receipt) {
      byId('infer-reservation-id').value = error.receipt.reservation_id;
      set('infer-reservation-receipt', JSON.stringify(error.receipt, null, 2));
      byId('infer-reservation-receipt').hidden = false;
      error.message = error.receipt.queue_reason || error.message;
    }
    if (error.name === 'AbortError') {
      if (inference === current) notice('已停止接收');
    }
    else throw error;
  } finally {
    if (inference === current) {
      inference = undefined;
      byId('cancel').disabled = true;
    }
  }
});
byId('cancel').addEventListener('click', () => inference?.abort());
