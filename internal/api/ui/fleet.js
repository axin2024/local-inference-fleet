'use strict';

const byId = (id) => document.getElementById(id);
const value = (id) => byId(id).value.trim();
const set = (id, text) => { byId(id).textContent = text; };
const list = (items) => items ?? [];
const bytes = (amount) => amount == null ? '—' : (amount / 1048576).toLocaleString('zh-CN', { maximumFractionDigits: 1 }) + ' MiB';
const exactBytes = amount => `${amount.toLocaleString('zh-CN')} B`;
const date = (stamp) => stamp ? new Date(stamp).toLocaleString('zh-CN') : '—';
let credential = '';
let activeTab = 'overview';
let identity;
let auth = new AbortController();
let nodes = [];
let packs = [];
let visibleImports = new Set();
let importRefresh = 0;
let inference;
let timelineObject = '';
let timelineBefore;
let requestPage = new URLSearchParams();
let requestBefore;
let usageLedgerQuery;
let usageLedgerBefore;
let pendingBatch;
let pendingRoute;
let displayedRoute;
let routeLookup;
let lastBatch;
let batchRetries = new Map();
let capacityView;
let capacityFair = [];
let scalingPolicy;
let selectedEvaluation;
let scalingAction;
let selectedInstance;
let instances = [];
const profileSelection = new Set();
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

function options(id, items, placeholder = '请选择') {
  const select = byId(id);
  const old = select.value;
  select.replaceChildren(new Option(placeholder, ''));
  for (const [label, identifier] of items) select.append(new Option(label, identifier));
  if (items.some(([, identifier]) => old === identifier)) select.value = old;
}

function fleetButton(label, action) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'secondary';
  button.textContent = label;
  button.addEventListener('click', () => handle(action));
  return button;
}

function facts(pairs) {
  const result = document.createElement('dl');
  result.className = 'facts';
  for (const [label, input] of pairs) {
    const term = document.createElement('dt');
    const detail = document.createElement('dd');
    term.textContent = label;
    if (input instanceof Node) detail.append(input);
    else detail.textContent = input ?? '—';
    result.append(term, detail);
  }
  return result;
}

function protectedCache(node) {
  if (!node.available) return '等待有效心跳';
  if (node.protected_cache_packs == null) return '节点未上报受保护项';
  if (!node.protected_cache_packs.length) return '当前无受保护项';
  const items = document.createElement('ul');
  items.className = 'cache-list';
  for (const digest of node.protected_cache_packs) {
    const item = document.createElement('li');
    const pack = packs.find(pack => pack.digest === digest);
    item.textContent = pack ? `${pack.manifest.model} / ${pack.manifest.version} · ${digest}` : digest;
    items.append(item);
  }
  return items;
}

function renderNodes() {
  const root = byId('nodes');
  const cards = nodes.map(node => {
    const card = document.createElement('section');
    card.dataset.node = node.id;
    const title = document.createElement('h3');
    title.textContent = node.id;
    const hasHardware = Boolean(node.device);
    const heartbeat = node.last_heartbeat ? document.createElement('time') : '暂无有效心跳记录';
    if (heartbeat instanceof Node) {
      heartbeat.dateTime = node.last_heartbeat;
      heartbeat.textContent = date(node.last_heartbeat);
    }
    const status = node.retired ? '已退役' : node.available ? '在线' : node.last_heartbeat ? '心跳已过期' : '等待首次心跳';
    card.append(title, facts([
      ['状态', status], ['最近心跳', heartbeat],
      ['节点调度', node.available ? '可进入候选' : '暂停进入候选'],
      ['设备', node.device || '待上报'], ['引擎', node.engine || '待上报'],
      ['CUDA', hasHardware ? (node.cuda ? '可用' : '不可用') : '待上报'],
      ['内存预算', hasHardware ? bytes(node.ram_bytes) : '待上报'],
      ['显存预算', hasHardware ? bytes(node.vram_bytes) : '待上报'],
      ['磁盘空闲', hasHardware ? bytes(node.disk_free_bytes) : '待上报'],
      ['分发预算', node.disk_budget_bytes == null ? '暂无预算记录' : bytes(node.disk_budget_bytes)],
      ['受保护模型包', protectedCache(node)],
    ]));
    return card;
  });
  root.replaceChildren(...cards);
  if (!cards.length) root.textContent = '暂无节点';
}

function confirmedTransfer(item) {
  if (item.reused_bytes === 0 && item.fetched_bytes === 0) return '暂无已确认传输量';
  const volumes = `${exactBytes(item.reused_bytes)} / ${exactBytes(item.fetched_bytes)}`;
  return ['pending', 'fetching'].includes(item.state) ? `上次回执 ${volumes}` : volumes;
}

function renderPacks() {
  const cards = packs.map(pack => {
    const {manifest, digest, import_receipt: receipt} = pack;
    const card = document.createElement('section');
    card.className = 'fact-panel pack-card';
    card.dataset.pack = digest;
    const title = document.createElement('h3');
    title.textContent = `${manifest.model} · ${manifest.version} · ${manifest.quantization}`;
    const total = manifest.files.reduce((sum, file) => sum + file.bytes, 0);
    let progress = '历史登记暂无导入回执';
    if (receipt) {
      progress = document.createElement('div');
      const meter = document.createElement('progress');
      meter.setAttribute('aria-label', `${manifest.model} ${manifest.version} 已校验导入量`);
      meter.max = total;
      meter.value = receipt.reused_bytes + receipt.fetched_bytes;
      const result = document.createElement('div');
      result.textContent = `已校验 ${exactBytes(meter.value)} / ${exactBytes(total)} · 剩余 ${exactBytes(receipt.remaining_bytes)}`;
      const source = document.createElement('div');
      source.textContent = `复用 ${exactBytes(receipt.reused_bytes)} · 写入 ${exactBytes(receipt.fetched_bytes)} · ${receipt.imported_by} · ${date(receipt.verified_at)}`;
      progress.append(meter, result, source);
    }
    card.append(title, facts([
      ['授权许可', manifest.license], ['授权确认人', pack.accepted_by], ['版本摘要', digest],
      ['登记时间', date(pack.created_at)], ['上下文上限', `${manifest.max_context.toLocaleString('zh-CN')} tokens`],
      ['执行资源', `${manifest.resources.slots} 槽 · ${manifest.resources.cpu_allowed ? '允许 CPU' : '需要 GPU'}`],
      ['内存 / 显存', `${bytes(manifest.resources.ram_bytes)} / ${bytes(manifest.resources.vram_bytes)}`],
      ['模型文件', `${manifest.files.length} 个 · ${exactBytes(total)}`],
      ['导入进度', progress],
    ]));
    return card;
  });
  byId('packs').replaceChildren(...(cards.length ? cards : ['暂无登记的模型包']));
}

async function refreshImports() {
  const session = auth;
  const sequence = ++importRefresh;
  const imports = list(await json('/api/model-imports'));
  if (session !== auth || sequence !== importRefresh) return;
  const current = new Set(imports.map(item => item.digest));
  const finished = [...visibleImports].some(digest => !current.has(digest));
  visibleImports = current;
  const status = { importing: '正在导入', verifying: '正在验证模型包', failed: '导入失败', interrupted: '导入中断' };
  const cards = imports.map(item => {
    const card = document.createElement('section');
    card.className = 'fact-panel pack-card';
    card.dataset.importDigest = item.digest;
    const title = document.createElement('h3');
    title.textContent = `${item.model} · ${item.version} · ${status[item.state]}`;
    const progress = document.createElement('progress');
    const verified = item.reused_bytes + item.fetched_bytes;
    const total = verified + item.remaining_bytes;
    progress.max = total;
    progress.value = verified;
    progress.setAttribute('aria-label', `${item.model} ${item.version} 已校验导入量`);
    card.append(title, progress, facts([
      ['已核验字节', `${exactBytes(verified)} / ${exactBytes(total)}`], ['剩余', exactBytes(item.remaining_bytes)],
      ['复用 / 写入', `${exactBytes(item.reused_bytes)} / ${exactBytes(item.fetched_bytes)}`],
      ['授权许可', item.license], ['导入操作人', item.imported_by], ['版本摘要', item.digest], ['最近更新', date(item.updated_at)],
    ]));
    return card;
  });
  byId('model-imports').replaceChildren(...cards);
  byId('model-imports').hidden = cards.length === 0;
  return finished;
}

async function pollImports() {
  try {
    if (activeTab === 'release' && canView(activeTab) && !document.hidden && await refreshImports()) await overview();
  } catch (error) {
    if (error.name !== 'AbortError' && identity) notice(error.message, 'error');
  } finally {
    window.setTimeout(pollImports, 3000);
  }
}

const instanceStates = {pending: '等待节点领取', fetching: '拉取模型', loading: '启动中，等待探针', ready: '探针通过，已就绪',
  draining: '停止接单，排空中', evicting: '正在停止引擎', evicted: '引擎已停止', failed: '启动失败'};

function instanceDetails(item, focus = false) {
  selectedInstance = item?.id;
  byId('instance-detail').hidden = !item;
  if (!item) return;
  const pack = packs.find(pack => pack.digest === item.pack);
  set('instance-title', item.id);
  const scope = nodes.find(node => node.id === item.node);
  const eligibility = item.state !== 'ready' ? '实例未就绪' : !scope?.available ? '节点心跳不可用' :
    item.used_slots >= item.slots ? '暂无空闲槽位' : '就绪，有空闲槽位';
  const link = pack ? fleetButton('查看此模型的路由', async () => {
    byId('route-model').value = pack.manifest.model;
    showTab('release');
    await loadRoute();
    byId('route-detail').focus();
  }) : undefined;
  const values = [
    ['节点', item.node], ['最近心跳', date(scope?.last_heartbeat)], ['实例状态', instanceStates[item.state] ?? item.state], ['调度条件', eligibility],
    ['最近探针耗时', item.probe_ms == null ? '暂无探针结果' : `${item.probe_ms} ms`],
    ['模型版本', pack?.manifest.version], ['模型包摘要', item.pack], ['执行方式', item.execution],
    ['已确认复用 / 拉取', confirmedTransfer(item)], ['失败原因', item.failure ? deploymentFailure(item) : '—'],
  ];
  if (link) values.push(['路由', link]);
  byId('instance-facts').replaceWith(Object.assign(facts(values), {id: 'instance-facts'}));
  if (focus) byId('instance-title').focus();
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
    json('/api/nodes'), json('/api/instances'), json('/api/packs'), refreshImports(),
  ]);
  nodes = list(nodeResult);
  packs = list(packResult);
  instances = list(instanceResult);
  const ready = instances.filter((item) => item.state === 'ready');
  set('online', nodes.filter((item) => item.available).length);
  set('ready', ready.length);
  set('slots', ready.reduce((sum, item) => sum + item.slots - item.used_slots, 0));
  set('versions', packs.length);
  renderNodes();
  table('instances', ['实例', '节点', '状态', '执行', '槽位', '探针 ms', '已确认复用 / 拉取', '操作'], instances.map((item) => [
    fleetButton(item.id, () => instanceDetails(item, true)), item.node,
    [instanceStates[item.state] ?? item.state, item.failure ? deploymentFailure(item) : ''].filter(Boolean).join(' / '), item.execution,
    item.used_slots + ' / ' + item.slots, item.probe_ms, confirmedTransfer(item), drainButton(item),
  ]));
  if (selectedInstance) instanceDetails(instances.find(item => item.id === selectedInstance));
  renderPacks();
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
  capacityFair = fair;
  set('capacity-outstanding', '未释放的预留 ' + record.outstanding_reservations);
  options('plan-pool', record.pools.map((p) => [p.pool + ' / ' + p.model, p.pool]));
  options('capacity-filter-pool', record.pools.map(p => [p.pool, p.pool]), '全部资源池');
  options('capacity-filter-class', record.service_classes.map(c => [c.service_class, c.service_class]), '全部服务等级');
  options('capacity-filter-model', [...new Set(record.pools.map(p => p.model))].map(model => [model, model]), '全部模型');
  options('capacity-filter-node', [...new Set(record.pools.flatMap(p => p.nodes || []))].map(node => [node, node]), '全部指定节点');
  renderCapacity();
  const admin = identity.role === 'admin';
  byId('service-policy').hidden = !admin || !record.service_classes.length;
  options('service-policy-class', record.service_classes.map(service => [service.service_class, service.service_class]));
  loadServicePolicy();
  byId('scaling-policy').hidden = !admin || !record.pools.length;
  options('scaling-policy-pool', record.pools.map(pool => [pool.pool, pool.pool]));
  loadScalingPolicy();
  for (const option of byId('capacity-type').options) option.disabled = !admin && option.value !== 'profiles';
  if (!admin) byId('capacity-type').value = 'profiles';
  updateConfigType();
}

const queueReasons = {'token-or-queue-budget': '预留 Token 或队列预算不足', 'primary-queue': '等待主资源池准入', 'primary-ready': '由主资源池接单',
  'request-fee-budget': '主资源池预计费用超过请求上限',
  'awaiting-input': '等待应用提交输入', 'primary-queue-timeout': '主资源池等待到期', 'admission-timeout': '请求准入到期',
  'no-ready-instance': '没有可用实例', 'approved-primary-queue-timeout': '主资源池等待到期，已使用获准替代',
  'cancelled-before-dispatch': '分配前已取消', 'deadline-before-input': '提交输入前已到期', 'client-disconnected': '客户端已断开'};
const queueReason = reason => queueReasons[reason] || reason || '暂无原因';

const reservationGroups = [
  ['pool', '主池等待', '主池须有符合策略的就绪实例和空闲槽位，再按优先级与到达顺序接单。主池期限后，只会尝试获准的替代资源池。', ['primary-queue']],
  ['budget', '预算或队列上限', '重新获准需同时满足排队上限、剩余输入预算和剩余输出预算，以及单次请求的费用上限。', ['token-or-queue-budget', 'request-fee-budget']],
  ['input', '等待应用输入', '已预留额度。应用须在最终期限前提交与预留相符的请求。', ['awaiting-input']],
  ['expired', '未获准的请求', '再次提交须创建新预留，按新请求期限和当时的资源状态重新准入。',
    ['primary-queue-timeout', 'admission-timeout', 'deadline-before-input', 'no-ready-instance']],
  ['other', '执行及其他记录', '', []],
];

function renderReservationGroups(reservations) {
  const root = byId('capacity-reservations');
  root.replaceChildren();
  if (!reservations.length) {
    root.textContent = '暂无记录';
    return;
  }
  const groups = new Map(reservationGroups.map(([key]) => [key, []]));
  for (const item of reservations) {
    const group = ['queued', 'reserved', 'rejected', 'expired'].includes(item.state)
      ? reservationGroups.find(([, , , reasons]) => reasons.includes(item.queue_reason))
      : undefined;
    groups.get(group?.[0] ?? 'other').push(item);
  }
  for (const [key, title, condition] of reservationGroups) {
    const records = groups.get(key);
    if (!records.length) continue;
    const section = document.createElement('section');
    const heading = document.createElement('h3');
    heading.id = `capacity-queue-${key}-title`;
    heading.textContent = title;
    section.setAttribute('aria-labelledby', heading.id);
    section.append(heading);
    if (condition) {
      const text = document.createElement('p');
      text.className = 'muted';
      text.textContent = condition;
      section.append(text);
    }
    const scroll = document.createElement('div');
    scroll.id = `capacity-queue-${key}`;
    scroll.className = 'scroll';
    scroll.tabIndex = 0;
    scroll.setAttribute('aria-labelledby', heading.id);
    section.append(scroll);
    root.append(section);
    table(scroll.id, ['预留', '等级', '模型 / 池', '状态', '准入原因', '预留输入 / 输出', '主池等待期限', '释放时间'], records.map(r => [
      fleetButton(r.reservation_id, () => {
        byId('capacity-reservation-id').value = r.reservation_id;
        return showReservation(r.reservation_id, 'capacity-reservation');
      }), r.service_class, r.model + ' / ' + (r.actual_pool ?? r.pool), r.state, queueReason(r.queue_reason),
      r.input_tokens + ' / ' + r.max_output_tokens, date(r.primary_queue_deadline), date(r.released_at),
    ]));
  }
}

function renderCapacity() {
  if (!capacityView) return;
  const record = capacityView;
  const pool = value('capacity-filter-pool');
  const service = value('capacity-filter-class');
  const model = value('capacity-filter-model');
  const node = value('capacity-filter-node');
  const serviceClass = record.service_classes.find(c => c.service_class === service);
  const pools = record.pools.filter(p => (!pool || p.pool === pool) && (!model || p.model === model) &&
    (!node || p.nodes?.includes(node)) && (!serviceClass || serviceClass.pools?.includes(p.pool)));
  const selected = new Set(pools.map(p => p.pool));
  table('capacity-pools', ['池 / 修订', '模型', '当前副本范围', '每副本槽位', '引擎', '传输域'], pools.map((p) => [
    p.pool + ' / ' + p.revision, p.model, p.min_replicas + '–' + p.max_replicas, p.slots_per_replica, p.engine, p.transfer_domain,
  ]));
  table('capacity-classes', ['等级 / 修订', '状态', '优先级', '队列 / 首字目标 ms', '请求期限 ms', '费用上限（微单位）', '预留预算（输入 / 输出）', '应用', '允许替代'], record.service_classes.filter(c =>
    (!service || c.service_class === service) && (!(pool || model || node) || c.pools?.some(name => selected.has(name)))).map((c) => [
    c.service_class + ' / ' + c.service_class_rev, c.enabled ? '启用' : '关闭', c.priority,
    c.max_queue_ms + ' / ' + c.target_ttft_ms, c.max_request_ms ?? '随请求', c.max_fee_micros ?? '未设',
    c.input_budget + ' / ' + c.output_budget, list(c.applications).join(', ') || '全部', list(c.fallbacks).join(', ') || '无',
  ]));
  const nearbyProfiles = record.profiles.filter(p => !(pool || service || model || node) || pools.some(entry => entry.pack === p.pack && entry.engine === p.engine));
  const engines = [...new Set(nearbyProfiles.map(p => p.engine))];
  options('profile-engine', engines.map(engine => [engine, engine]), '全部引擎');
  const engine = value('profile-engine');
  const devices = [...new Set(nearbyProfiles.filter(p => !engine || p.engine === engine).map(p => p.device))];
  options('profile-device', devices.map(device => [device, device]), '全部设备');
  const device = value('profile-device');
  const profiles = nearbyProfiles.filter(p => (!engine || p.engine === engine) && (!device || p.device === device));
  renderProfileChart(profiles);
  table('capacity-profiles', ['画像', '量化 / 引擎', '设备', '来源', '槽位 / 样本', '冷启动 / 热启动 ms', '预填充 / 解码 Token/s', '样本时间', '比较'], profiles.map((p) => [
    p.profile_id, p.quantization + ' / ' + p.engine, p.device, p.source === 'measured' ? '实测' : '估算', p.slots + ' / ' + p.samples,
    (p.cold_ms ?? '—') + ' / ' + (p.warm_ms ?? '—'), (p.prefill_tokens_per_second ?? '—') + ' / ' + (p.decode_tokens_per_second ?? '—'), date(p.measured_at),
    profileToggle(p),
  ]));
  renderProfileComparison();
  const reservations = record.recent_reservations.filter(r => (!model || r.model === model) && (!service || r.service_class === service) &&
    (!(pool || node) || selected.has(r.pool) || selected.has(r.actual_pool)));
  renderReservationGroups(reservations);
  table('capacity-actions', ['池 / 决策', '操作', '原因', '实例状态', '触发窗口 / 就绪副本', '预热 / 探针 ms', '时间'], record.actions.filter(a => selected.has(a.pool)).map((a) => [
    fleetButton(`${a.pool} / ${a.scaling_id}`, () => showScalingAction(a, true)), scalingLabels[a.action] ?? a.action,
    scalingReasons[a.reason] ?? a.reason, [a.instance_state, a.instance_failure].filter(Boolean).join(' / '), `${date(a.window?.window_start)} / ${a.window?.ready_replicas ?? '—'}`,
    (a.warmup_ms ?? '—') + ' / ' + (a.probe_ms ?? '—'), date(a.created_at),
  ]));
  if (scalingAction) showScalingAction(record.actions.find(action => selected.has(action.pool) &&
    action.pool === scalingAction.pool && action.scaling_id === scalingAction.scaling_id));
  options('sampling-pool', pools.map(p => [p.pool, p.pool]));
  if (!value('sampling-pool') && pools.length) byId('sampling-pool').value = pools[0].pool;
  renderSampling();
  table('capacity-fair', ['调度组', '窗口', '权重', '获准请求'], capacityFair.map((w) => [w.group, w.window_sequence, w.weight, w.admitted]));
  table('capacity-evaluations', ['评估', '任务 / 域', '样本', '主 / 替代 / 门槛（基点）', '状态', '操作'], record.evaluations.map((e) => [
    fleetButton(e.evaluation_id, () => showEvaluation(e, true)), e.task + ' / ' + e.transfer_domain, e.samples,
    [e.primary_score_bps, e.alternate_score_bps, e.minimum_score_bps].join(' / '),
    e.revoked_at ? '已撤销' : '已生效', evaluationAction(e),
  ]));
  if (selectedEvaluation) showEvaluation(record.evaluations.find(item => item.evaluation_id === selectedEvaluation));
}

function renderProfileChart(profiles) {
  const chart = byId('profile-chart');
  const measured = profiles.filter(p => p.source === 'measured' && p.workload);
  chart.hidden = measured.length === 0;
  chart.replaceChildren();
  if (chart.hidden) return;
  const groups = new Map();
  const max = Math.max(...measured.flatMap(p => [p.cold_ms, p.warm_ms]));
  for (const profile of measured) {
    const w = profile.workload;
    const key = `${w.node_type} · ${w.prompt_tokens} 输入 / ${w.generated_tokens} 生成 Token`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(profile);
  }
  for (const [key, values] of groups) {
    const group = document.createElement('section');
    const title = document.createElement('h3');
    title.textContent = key;
    group.append(title);
    for (const profile of values) {
      const name = document.createElement('p');
      name.textContent = `${profile.device} · ${profile.quantization} · ${profile.profile_id}`;
      const axis = document.createElement('div');
      axis.className = 'profile-axis';
      for (const mark of ['0', `${max} ms`]) {
        const tick = document.createElement('span');
        tick.textContent = mark;
        axis.append(tick);
      }
      group.append(name, axis);
      for (const [label, amount] of [['节点预热', profile.cold_ms], ['热态首字', profile.warm_ms]]) {
        const row = document.createElement('label');
        const caption = document.createElement('span');
        caption.textContent = label;
        const bar = document.createElement('meter');
        bar.max = max;
        bar.value = amount;
        const number = document.createElement('strong');
        number.textContent = `${amount} ms`;
        row.append(caption, bar, number);
        group.append(row);
      }
    }
    chart.append(group);
  }
}

const scalingLabels = {expand: '扩容', drain: '缩容排空', backoff: '退避'};
const scalingReasons = {'minimum-replicas': '补足最少副本', 'replica-limit': '副本超出新上限', 'idle-windows': '连续空闲窗口',
  'consecutive-overload': '连续窗口负载超限', 'no-compatible-node-capacity': '暂无符合要求的节点容量',
  'replica-start-failed': '上次部署失败', 'node-unavailable-or-removed': '节点不可用或已移出候选范围'};

function selectedServicePolicy() {
  return capacityView?.service_classes.find(service => service.service_class === value('service-policy-class'));
}

function loadServicePolicy() {
  const service = selectedServicePolicy();
  byId('service-policy-deadline').value = service?.max_request_ms ?? '';
  byId('service-policy-fee').value = service?.max_fee_micros ?? '';
  byId('service-policy-apps').value = list(service?.applications).join(', ');
  byId('service-policy').querySelector('button').disabled = !service;
  const fallbacks = list(service?.fallbacks).map(id => {
    const evaluation = capacityView.evaluations.find(item => item.evaluation_id === id);
    const pool = capacityView.pools.find(item => item.pack === evaluation?.alternate_pack);
    return [pool?.model, id, evaluation?.revoked_at ? '已撤销' : ''].filter(Boolean).join(' / ');
  });
  set('service-policy-current', service ? `当前修订 ${service.service_class_rev} · 允许替代 ${fallbacks.join('，') || '无'}` : '');
}

function loadScalingPolicy() {
  scalingPolicy = capacityView?.pools.find(pool => pool.pool === value('scaling-policy-pool'));
  for (const side of ['min', 'max']) {
    const field = byId(`scaling-policy-${side}`);
    field.value = scalingPolicy?.[`${side}_replicas`] ?? '';
    field.max = scalingPolicy?.nodes.length ?? '';
    field.disabled = !scalingPolicy;
  }
  byId('scaling-policy').querySelector('button').disabled = !scalingPolicy;
  set('scaling-policy-revision', scalingPolicy ? `当前修订 ${scalingPolicy.revision} · ${scalingPolicy.nodes.length} 个候选节点` : '');
}

function showScalingAction(action, focus = false) {
  scalingAction = action;
  const panel = byId('scaling-action-detail');
  panel.hidden = !action;
  if (!action) return;
  const sample = action.window;
  const previous = action.instance_id ? fleetButton('打开该实例', async () => {
    const item = await json('/api/instances/' + encodeURIComponent(action.instance_id));
    await overview();
    showTab('overview');
    instanceDetails(item, true);
  }) : undefined;
  const timing = value => value == null ? '暂无记录' : `${value} ms`;
  const title = document.createElement('h3');
  title.textContent = `${action.pool} · ${scalingLabels[action.action] ?? action.action} #${action.scaling_id}`;
  panel.replaceChildren(title, facts([
    ['决策编号', action.scaling_id], ['触发原因', scalingReasons[action.reason] ?? action.reason], ['决策时间', date(action.created_at)],
    ['资源池修订', action.pool_revision], ['当时的副本范围', `${action.min_replicas}–${action.max_replicas}`],
    ['采样时刻', date(sample.window_start)], ['触发时就绪 / 预热', `${sample.ready_replicas} / ${sample.warming_replicas}`],
    ['当时排队 / 执行中', `${sample.pending} / ${sample.active}`],
    ['当时首字目标 / 实测', `${timing(sample.target_ttft_ms)} / ${timing(sample.observed_ttft_ms)}`],
    ['变更实例', action.instance_id || '本次未分配实例'], ['节点', action.instance_node],
    ['实例当前状态', [action.instance_state, action.instance_failure].filter(Boolean).join(' / ') || '—'],
    ['实例创建时间', date(action.instance_created_at)], ['最近就绪时间', date(action.instance_ready_at)],
    ['预热 / 探针', `${timing(action.warmup_ms)} / ${timing(action.probe_ms)}`], ['实况', previous],
  ]));
  if (focus) panel.focus();
}

function profileToggle(profile) {
  const element = document.createElement('input');
  element.type = 'checkbox';
  element.checked = profileSelection.has(profile.profile_id);
  element.setAttribute('aria-label', `比较 ${profile.device} · ${profile.profile_id}`);
  element.addEventListener('change', () => {
    if (element.checked && profileSelection.size >= 2) {
      element.checked = false;
      notice('请选择同屏比较的两条画像。');
      return;
    }
    if (element.checked) profileSelection.add(profile.profile_id);
    else profileSelection.delete(profile.profile_id);
    renderProfileComparison();
  });
  return element;
}

function renderProfileComparison() {
  const values = capacityView.profiles.filter(p => profileSelection.has(p.profile_id));
  byId('capacity-compare').hidden = !values.length;
  table('capacity-compare', ['比较指标', ...values.map(p => p.device + ' · ' + p.profile_id)], [
    ['模型包', ...values.map(p => p.pack)], ['样本数', ...values.map(p => p.samples)], ['冷启动 ms', ...values.map(p => p.cold_ms)],
    ['热启动 ms', ...values.map(p => p.warm_ms)], ['预填充 Token/s', ...values.map(p => p.prefill_tokens_per_second)],
    ['解码 Token/s', ...values.map(p => p.decode_tokens_per_second)], ['实测时间', ...values.map(p => date(p.measured_at))],
  ]);
}

function renderSampling() {
  if (!capacityView) return;
  const pool = capacityView.pools.find(p => p.pool === value('sampling-pool'));
  const nowViewed = capacityView.windows.filter(w => w.pool === pool?.pool).sort((a, b) => Date.parse(a.window_start) - Date.parse(b.window_start));
  const metric = value('sampling-metric');
  const format = metric === 'observed_ttft_ms' ? 'ms' : metric === 'pending' ? '请求' : '副本';
  const chart = byId('sampling-chart');
  const context = chart.getContext('2d');
  context.clearRect(0, 0, chart.width, chart.height);
  const usable = nowViewed.filter(w => w[metric] != null);
  chart.hidden = !usable.length;
  const gaps = new Set();
  table('capacity-windows', ['采样时间', '资源池', '就绪 / 预热', '排队 / 执行', '观测首字 / 目标 ms'], nowViewed.map(w => [
    date(w.window_start), w.pool, w.ready_replicas + ' / ' + w.warming_replicas, w.pending + ' / ' + w.active,
    (w.observed_ttft_ms ?? '暂无采样') + ' / ' + (w.target_ttft_ms ?? '—'),
  ]));
  if (!nowViewed.length) { set('sampling-summary', '暂无采样'); return; }
  const first = Date.parse(nowViewed[0].window_start);
  const last = Date.parse(nowViewed.at(-1).window_start);
  const max = Math.max(1, ...usable.map(w => w[metric]));
  const range = Math.max(pool.window_ms, last - first);
  context.strokeStyle = '#394c82';
  context.fillStyle = '#394c82';
  context.lineWidth = 2;
  context.font = '14px system-ui';
  context.fillText(`${max} ${format}`, 8, 25);
  context.fillText('0', 8, 196);
  let previous;
  let priorWindow;
  for (const item of nowViewed) {
    const stamp = Date.parse(item.window_start);
    const breakLine = priorWindow && (item.pool_revision !== priorWindow.pool_revision || item.pool_revision !== pool.revision ||
      stamp - Date.parse(priorWindow.window_start) > pool.window_ms * 2);
    if (breakLine || item[metric] == null) gaps.add(item.window_start);
    priorWindow = item;
    if (breakLine || item[metric] == null) previous = undefined;
    if (item[metric] == null) continue;
    const x = 62 + (chart.width - 78) * (stamp - first) / range;
    const y = 193 - 171 * item[metric] / max;
    context.beginPath();
    if (previous) { context.moveTo(previous.x, previous.y); context.lineTo(x, y); context.stroke(); }
    context.beginPath();
    context.arc(x, y, 3, 0, 2 * Math.PI);
    context.fill();
    previous = {x, y};
  }
  set('sampling-summary', `观察窗 ${date(nowViewed[0].window_start)} 至 ${date(nowViewed.at(-1).window_start)} · 此指标最后采样 ${usable.length ? date(usable.at(-1).window_start) : '暂无采样'}` +
    (gaps.size ? ` · 有 ${gaps.size} 处采样缺口或版本切换` : ''));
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

function showEvaluation(e, focus = false) {
  selectedEvaluation = e?.evaluation_id;
  const panel = byId('evaluation-detail');
  panel.hidden = !e;
  if (!e) return;
  const comparison = e.comparison;
  const primary = capacityView.pools.find(pool => pool.pack === e.primary_pack);
  const alternate = capacityView.pools.find(pool => pool.pack === e.alternate_pack);
  const activeClasses = capacityView.service_classes.filter(service => service.enabled && list(service.fallbacks).includes(e.evaluation_id));
  const heading = document.createElement('h3');
  heading.textContent = e.task + ' · ' + e.samples + ' 组';
  panel.replaceChildren(heading, facts([
    ['评估编号', e.evaluation_id], ['状态', e.revoked_at ? '已撤销' : '已生效'], ['批准人', e.approved_by],
    ['报告 SHA-256', e.report_sha256], ['任务集 SHA-256', comparison?.task_set_sha256],
    ['获准应用', list(e.applications).join('、') || '按所属服务等级的应用范围'],
    ['关联服务等级', activeClasses.map(service => `${service.service_class} v${service.service_class_rev}`).join('、') || '未关联'],
    ['获准替代模型', list(e.approved_models).join('、') || alternate?.model || e.alternate_pack],
  ]));
  const grid = document.createElement('div');
  grid.className = 'split';
  for (const [label, model, pack, score, usage] of [
    ['主模型', primary?.model, e.primary_pack, e.primary_score_bps, comparison?.primary],
    ['替代模型', list(e.approved_models)[0] || alternate?.model, e.alternate_pack, e.alternate_score_bps, comparison?.alternate],
  ]) {
    const entry = document.createElement('div');
    const title = document.createElement('h3');
    title.textContent = label + (model ? ` · ${model}` : '');
    entry.append(title, facts([['模型包', pack], ['质量得分', `${(score / 100).toFixed(2)}%`],
      ['实耗输入 / 输出 Token', usage ? `${usage.prompt_tokens} / ${usage.generated_tokens}` : '未记录'],
      ['实测费用合计', usage ? `${usage.charge_micros} 微单位` : '未记录实测费用']]));
    grid.append(entry);
  }
  panel.append(grid);
  if (focus) panel.focus();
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
      samples: 0, primary_score_bps: 0, alternate_score_bps: 0, minimum_score_bps: 0, applications: [],
      comparison: {pairs: [{primary_reservation: '', alternate_reservation: ''}]} },
  };
  const prior = kind === 'pools' ? capacityView?.pools.find((p) => p.pool === name) :
    kind === 'classes' ? capacityView?.service_classes.find((c) => c.service_class === name) : undefined;
  byId('capacity-body').value = JSON.stringify(prior ?? templates[kind], null, 2);
}

async function showReservation(id, target) {
  const record = await json('/inference/reservations/' + encodeURIComponent(id));
  if (target === 'capacity-reservation') {
    const admission = capacityView?.service_classes.find(service => service.service_class === record.service_class
      && service.service_class_rev === record.service_class_rev);
    const jump = record.pool ? fleetButton('定位所申请的资源池', () => {
      byId('capacity-filters').reset();
      byId('capacity-filter-pool').value = record.pool;
      renderCapacity();
      byId('capacity-filter-pool').focus();
    }) : undefined;
    const sampledUntil = record.released_at || new Date().toISOString();
    const elapsed = Date.parse(sampledUntil) - Date.parse(record.created_at);
    const usage = record.usage;
    const queue = record.queue;
    const fair = queue?.fair_admission;
    const recheck = queue?.estimated_recheck_at;
    const waitReasons = {'instance-or-priority': '等待实例和优先级判断，暂无可用时间估计',
      'deadline-reached': '已到最终期限', 'deadline-before-fair-window': '请求将先于下一公平窗口到期'};
    const waitEstimate = recheck
      ? `约 ${Math.max(0, Date.parse(recheck) - Date.parse(queue.observed_at)).toLocaleString('zh-CN')} ms 后重新评估公平额度，仍须满足实例及优先级条件`
      : waitReasons[queue?.estimate_reason];
    const usageFacts = usage ? [
      ['实耗输入 / 输出 Token', `${usage.prompt_tokens ?? '—'} / ${usage.generated_tokens ?? '—'}`],
      ['结算费用', usage.charge_micros == null ? '暂无结算金额' : `${usage.charge_micros} 微单位`],
      ['计量来源', usage.usage_source], ['实际模型包', usage.actual_pack], ['费率修订', usage.tariff.revision],
      ['结算时间', date(usage.settled_at)],
    ] : [['计量', '暂无结算记录']];
    byId(target).replaceChildren(facts([
      ['预留编号', record.reservation_id], ['请求编号', record.request_id], ['模型', record.model],
      ['申请资源池 / 修订', `${record.pool} / ${record.pool_revision}`], ['定位申请资源池', jump],
      ['实际资源池 / 修订', record.actual_pool ? `${record.actual_pool} / ${record.actual_pool_revision}` : '尚未分配'],
      ['服务等级 / 修订', `${record.service_class} / ${record.service_class_rev}`], ['状态', record.state],
      ['准入限制', queueReason(record.queue_reason)], ['预留输入 / 输出 Token', `${record.input_tokens} / ${record.max_output_tokens}`],
      ['请求已等', queue && `${queue.waited_ms.toLocaleString('zh-CN')} ms`],
      ['预计等待', waitEstimate],
      ['租户公平份额', fair ? `${fair.group} · 权重 ${fair.tenant_weight} / ${fair.group_weight} · 每窗口保护 ${fair.protected_slots} / ${fair.window_dispatch_limit} 个接单名额` : undefined],
      ['本窗口已获准', fair && `${fair.tenant_admitted} · 窗口 ${fair.window_sequence}`],
      ['服务等级队列上限', admission && `${admission.max_queue_ms} ms`],
      ['服务等级输入 / 输出预算', admission && `${admission.input_budget} / ${admission.output_budget} Token`],
      ['预留时每请求费用上限', record.max_fee_micros == null ? undefined : `${record.max_fee_micros} 微单位`],
      ['主资源池预计费用', record.primary_fee_estimate_micros == null ? undefined : `${record.primary_fee_estimate_micros} 微单位`],
      ['预留开始', date(record.created_at)], ['预留持续时间', Number.isFinite(elapsed) ? `${Math.max(0, elapsed).toLocaleString('zh-CN')} ms` : '—'],
      ['主池等待期限', date(record.primary_queue_deadline)], ['最终期限', date(record.expires_at)], ['释放时间', date(record.released_at)],
      ...usageFacts,
    ].filter(([, value]) => value !== undefined)));
  } else set(target, JSON.stringify(record, null, 2));
  byId(target).hidden = false;
  if (target === 'capacity-reservation') byId(target).focus();
}

function renderPlan(plan) {
  lastPlan = plan;
  const measured = plan.samples.filter((sample) => sample.service_time_source === 'recorded-execution').length;
  set('plan-meta', '预测试算 · 历史样本 ' + plan.samples.length + ' · 复用实测服务时间 ' + measured + ' · ' + plan.trace_sha256);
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

function usageRange() {
  const params = reportFilter(false);
  const until = params.get('until') ?? new Date().toISOString();
  const from = params.get('from') ?? new Date(Date.parse(until) - 86400000).toISOString();
  params.set('from', from);
  params.set('until', until);
  return params;
}

const usageSources = {'engine': '引擎报送', 'engine-stream': '引擎流式报送', 'unreported': '引擎未报送'};

function ledgerCharge(entry) {
  if (entry.usage?.charge_micros != null) return `${entry.usage.charge_micros} 微单位`;
  if (entry.usage?.settled_at) return '计量缺失';
  if (entry.usage) return '待结算';
  if (['cancelled', 'expired', 'rejected'].includes(entry.reservation_state)) return '未执行 · 无费用';
  return '尚未执行';
}

function showUsageEntry(entry) {
  const panel = byId('usage-ledger-detail');
  const usage = entry.usage;
  const title = document.createElement('h3');
  title.textContent = '请求结算详情';
  panel.replaceChildren(title, facts([
    ['预留 ID', entry.reservation_id], ['请求 ID', entry.request_id], ['重试自预留', entry.retry_of],
    ['预留状态', entry.reservation_state], ['请求状态', entry.request_state], ['原因', entry.error_kind || entry.queue_reason],
    ['计划资源池 / 修订', `${entry.pool} / ${entry.pool_revision}`],
    ['实际资源池 / 修订', entry.actual_pool ? `${entry.actual_pool} / ${entry.actual_pool_revision}` : '—'],
    ['计量 ID', entry.usage_id], ['输入 Token', usage?.prompt_tokens], ['生成 Token', usage?.generated_tokens],
    ['结算 Token', entry.settled_tokens], ['结算费用', ledgerCharge(entry)], ['计量来源', usageSources[usage?.usage_source] ?? usage?.usage_source],
    ['费率修订', usage?.tariff.revision], ['结算时间', date(usage?.settled_at)],
  ]));
  panel.hidden = false;
  panel.focus();
}

async function renderUsageLedger(params) {
  usageLedgerQuery = params;
  usageLedgerBefore = undefined;
  byId('usage-ledger-older').hidden = true;
  byId('usage-ledger-detail').hidden = true;
  byId('usage-ledger-detail').replaceChildren();
  byId('usage-ledger').replaceChildren();
  set('usage-ledger-range', '正在读取');
  let record;
  try {
    record = await json('/api/capacity/usage?' + params.toString());
  } catch (error) {
    if (usageLedgerQuery === params) set('usage-ledger-range', '读取失败');
    throw error;
  }
  if (usageLedgerQuery !== params) return;
  usageLedgerBefore = record.next_before;
  byId('usage-ledger-older').hidden = !usageLedgerBefore;
  set('usage-ledger-range', `租户 ${identity.tenant} · 预留创建时间 ${params.get('from')} 至 ${params.get('until')}（含起始时刻，不含截止时刻）`);
  table('usage-ledger', ['预留 / 详情', '请求', '模型', '计划池 / 实际池', '请求状态', '重试自预留', '结算 Token', '费用'],
    record.entries.map(entry => [fleetButton(entry.reservation_id, () => showUsageEntry(entry)), entry.request_id, entry.model,
      entry.pool + ' / ' + (entry.actual_pool || '—'), entry.request_state || entry.reservation_state, entry.retry_of,
      entry.settled_tokens, ledgerCharge(entry)]));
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
  byId('class-pool-panel').hidden = identity?.role !== 'admin';
  byId('class-policy-panel').hidden = identity?.role !== 'admin';
  byId('class-traffic-panel').hidden = !['admin','operator'].includes(identity?.role);
  if (activeTab === 'applications' && tab !== activeTab) clearIssuedApplicationKey();
  activeTab = tab;
  for (const section of document.querySelectorAll('.tab')) section.hidden = !canView(section.id) || section.id !== tab;
  for (const button of document.querySelectorAll('[data-tab]')) {
    button.hidden = identity !== undefined && !canView(button.dataset.tab);
    if (button.dataset.tab === tab) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  }
}

function canView(tab) {
  if (tab === 'classification') return true;
  if (tab === 'inference') return identity?.role === 'application' || identity?.role === 'admin';
  return identity?.role === 'operator' || identity?.role === 'admin';
}

function resetSession() {
  auth.abort();
  auth = new AbortController();
  identity = undefined;
  nodes = [];
  packs = [];
  visibleImports.clear();
  byId('model-imports').replaceChildren();
  byId('model-imports').hidden = true;
  instances = [];
  selectedInstance = undefined;
  scalingPolicy = undefined;
  selectedEvaluation = undefined;
  scalingAction = undefined;
  pendingBatch = undefined;
  pendingRoute = undefined;
  displayedRoute = undefined;
  routeLookup = undefined;
  lastBatch = undefined;
  batchRetries.clear();
  timelineObject = '';
  timelineBefore = undefined;
  requestPage = new URLSearchParams();
  requestBefore = undefined;
  usageLedgerQuery = undefined;
  usageLedgerBefore = undefined;
  inference = undefined;
  capacityView = undefined;
  capacityFair = [];
  profileSelection.clear();
  lastPlan = undefined;
  legacyPreview = undefined;
  resetApplications();
  resetClassification();
  byId('cancel').disabled = true;
  for (const id of ['nodes', 'instances', 'packs', 'requests', 'hardware', 'benchmarks', 'timeline-events', 'batch-results', 'result', 'result-meta', 'usage', 'usage-range',
    'usage-ledger', 'usage-ledger-range', 'usage-ledger-detail', 'profile-chart', 'profile-engine', 'profile-device']) {
    byId(id).replaceChildren();
  }
  set('result-status', '');
  set('result-usage', '');
  for (const id of ['route-output', 'request-receipt', 'timeline-older', 'batch-retry', 'requests-older', 'instance-detail', 'sampling-chart', 'capacity-compare',
    'usage-ledger-older', 'usage-ledger-detail', 'profile-chart']) {
    byId(id).hidden = true;
  }
  hideRollbackTarget();
  for (const id of ['route-raw', 'route-summary', 'route-observation-summary', 'route-packs', 'request-receipt', 'instance-title', 'instance-facts', 'capacity-compare',
    'sampling-summary', 'sampling-pool', 'capacity-filter-pool', 'capacity-filter-model', 'capacity-filter-class', 'capacity-filter-node']) set(id, '');
  const canvas = byId('sampling-chart');
  canvas.getContext('2d').clearRect(0, 0, canvas.width, canvas.height);
  for (const form of document.querySelectorAll('.tab form')) form.reset();
  for (const id of ['deploy-node', 'deploy-pack', 'batch-nodes', 'batch-pack']) byId(id).replaceChildren();
  for (const id of ['online', 'ready', 'slots', 'versions']) set(id, '—');
  for (const id of ['plan-pool', 'capacity-outstanding', 'capacity-pools', 'capacity-classes', 'capacity-profiles', 'capacity-reservations',
    'capacity-actions', 'capacity-windows', 'capacity-fair', 'capacity-evaluations', 'plan-meta', 'plan-result', 'plan-actions']) byId(id).replaceChildren();
  for (const id of ['capacity-reservation', 'infer-reservation-receipt', 'export-plan', 'legacy-adopt', 'legacy-result']) byId(id).hidden = true;
  for (const id of ['service-policy', 'scaling-policy', 'scaling-action-detail', 'evaluation-detail']) byId(id).hidden = true;
  for (const id of ['service-policy-class', 'service-policy-current', 'scaling-policy-pool', 'scaling-policy-revision', 'scaling-action-detail', 'evaluation-detail']) byId(id).replaceChildren();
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
    if (activeTab === 'applications') await refreshApplications();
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
  if (canView(activeTab) && activeTab === 'applications') await refreshApplications();
  if (canView(activeTab) && (activeTab === 'overview' || activeTab === 'release')) await overview();
});
eventAction('reload', 'click', overview);
window.setTimeout(pollImports, 3000);
eventAction('refresh-metrics', 'click', metrics);
eventAction('capacity-refresh', 'click', capacity);
byId('service-policy-class').addEventListener('change', loadServicePolicy);
eventAction('service-policy', 'submit', async () => {
  const service = selectedServicePolicy();
  const deadline = value('service-policy-deadline');
  const fee = value('service-policy-fee');
  const saved = await json('/api/capacity/classes/' + encodeURIComponent(service.service_class), {
    ...service, max_request_ms: deadline === '' ? 0 : Number(deadline), max_fee_micros: fee === '' ? null : Number(fee),
    applications: value('service-policy-apps').split(',').map(item => item.trim()).filter(Boolean),
  });
  await capacity();
  notice(`${saved.service_class} 的请求约束已保存 · 修订 ${saved.service_class_rev}`);
});
byId('scaling-policy-pool').addEventListener('change', loadScalingPolicy);
eventAction('scaling-policy', 'submit', async () => {
  if (!scalingPolicy) return;
  const minimum = Number(value('scaling-policy-min'));
  const maximum = Number(value('scaling-policy-max'));
  if (minimum > maximum) throw new Error('最少副本须小于或等于最多副本');
  const saved = await json('/api/capacity/pools/' + encodeURIComponent(scalingPolicy.pool), {
    ...scalingPolicy, min_replicas: minimum, max_replicas: maximum,
  });
  await capacity();
  notice(`${saved.pool} 的副本范围 ${saved.min_replicas}–${saved.max_replicas} 已保存 · 修订 ${saved.revision}`);
});
byId('capacity-filters').addEventListener('change', renderCapacity);
byId('profile-filters').addEventListener('change', renderCapacity);
byId('capacity-filters').addEventListener('reset', () => queueMicrotask(renderCapacity));
eventAction('capacity-filters', 'submit', renderCapacity);
for (const id of ['sampling-pool', 'sampling-metric']) byId(id).addEventListener('change', renderSampling);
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
  const params = usageRange();
  const rows = await json('/api/usage?' + params.toString());
  const utc = (stamp) => stamp.replace('T', ' ').replace('Z', '');
  set('usage-range', `租户 ${identity.tenant} · UTC 入队时间 ${utc(params.get('from'))} 至 ${utc(params.get('until'))}（含起始时刻，不含截止时刻）`);
  table('usage', ['租户', '请求模型', '模型包 / 版本', '状态', '请求数', '输入 Token', '生成 Token', '有输入计量的请求', '有输出计量的请求'],
    rows.map((item) => [item.tenant, item.model, item.pack_model + ' / ' + item.model_version, item.state, item.requests,
      item.prompt_tokens, item.generated_tokens, item.attempts_with_prompt_tokens, item.attempts_with_generated_tokens]));
});
eventAction('usage-ledger-filter', 'submit', () => {
  const params = usageRange();
  const pool = value('usage-ledger-pool');
  const object = value('usage-ledger-object');
  if (pool) params.set('pool', pool);
  if (object) params.set('object', object);
  return renderUsageLedger(params);
});
eventAction('usage-ledger-older', 'click', () => {
  if (!usageLedgerBefore) return;
  const params = new URLSearchParams(usageLedgerQuery);
  params.set('before', usageLedgerBefore);
  return renderUsageLedger(params);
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
function hideRollbackTarget() {
  for (const id of ['route-target-summary', 'route-target-packs']) {
    set(id, '');
    byId(id).hidden = true;
  }
}

function routePackRows(route) {
  table('route-packs', ['模型版本', '配置流量', '就绪 / 已部署实例', '可用探针 ms', '回执完成 / 异常', '实例状态'], list(route.weights).map(weight => {
    const model = packs.find(pack => pack.digest === weight.pack);
    const matching = instances.filter(instance => instance.pack === weight.pack);
    const ready = matching.filter(instance => instance.state === 'ready' && nodes.some(node => node.id === instance.node && node.available));
    const view = matching.map(instance => fleetButton(instance.id + ' · ' + instance.state, () => {
      showTab('overview');
      instanceDetails(instance, true);
    }));
    const links = document.createElement('div');
    links.className = 'row';
    links.append(...view);
    const counts = document.createElement('span');
    counts.dataset.pack = weight.pack;
    counts.textContent = '正在读取';
    return [model?.manifest.version || weight.pack, `${weight.percent}%`, `${ready.length} / ${matching.length}`,
      ready.map(instance => instance.probe_ms).filter(value => value != null).join(' / ') || '暂无就绪探针',
      counts, links];
  }));
}

function displayRoute(route, preserveDraft = false) {
  displayedRoute = route;
  hideRollbackTarget();
  set('route-raw', JSON.stringify(route, null, 2));
  byId('route-output').hidden = false;
  if (!preserveDraft) {
    byId('route-revision').value = route.revision ?? 0;
    byId('weights').value = list(route.weights).map((item) => item.pack + ' ' + item.percent).join('\n');
  }
  set('route-summary', route.revision ? `${route.model} · 生效修订 ${route.revision} · ${date(route.created_at)}` +
    (route.rollback_of ? ` · 回滚至修订 ${route.rollback_of} 的分流配置` : '') : '此模型暂无路由修订');
  set('route-observation-summary', route.revision ? '正在读取请求回执' : '');
  routePackRows(route);
}

async function loadRouteObservations(route) {
  if (!route.revision) return;
  const params = new URLSearchParams({ model: route.model });
  let record;
  try {
    record = await json('/api/requests?' + params.toString());
  } catch (error) {
    if (displayedRoute === route) {
      set('route-observation-summary', '请求回执暂不可读，请重新查看当前路由');
      for (const node of byId('route-packs').querySelectorAll('[data-pack]')) node.textContent = '暂不可读';
    }
    if (error.name !== 'AbortError') throw error;
    return;
  }
  if (displayedRoute !== route) return;
  const observed = new Map();
  for (const item of list(record.requests)) {
    if (item.route_revision !== route.revision || item.requested_version || !item.ended_at) continue;
    if (!observed.has(item.pack)) observed.set(item.pack, []);
    observed.get(item.pack).push(item);
  }
  set('route-observation-summary', `基于此模型最近 ${record.requests.length} 条请求，统计当前修订的路由回执。异常含失败和部分返回。`);
  for (const node of byId('route-packs').querySelectorAll('[data-pack]')) {
    const records = list(observed.get(node.dataset.pack));
    const completed = records.filter(item => item.state === 'completed').length;
    const errors = records.filter(item => item.state === 'failed' || item.state === 'partial').length;
    node.textContent = completed + errors ? `${completed} / ${errors}` : '暂无结果回执';
  }
}
async function loadRoute() {
  const path = routePath();
  const model = value('route-model');
  const draftFields = ['route-revision', 'weights', 'rollback'].map(id => byId(id));
  const draft = draftFields.map(field => field.value);
  const priorRoute = displayedRoute;
  const lookup = routeLookup = Symbol();
  let route;
  try {
    route = await json(path);
  } catch (error) {
    if (error.status !== 404) throw error;
    route = { revision: 0, weights: [] };
  }
  if (lookup !== routeLookup || model !== value('route-model') || priorRoute !== displayedRoute) return;
  const changedWhileReading = draftFields.some((field, index) => field.value !== draft[index]);
  displayRoute(route, changedWhileReading);
  await loadRouteObservations(route);
}
eventAction('route-detail', 'click', loadRoute);
byId('route-model').addEventListener('input', () => {
  routeLookup = undefined;
  hideRollbackTarget();
});
byId('rollback').addEventListener('input', hideRollbackTarget);
eventAction('route-target', 'click', async () => {
  const path = routePath();
  const model = value('route-model');
  const revision = value('rollback');
  if (!/^[1-9][0-9]*$/.test(revision)) throw new Error('请输入回滚目标修订');
  hideRollbackTarget();
  const target = await json(path + '?revision=' + encodeURIComponent(revision));
  if (model !== value('route-model') || revision !== value('rollback')) return;
  set('route-target-summary', `${target.model} · 历史修订 ${target.revision} · ${date(target.created_at)}`);
  table('route-target-packs', ['目标模型版本', '模型包摘要', '恢复流量'], list(target.weights).map(weight => [
    packs.find(pack => pack.digest === weight.pack)?.manifest.version || '—', weight.pack, `${weight.percent}%`,
  ]));
  for (const id of ['route-target-summary', 'route-target-packs']) byId(id).hidden = false;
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
  await loadRouteObservations(result);
});

function inferenceDetails(model, version, stream, reservation, response) {
  const header = name => response?.headers.get('X-Fleet-' + name);
  const actualVersion = header('Model-Version');
  const details = [
    ['请求模型', model], ['请求版本', version || '按路由分配'], ['返回方式', stream ? '流式' : '一次返回'],
    ['实际模型', header('Actual-Model') ?? (actualVersion ? model : null)], ['实际版本', actualVersion],
    ['请求 ID', header('Request')], ['预留 ID', header('Reservation') ?? reservation],
    ['节点 / 引擎', [header('Node'), header('Engine')].filter(Boolean).join(' / ') || null],
    ['路由修订', header('Route-Revision')], ['质量评测', header('Evaluation')],
  ];
  byId('result-meta').replaceChildren(facts(details.filter(([, value]) => value != null)));
}

async function readStream(response, measure, signal, target = 'result') {
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '';
  let finished = false;
  try {
    for (;;) {
      const chunk = await reader.read();
      signal.throwIfAborted();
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
          const text = item.choices?.[0]?.delta?.content;
          if (text) byId(target).append(text);
          measure(item.usage);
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
  const signal = AbortSignal.any([current.signal, auth.signal]);
  byId('cancel').disabled = false;
  set('result', '');
  set('result-meta', '');
  set('result-status', '正在等待响应');
  set('result-usage', '等待用量统计');
  byId('inspect-request-id').value = '';
  byId('request-receipt').hidden = true;
  byId('infer-reservation-receipt').hidden = true;
  byId('infer-reservation-id').value = '';
  notice('');
  let reservation;
  let measured = false;
  const measure = usage => {
    if (!usage || ![usage.prompt_tokens, usage.completion_tokens].every(value => Number.isSafeInteger(value) && value >= 0 && value <= 1048576)) return;
    measured = true;
    set('result-usage', `本次响应 · 输入 ${usage.prompt_tokens} Token · 生成 ${usage.completion_tokens} Token`);
  };
  try {
    const stream = byId('stream').checked;
    const model = value('infer-model');
    const prompt = value('prompt');
    const maxTokens = Number(value('max-tokens'));
    const timeout = value('infer-timeout');
    const serviceClass = value('infer-class');
    const retryOf = value('infer-retry-of');
    const version = value('infer-version');
    inferenceDetails(model, version, stream);
    const fallbacks = value('infer-fallbacks').split(',').map((item) => item.trim()).filter(Boolean);
    const headers = { 'X-Fleet-Timeout-Ms': timeout };
    if (retryOf && !serviceClass) throw new Error('重试原预留需要填写服务等级');
    if (serviceClass) {
      if (version) throw new Error('服务等级已指定资源池，请清除固定版本');
      const response = await request('/inference/reservations', { method: 'POST', signal: current.signal,
        headers: { 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify({
          service_class: serviceClass, model, allowed_fallbacks: fallbacks,
          input_tokens: new TextEncoder().encode(prompt).length + 48, max_output_tokens: maxTokens,
          deadline: new Date(Date.now() + Number(timeout) - 50).toISOString(),
          retry_of: retryOf || undefined,
        }) });
      reservation = (await response.json()).reservation_id;
      current.signal.throwIfAborted();
      headers['X-Fleet-Reservation'] = reservation;
      byId('infer-reservation-id').value = reservation;
      inferenceDetails(model, version, stream, reservation);
    } else {
      if (fallbacks.length) throw new Error('请先指定可使用替代模型的服务等级');
      if (version) headers['X-Fleet-Version'] = version;
    }
    const response = await request('/v1/chat/completions', {
      method: 'POST', headers, signal: current.signal,
      body: JSON.stringify({ model, messages: [{ role: 'user', content: prompt }], max_tokens: maxTokens, stream }),
    });
    byId('inspect-request-id').value = response.headers.get('X-Fleet-Request') ?? '';
    inferenceDetails(model, version, stream, reservation, response);
    if (stream) {
      set('result-status', '正在接收流式输出');
      await readStream(response, measure, signal);
    } else {
      const output = await response.json();
      signal.throwIfAborted();
      set('result', output.choices?.[0]?.message?.content ?? '');
      measure(output.usage);
    }
    set('result-status', '已完成');
  } catch (error) {
    if (inference !== current) return;
    if (reservation) {
      // A request may have been cancelled before the stream was attached.
      await json('/inference/reservations/' + reservation + '/cancel', {}).catch(() => {});
    }
    if (inference !== current) return;
    if (error.receipt) {
      byId('infer-reservation-id').value = error.receipt.reservation_id;
      set('infer-reservation-receipt', JSON.stringify(error.receipt, null, 2));
      byId('infer-reservation-receipt').hidden = false;
      error.message = error.receipt.queue_reason || error.message;
    }
    if (error.name === 'AbortError') {
      set('result-status', '已停止接收');
    } else {
      set('result-status', byId('result').textContent ? '生成中断 · 已保留部分输出' : '生成失败');
      throw error;
    }
  } finally {
    if (inference === current) {
      if (!measured) set('result-usage', '本次响应未提供用量统计');
      inference = undefined;
      byId('cancel').disabled = true;
    }
  }
});
byId('cancel').addEventListener('click', () => inference?.abort());
