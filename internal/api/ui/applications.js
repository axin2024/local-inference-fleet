'use strict';

let fleetApplications = [];
let applicationRecord;
let applicationCursor;
let applicationTry;

function clearIssuedApplicationKey() {
  set('app-issued-token', '');
  byId('app-issued').hidden = true;
}

function resetApplications() {
  applicationTry?.abort();
  applicationTry = undefined;
  fleetApplications = [];
  applicationRecord = undefined;
  applicationCursor = undefined;
  clearIssuedApplicationKey();
  byId('app-details').hidden = true;
  byId('app-config').hidden = true;
  byId('app-key-form').hidden = true;
  byId('app-try-cancel').disabled = true;
  byId('app-try-run').disabled = false;
  for (const id of ['app-select', 'app-requests', 'app-try-result', 'app-request-raw', 'app-key-usage', 'app-keys']) {
    byId(id).replaceChildren();
  }
  set('app-try-status', '');
}

function applicationPath(app) {
  return '/api/applications/' + encodeURIComponent(app);
}

function loadApplicationForm(record) {
  const form = byId('app-config');
  form.reset();
  form.hidden = identity?.role !== 'admin';
  for (const [id, field] of [['app-name', 'app'], ['app-owner', 'owner'], ['app-class', 'service_class'],
    ['app-rate', 'requests_per_minute'], ['app-limit', 'monthly_tokens']]) {
    if (record) byId(id).value = record[field];
  }
  byId('app-models').value = record?.models.join(', ') ?? '';
  byId('app-name').readOnly = Boolean(record);
  set('app-revision', record ? '当前修订 ' + record.revision : '建立新应用');
}

async function refreshApplications(preferred = value('app-select')) {
  fleetApplications = await json('/api/applications');
  options('app-select', fleetApplications.map(app => [app.app + ' · ' + app.owner, app.app]));
  byId('app-select').value = fleetApplications.some(app => app.app === preferred) ? preferred : '';
  byId('app-new').hidden = identity?.role !== 'admin';
  await chooseApplication();
}

async function chooseApplication() {
  clearIssuedApplicationKey();
  applicationTry?.abort();
  byId('app-try-key').value = '';
  byId('app-try-prompt').value = '';
  byId('app-request-form').reset();
  byId('app-budget-form').reset();
  set('app-try-status', '');
  set('app-try-result', '');
  applicationCursor = undefined;
  const selected = fleetApplications.find(app => app.app === value('app-select'));
  applicationRecord = selected;
  byId('app-details').hidden = !selected;
  if (!selected) {
    byId('app-config').hidden = true;
    return;
  }
  loadApplicationForm(selected);
  byId('app-key-form').reset();
  byId('app-key-form').hidden = identity.role !== 'admin';
  set('app-scope', '负责人 ' + selected.owner + ' · 服务等级 ' + selected.service_class + ' · 模型 ' + selected.models.join('、'));
  options('app-try-model', selected.models.map(model => [model, model]));
  byId('app-try-model').value = selected.models[0];
  updateApplicationExample();
  await Promise.all([showApplicationKeys(), showApplicationBudget(), showApplicationRequests()]);
}

function updateApplicationExample() {
  const model = value('app-try-model');
  const endpoint = location.origin + '/v1/chat/completions';
  const ordinary = { model, messages: [{ role: 'user', content: 'Hello' }], max_tokens: 16 };
  const curl = (chat, stream) => [
    'curl ' + (stream ? '-N ' : '') + "'" + endpoint + "' \\",
    '  -H "Authorization: Bearer $FLEET_APP_KEY" \\',
    "  -H 'Content-Type: application/json' \\",
    '  -H "X-Request-ID: $(date +%s)-' + (stream ? 'stream' : 'json') + '" \\',
    "  -d '" + JSON.stringify(chat) + "'",
  ].join('\n');
  set('app-example', '# 流式调用\n' + curl({ ...ordinary, stream: true }, true) + '\n\n# 普通调用\n' + curl(ordinary, false));
}

async function showApplicationKeys() {
  const selected = applicationRecord;
  if (!selected) return;
  const keys = await json(applicationPath(selected.app) + '/keys');
  if (applicationRecord !== selected) return;
  const now = Date.now();
  const usable = key => !key.revoked_at && new Date(key.expires_at).getTime() > now;
  options('app-replace', keys.filter(usable).map(key => ['…' + key.tail, key.id]), '新增密钥');
  table('app-keys', ['尾号', '状态', '到期', '最近使用', '操作'], keys.map(key => [
    '…' + key.tail, key.revoked_at ? '已撤销' : usable(key) ? '有效' : '已到期', date(key.expires_at), date(key.last_used_at),
    identity.role === 'admin' && !key.revoked_at ? fleetButton('撤销 …' + key.tail, async () => {
      if (!window.confirm('撤销 ' + selected.app + ' 的密钥 …' + key.tail + '？已受理的调用会继续结算。')) return;
      await request(applicationPath(selected.app) + '/keys/' + encodeURIComponent(key.id), { method: 'DELETE' });
      notice('已撤销密钥 …' + key.tail);
      if (applicationRecord === selected) await showApplicationKeys();
    }) : null,
  ]));
}

async function showApplicationBudget() {
  const selected = applicationRecord;
  if (!selected) return;
  const result = await json(applicationPath(selected.app) + '/budget?' + new URLSearchParams({ period: value('app-period') }));
  if (applicationRecord !== selected) return;
  set('app-budget', result.period_start + ' 至 ' + result.next_period_start + ' UTC · 已结算 ' + result.settled_tokens +
    ' · 预留 ' + result.reserved_tokens + ' · 可用 ' + result.available_tokens + ' · 当前配置上限 ' + result.limit_tokens);
  table('app-key-usage', ['密钥', '请求数', '拒绝数', '已结算', '预留'], result.keys.map(key => [
    '…' + key.tail, key.requests, key.rejected_requests, key.settled_tokens, key.reserved_tokens,
  ]));
}

async function showApplicationRequests(before = '') {
  const selected = applicationRecord;
  if (!selected) return;
  const filter = new URLSearchParams({ id: value('app-request-id'), model: value('app-request-model'), state: value('app-request-state'), before });
  for (const name of ['from', 'until']) {
    const bound = value('app-request-' + name);
    if (bound) filter.set(name, new Date(bound).toISOString());
  }
  const result = await json(applicationPath(selected.app) + '/requests?' + filter);
  if (applicationRecord !== selected) return;
  applicationCursor = result.next_before;
  byId('app-older').hidden = !applicationCursor;
  byId('app-request-detail').hidden = true;
  table('app-requests', ['请求 ID', '请求模型', '实际模型 / 版本', '资源池', '输入 / 输出', '状态', '原因', '凭据', '受理时间'],
    result.requests.map(item => [
      fleetButton(item.id, () => {
        byId('app-request-detail').hidden = false;
        byId('app-request-detail').open = true;
        set('app-request-raw', JSON.stringify(item, null, 2));
      }), item.model, item.actual_model ? item.actual_model + ' / ' + (item.attempt?.model_version ?? '—') : '—',
      item.pool, (item.prompt_tokens ?? '—') + ' / ' + (item.generated_tokens ?? '—'), item.state,
      item.error_kind || item.scheduling_reason, '…' + item.key_tail, date(item.enqueued_at),
    ]));
}

async function copyApplicationText(id) {
  const contents = byId(id).textContent;
  if (!contents) return;
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(contents);
    notice('已复制');
  } else {
    const range = document.createRange();
    range.selectNodeContents(byId(id));
    window.getSelection().removeAllRanges();
    window.getSelection().addRange(range);
    notice('已选择文本，可使用键盘复制');
  }
}

eventAction('app-refresh', 'click', () => refreshApplications());
eventAction('app-select', 'change', chooseApplication);
eventAction('app-new', 'click', async () => {
  byId('app-select').value = '';
  await chooseApplication();
  loadApplicationForm(undefined);
  byId('app-name').focus();
});
eventAction('app-config', 'submit', async () => {
  const data = {
    app: value('app-name'), owner: value('app-owner'), service_class: value('app-class'),
    models: value('app-models').split(',').map(model => model.trim()).filter(Boolean),
    requests_per_minute: Number(value('app-rate')), monthly_tokens: Number(value('app-limit')), revision: applicationRecord?.revision ?? 0,
  };
  if (!window.confirm('保存 ' + data.app + ' · ' + data.service_class + ' · ' + data.models.join('、') + ' · 每月 ' + data.monthly_tokens + ' Token？')) return;
  const saved = await json('/api/applications', data);
  await refreshApplications(saved.app);
  notice('已保存 ' + saved.app + ' · 修订 ' + saved.revision);
});
eventAction('app-key-form', 'submit', async () => {
  const selected = applicationRecord;
  if (!selected) return;
  const replace = value('app-replace');
  const grace = Number(value('app-key-grace'));
  const hours = Number(value('app-key-hours'));
  if (replace && !window.confirm('为 ' + selected.app + ' 轮换 ' + byId('app-replace').selectedOptions[0].textContent + '，旧密钥最多继续有效 ' + grace + ' 秒？')) return;
  clearIssuedApplicationKey();
  const result = await json(applicationPath(selected.app) + '/keys', { lifetime_hours: hours, replace, grace_seconds: replace ? grace : 0 });
  if (applicationRecord !== selected) return;
  set('app-issued-token', result.token);
  byId('app-issued').hidden = false;
  byId('app-issued-token').focus();
  await showApplicationKeys();
});
eventAction('app-copy-key', 'click', () => copyApplicationText('app-issued-token'));
eventAction('app-hide-key', 'click', clearIssuedApplicationKey);
eventAction('app-copy-example', 'click', () => copyApplicationText('app-example'));
eventAction('app-try-model', 'change', updateApplicationExample);
eventAction('app-budget-form', 'submit', showApplicationBudget);
eventAction('app-request-form', 'submit', () => showApplicationRequests());
eventAction('app-older', 'click', () => showApplicationRequests(applicationCursor));
eventAction('app-try-cancel', 'click', () => applicationTry?.abort());

eventAction('app-try', 'submit', async () => {
  const selected = applicationRecord;
  if (!selected || applicationTry) return;
  const controller = new AbortController();
  applicationTry = controller;
  const signal = AbortSignal.any([controller.signal, auth.signal]);
  const key = byId('app-try-key');
  const stream = byId('app-try-stream').checked;
  byId('app-try-cancel').disabled = false;
  byId('app-try-run').disabled = true;
  set('app-try-result', '');
  set('app-try-status', '等待受理');
  let id = '';
  try {
    const headers = { 'Content-Type': 'application/json', Authorization: 'Bearer ' + key.value.trim() };
    key.value = '';
    const payload = { model: value('app-try-model'), max_tokens: Number(value('app-try-limit')),
      messages: [{ role: 'user', content: value('app-try-prompt') }], stream };
    const response = await fetch('/v1/chat/completions', { method: 'POST', headers, body: JSON.stringify(payload), cache: 'no-store', signal });
    id = response.headers.get('X-Fleet-Request') ?? '';
    const model = response.headers.get('X-Fleet-Actual-Model');
    const version = response.headers.get('X-Fleet-Model-Version');
    set('app-try-status', [id, model, version].filter(Boolean).join(' · '));
    if (!response.ok) {
      const result = await response.json().catch(() => ({}));
      throw new Error(result.error?.type ?? 'HTTP ' + response.status);
    }
    if (stream) await readStream(response, () => {}, signal, 'app-try-result');
    else {
      const result = await response.json();
      set('app-try-result', result.choices?.[0]?.message?.content ?? '');
    }
    set('app-try-status', '已收到完整响应 · ' + id);
  } catch (error) {
    if (applicationRecord === selected) {
      set('app-try-status', (signal.aborted ? '已停止接收' : error.message) + (id ? ' · ' + id : ''));
    }
  } finally {
    if (applicationTry === controller) {
      byId('app-try-cancel').disabled = true;
      byId('app-try-run').disabled = false;
      applicationTry = undefined;
    }
  }
  if (id && applicationRecord === selected) {
    byId('app-request-id').value = id;
    await Promise.all([showApplicationRequests(), showApplicationBudget(), showApplicationKeys()]);
  }
});
