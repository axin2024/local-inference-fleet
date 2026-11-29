'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function connect(page, credential, role) {
  await page.locator('#credential').fill(credential);
  await page.locator('#connect').getByRole('button').click();
  await page.waitForFunction(expected => document.querySelector('#scope').textContent.endsWith(' / ' + expected), role);
}

async function keyboardAction(page, control, key) {
  await control.waitFor();
  for (let index = 0; index < 100; index++) {
    if (await control.evaluate(element => element === document.activeElement)) {
      if (key) await page.keyboard.press(key);
      return;
    }
    await page.keyboard.press('Tab');
  }
  assert.fail('The action could not be reached by Tab.');
}

async function compareDuringQueue(browser, env) {
  const origin = env.FLEET_BROWSER_ORIGIN;
  const appHeaders = { Authorization: 'Bearer ' + env.FLEET_BROWSER_APP, 'Content-Type': 'application/json' };
  const pages = [];
  const controllers = [];
  const submissions = [];
  const rooms = [];
  const createReservation = async (key, input, output) => {
    const response = await fetch(origin + '/inference/reservations', {
      method: 'POST', headers: { ...appHeaders, 'Idempotency-Key': key },
      body: JSON.stringify({ service_class: 'standard', model: 'upgrade-fixture', input_tokens: input,
        max_output_tokens: output, deadline: new Date(Date.now() + 40000).toISOString(), allowed_fallbacks: [] }),
    });
    return { status: response.status, record: await response.json() };
  };
  const reserve = async (key, message) => {
    const { status, record } = await createReservation(key, 128, 8);
    assert.equal(status, 202, JSON.stringify(record));
    const id = record.reservation_id;
    const controller = new AbortController();
    controllers.push(controller);
    submissions.push(fetch(origin + '/v1/chat/completions', {
      method: 'POST', signal: controller.signal,
      headers: { ...appHeaders, 'X-Fleet-Reservation': id, 'X-Request-ID': key, 'X-Fleet-Timeout-Ms': '40000' },
      body: JSON.stringify({ model: 'upgrade-fixture', messages: [{ role: 'user', content: message }], max_tokens: 8 }),
    }).then(response => response.status, error => {
      if (error.name !== 'AbortError') throw error;
      return 'aborted';
    }));
    return id;
  };
  const waitForReservation = async (id, states) => {
    const until = Date.now() + 8000;
    let record;
    do {
      const response = await fetch(origin + '/inference/reservations/' + id, { headers: appHeaders });
      assert.equal(response.status, 200);
      record = await response.json();
      if (states.includes(record.state)) return record;
      await delay(100);
    } while (Date.now() < until);
    assert.fail(`Reservation ${id} reached ${record.state}; expected ${states.join(', ')}.`);
  };
  let blocker;
  let queued;
  let waitingId;
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ viewport: { width, height: 900 } });
      pages.push(page);
      page.setDefaultTimeout(8000);
      await page.goto(origin);
      await keyboardAction(page, page.locator('#credential'));
      await page.keyboard.insertText(env.FLEET_BROWSER_ADMIN);
      await keyboardAction(page, page.locator('#connect button'), 'Enter');
      await page.locator('#scope').filter({ hasText: '/ admin' }).waitFor();
      await keyboardAction(page, page.getByRole('button', { name: '容量', exact: true }), 'Enter');
      for (const id of JSON.parse(env.FLEET_BROWSER_PROFILES)) {
        await keyboardAction(page, page.locator('#capacity-profiles').getByRole('checkbox', { name: new RegExp(id) }), 'Space');
      }
      const comparison = page.locator('#capacity-compare');
      const coldStart = comparison.getByRole('row').filter({ hasText: '冷启动 ms' });
      await coldStart.waitFor();
      assert.deepEqual((await coldStart.getByRole('cell').allTextContents()).slice(-2).sort(), ['500', '800']);
      if (env.FLEET_TEST_BROWSER_EVIDENCE) await comparison.screenshot({
        path: join(env.FLEET_TEST_BROWSER_EVIDENCE, `profiles-compare-${width}.png`),
      });
      await keyboardAction(page, page.getByRole('button', { name: '计量', exact: true }), 'Enter');
    }
    blocker = await reserve('browser-capacity-slot-holder', 'Hold the fixture slot');
    await waitForReservation(blocker, ['running']);
    queued = await reserve('browser-capacity-queued', 'Follow this queued fixture request');
    const observed = await waitForReservation(queued, ['queued']);
    assert.equal(observed.pool, env.FLEET_BROWSER_POOL);
    assert.equal(observed.queue_reason, 'primary-queue');
    const budget = await createReservation('browser-capacity-budget', 8, 248);
    assert.equal(budget.status, 429, JSON.stringify(budget.record));
    assert.equal(budget.record.queue_reason, 'token-or-queue-budget');
    const waiting = await createReservation('browser-capacity-awaiting-input', 32, 8);
    assert.equal(waiting.status, 202, JSON.stringify(waiting.record));
    waitingId = waiting.record.reservation_id;
    assert.equal(waiting.record.queue_reason, 'awaiting-input');
    for (const page of pages) {
      const width = page.viewportSize().width;
      await keyboardAction(page, page.getByRole('button', { name: '容量', exact: true }), 'Enter');
      const poolGroup = page.getByRole('region', { name: '主池等待', exact: true });
      const budgetGroup = page.getByRole('region', { name: '预算或队列上限', exact: true });
      const inputGroup = page.getByRole('region', { name: '等待应用输入', exact: true });
      const request = poolGroup.getByRole('button', { name: queued, exact: true });
      await request.locator('xpath=ancestor::tr').getByRole('cell', { name: 'queued', exact: true }).waitFor();
      await poolGroup.getByText(/就绪实例和空闲槽位/).waitFor();
      await budgetGroup.getByRole('button', { name: budget.record.reservation_id, exact: true }).waitFor();
      await budgetGroup.getByText(/剩余输入预算和剩余输出预算/).waitFor();
      await inputGroup.getByRole('button', { name: waitingId, exact: true }).waitFor();
      await inputGroup.getByText(/最终期限前提交与预留相符的请求/).waitFor();
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
      if (env.FLEET_TEST_BROWSER_EVIDENCE) await page.locator('#capacity-reservations').screenshot({
        path: join(env.FLEET_TEST_BROWSER_EVIDENCE, `admission-groups-${width}.png`),
      });
      await keyboardAction(page, request, 'Enter');
      const detail = page.locator('#capacity-reservation');
      await page.waitForFunction(() => document.activeElement.id === 'capacity-reservation');
      const facts = await detail.innerText();
      for (const displayed of [queued, observed.request_id, observed.pool, '等待主资源池准入', '20000 ms', '4096 / 256 Token',
        '请求已等', '预计等待', '暂无可用时间估计', '权重 60 / 100', '保护 6 / 10 个接单名额']) {
        assert.ok(facts.includes(displayed), displayed);
      }
      if (env.FLEET_TEST_BROWSER_EVIDENCE) await detail.screenshot({
        path: join(env.FLEET_TEST_BROWSER_EVIDENCE, `queued-request-${width}.png`),
      });
      await keyboardAction(page, detail.getByRole('button', { name: '定位所申请的资源池' }), 'Enter');
      assert.equal(await page.evaluate(() => document.activeElement.id), 'capacity-filter-pool');
      assert.equal(await page.locator('#capacity-filter-pool').inputValue(), observed.pool);
      await page.locator('#capacity-pools').getByRole('cell', { name: observed.pool + ' / ' + observed.pool_revision }).waitFor();
      rooms.push(width);
    }
    return { widths: rooms, reservationId: queued, requestId: observed.request_id, pool: observed.pool,
      groupedBudget: budget.record.reservation_id, groupedWaitingInput: waitingId,
      poolRevision: observed.pool_revision, queueReason: observed.queue_reason, queueLimitMs: 20000, inputBudget: 4096, outputBudget: 256 };
  } finally {
    for (const controller of controllers.toReversed()) controller.abort();
    await Promise.allSettled(submissions);
    if (waitingId) await fetch(origin + '/inference/reservations/' + waitingId + '/cancel', {
      method: 'POST', headers: appHeaders, body: '{}',
    });
    if (blocker) await waitForReservation(blocker, ['released', 'cancelled', 'failed', 'completed']);
    await Promise.all(pages.map(page => page.context().close()));
  }
}

function localTime(iso) {
  const timestamp = new Date(iso);
  return new Date(timestamp.getTime() - timestamp.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
}

async function rehearseCanary(page, env) {
  const model = 'upgrade-fixture';
  const release = () => page.getByRole('button', { name: '发布', exact: true }).click();
  const loadRoute = () => page.locator('#route-detail').press('Enter');
  const publish = () => page.getByRole('button', { name: '发布新修订', exact: true }).press('Enter');
  const routeSummary = page.locator('#route-summary');
  const evidence = env.FLEET_TEST_BROWSER_EVIDENCE;
  const base = env.FLEET_BROWSER_BASE_PACK;
  const canary = env.FLEET_BROWSER_CANARY_PACK;
  const traffic = [[base, 75], [canary, 25]].sort(([first], [second]) => first.localeCompare(second));
  const requestKey = (prefix, target) => {
    for (let index = 0; index < 100; index++) {
      const key = `${prefix}-${index}`;
      const bucket = createHash('sha256').update(`app\0${key}`).digest().readUInt32BE() % 100;
      if ((bucket < traffic[0][1] ? traffic[0][0] : traffic[1][0]) === target) return key;
    }
    assert.fail(`Fixture could not select a request key for ${target}`);
  };
  const dispatch = async (key, content, expected) => {
    const app = { Authorization: `Bearer ${env.FLEET_BROWSER_APP}` };
    const response = await page.request.post(`${env.FLEET_BROWSER_ORIGIN}/v1/chat/completions`, {
      headers: { ...app, 'X-Request-ID': key }, data: { model, messages: [{ role: 'user', content }], max_tokens: 8 },
    });
    assert.equal(response.status(), expected.status);
    const id = response.headers()['x-fleet-request'];
    assert.match(id, /^[a-f0-9]{32}$/);
    if (expected.status === 200) {
      assert.equal(response.headers()['x-fleet-model-version'], expected.version);
      assert.equal(response.headers()['x-fleet-route-revision'], String(expected.revision));
      assert.equal((await response.json()).choices[0].message.content, '4');
    }
    let receipt;
    for (let attempt = 0; attempt < 10; attempt++) {
      const result = await page.request.get(`${env.FLEET_BROWSER_ORIGIN}/api/requests/${id}`, { headers: app });
      receipt = await result.json();
      if (receipt.ended_at) break;
    }
    assert.ok(receipt?.ended_at, 'Request did not settle');
    assert.equal(receipt.route_revision, expected.revision);
    assert.equal(receipt.attempt.model_version, expected.version);
    assert.equal(receipt.state, expected.status === 200 ? 'completed' : 'failed');
    if (expected.status !== 200) assert.equal(receipt.error_kind, 'engine-http-503');
    return { id, route: receipt.route_revision, version: receipt.attempt.model_version, state: receipt.state };
  };

  await release();
  await page.locator('#route-model').fill(model);
  await routeSummary.filter({ hasText: /生效修订 1/ }).waitFor();
  const routeURL = new URL(`/api/routes/${model}`, env.FLEET_BROWSER_ORIGIN).href;
  let releaseRead;
  const holdRead = new Promise(resolve => { releaseRead = resolve; });
  await page.route(routeURL, async route => { await holdRead; await route.continue(); }, { times: 1 });
  const readStarted = page.waitForRequest(request => request.method() === 'GET' && request.url() === routeURL);
  const updatedObservations = page.waitForResponse(response => response.url().includes(`/api/requests?model=${model}`));
  const draft = `${base} 75\n${canary} 25`;
  try {
    await loadRoute();
    await readStarted;
    await page.locator('#weights').fill(draft);
  } finally {
    releaseRead();
  }
  await updatedObservations;
  assert.equal(await page.locator('#weights').inputValue(), draft, 'A delayed read replaced the existing route draft');
  const [published] = await Promise.all([
    page.waitForResponse(response => response.url() === routeURL && response.request().method() === 'POST'),
    publish(),
  ]);
  assert.equal(published.status(), 200);
  assert.deepEqual((await published.json()).weights, traffic.map(([pack, percent]) => ({ pack, percent })));
  await routeSummary.filter({ hasText: /生效修订 2/ }).waitFor();
  const routeTable = page.locator('#route-packs');
  const candidate = routeTable.getByRole('row').filter({ has: page.getByRole('cell', { name: 'candidate', exact: true }) });
  const baseline = routeTable.getByRole('row').filter({ has: page.getByRole('cell', { name: 'old', exact: true }) });
  try {
    await candidate.getByRole('cell', { name: '25%', exact: true }).waitFor();
  } catch (error) {
    throw new Error(`Canary comparison rendered: ${(await routeTable.innerText()).trim()}`, { cause: error });
  }
  await candidate.getByRole('cell', { name: '11', exact: true }).waitFor();
  await baseline.getByRole('cell', { name: '75%', exact: true }).waitFor();
  await baseline.getByRole('cell', { name: '5', exact: true }).waitFor();
  const receipts = [];
  receipts.push(await dispatch(requestKey('old', base), 'What is 2 plus 2?', { status: 200, version: 'old', revision: 2 }));
  receipts.push(await dispatch(requestKey('new', canary), 'What is 2 plus 2?', { status: 200, version: 'candidate', revision: 2 }));
  receipts.push(await dispatch(requestKey('new-error', canary), 'Reject this fixture request', { status: 502, version: 'candidate', revision: 2 }));
  await loadRoute();
  await candidate.locator('[data-pack]').filter({ hasText: /^1 \/ 1$/ }).waitFor();
  await baseline.locator('[data-pack]').filter({ hasText: /^1 \/ 0$/ }).waitFor();
  if (evidence) await routeTable.screenshot({ path: join(evidence, 'canary-desktop.png') });

  await page.setViewportSize({ width: 390, height: 840 });
  await page.locator('#rollback').fill('1');
  await page.getByRole('button', { name: '查看回滚目标', exact: true }).press('Enter');
  await page.locator('#route-target-summary').filter({ hasText: /历史修订 1/ }).waitFor();
  const target = page.locator('#route-target-packs');
  await target.getByRole('cell', { name: base, exact: true }).waitFor();
  await target.getByRole('cell', { name: '100%', exact: true }).waitFor();
  assert.equal(await candidate.count(), 1, 'Preview changed the live route');
  if (evidence) await target.screenshot({ path: join(evidence, 'rollback-target-mobile.png') });
  await publish();
  await routeSummary.filter({ hasText: /生效修订 3.*回滚至修订 1/ }).waitFor();
  await baseline.getByRole('cell', { name: '100%', exact: true }).waitFor();
  assert.equal(await candidate.count(), 0);
  receipts.push(await dispatch(requestKey('post-rollback', canary), 'What is 2 plus 2?', { status: 200, version: 'old', revision: 3 }));
  await loadRoute();
  await baseline.locator('[data-pack]').filter({ hasText: /^1 \/ 0$/ }).waitFor();
  return { canaryRevision: 2, configuredShares: { old: 75, candidate: 25 }, keptDraftDuringRefresh: true, rollbackRevision: 3, rollbackOf: 1, receipts };
}

async function run() {
  const env = process.env;
  const browser = await chromium.launch({ executablePath: env.FLEET_TEST_CHROME, headless: true });
  try {
    const page = await browser.newPage({viewport: {width: 1440, height: 900}});
    page.setDefaultTimeout(10000);
    const pageErrors = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    await page.goto(env.FLEET_BROWSER_ORIGIN);
    await connect(page, env.FLEET_BROWSER_ADMIN, 'admin');
    await page.getByRole('button', { name: '容量', exact: true }).click();
    await page.waitForFunction(pool => document.querySelector('#capacity-pools').textContent.includes(pool), env.FLEET_BROWSER_POOL);
    await page.locator('#capacity-filter-pool').selectOption(env.FLEET_BROWSER_POOL);
    await page.locator('#capacity-filter-class').selectOption('standard');
    for (const id of JSON.parse(env.FLEET_BROWSER_PROFILES)) {
      await page.locator('#capacity-profiles').getByRole('checkbox', {name: new RegExp(id)}).press('Space');
    }
    await page.locator('#capacity-compare').getByText('冷启动 ms', {exact: true}).waitFor();
    assert.match(await page.locator('#capacity-compare').textContent(), /500/);
    assert.match(await page.locator('#capacity-compare').textContent(), /800/);
    await page.locator('#sampling-summary').filter({hasText: /最后采样.*采样缺口/}).waitFor();
    await page.locator('#sampling-chart').waitFor();
    await page.locator('#sampling-metric').selectOption('observed_ttft_ms');
    await page.locator('#capacity-windows').getByText(/暂无采样/).first().waitFor();
    const sampledWindows = await page.locator('#capacity-windows tbody tr').count();
    await page.locator('#plan-pool').selectOption(env.FLEET_BROWSER_POOL);
    await page.locator('#plan-maximum').fill('1');
    await page.locator('#plan-from').fill(localTime(env.FLEET_BROWSER_FROM));
    await page.locator('#plan-until').fill(localTime(env.FLEET_BROWSER_UNTIL));
    const planPromise = page.waitForResponse(response => response.url().endsWith('/api/capacity/plan'));
    await page.getByRole('button', { name: '比较两种策略' }).click();
    const planResponse = await planPromise;
    assert.equal(planResponse.status(), 200);
    const plan = await planResponse.json();
    assert.equal(plan.fixed.cancelled, 1);
    assert.equal(plan.elastic.cancelled, 1);
    await page.locator('#plan-result tbody tr').nth(1).waitFor();
    const download = page.waitForEvent('download');
    await page.getByRole('button', { name: '下载试算底稿' }).click();
    assert.match((await download).suggestedFilename(), /^capacity-plan-.+\.json$/);
    await page.locator('#capacity-reservations').getByRole('button', {name: env.FLEET_BROWSER_RESERVATION}).press('Enter');
    await page.waitForFunction(id => document.querySelector('#capacity-reservation').textContent.includes(id), env.FLEET_BROWSER_RESERVATION);
    await page.getByRole('button', {name: '定位所申请的资源池'}).press('Enter');
    assert.equal(await page.locator('#capacity-filter-pool').inputValue(), env.FLEET_BROWSER_POOL);
    await page.getByRole('button', {name: '发布', exact: true}).click();
    await page.locator('#route-model').fill('upgrade-fixture');
    await page.locator('#route-detail').click();
    await page.locator('#route-packs').getByText('100%', {exact: true}).waitFor();
    await page.locator('#route-packs').getByRole('button', {name: new RegExp(env.FLEET_BROWSER_INSTANCE)}).click();
    await page.locator('#instance-facts').getByText('5 ms', {exact: true}).waitFor();
    if (env.FLEET_TEST_BROWSER_EVIDENCE) fs.mkdirSync(env.FLEET_TEST_BROWSER_EVIDENCE, { recursive: true });
    const queueJourney = await compareDuringQueue(browser, env);
    const canary = await rehearseCanary(page, env);
    await page.getByRole('button', {name: '计量', exact: true}).click();
    await page.locator('#requests').getByText(env.FLEET_BROWSER_REQUEST, {exact: true}).waitFor();
    for (const width of [768, 390, 320]) {
      await page.setViewportSize({width, height: 840});
      const layout = await page.evaluate(() => ({width: innerWidth, document: document.documentElement.scrollWidth,
        overflowing: [...document.querySelectorAll('body *')]
          .filter(node => !node.closest('.scroll') && node.getBoundingClientRect().right > innerWidth + 1)
          .slice(0, 12).map(node => node.id || node.className || node.localName)}));
      assert.ok(layout.document <= layout.width, `overflow at ${width}: ${JSON.stringify(layout)}`);
    }
    await connect(page, env.FLEET_BROWSER_APP, 'application');
    assert.equal(await page.getByRole('button', { name: '容量', exact: true }).isVisible(), false);
    assert.equal(await page.locator('#capacity-pools').textContent(), '');
    assert.equal(await page.locator('#plan-result').textContent(), '');
    assert.equal(await page.locator('#route-packs').textContent(), '');
    assert.equal(await page.locator('#route-target-packs').textContent(), '');
    assert.deepEqual(pageErrors, []);
    if (env.V3_QA_DIR && env.FLEET_TEST_BROWSER_EVIDENCE) {
      const {checkWorkbench} = require(join(env.V3_QA_DIR, 'workbench-qa.cjs'));
      await checkWorkbench(chromium, browser, {
        project: 'local-inference-fleet', output: join(env.FLEET_TEST_BROWSER_EVIDENCE, 'workbench'),
        target: new URL(env.FLEET_BROWSER_ORIGIN).href, executablePath: env.FLEET_TEST_CHROME,
        content: '#capacity-pools tbody', control: '#capacity-filter-pool',
        prepare: async current => {
          await connect(current, env.FLEET_BROWSER_ADMIN, 'admin');
          await current.getByRole('button', {name: '容量', exact: true}).click();
        },
        milestones: ['navigation', 'operator credential entry', 'capacity tab selected', 'pool data visible'],
        loadedTabs: {
          switches: [{
            label: '集群 → 已加载容量',
            control: '[data-tab="capacity"]',
            feedback: '#capacity-pools tbody',
            prepare: async page => {
              await page.locator('#capacity-pools tbody').waitFor();
              await page.locator('[data-tab="overview"]').click();
            },
          }],
        },
      });
    }
    process.stdout.write(JSON.stringify({checks: ['pool-listed', 'planner-compares-same-window', 'plan-download',
      'reservation-detail', 'compared-saved-profiles', 'sampling-outage-not-zero-filled', 'route-to-probed-instance',
      'historic-request-present', 'application-role-clears-operations'], chromium: browser.version(), trace_sha256: plan.trace_sha256,
      sampled_windows: sampledWindows, mobile_widths: [768, 390, 320], queueJourney, canary}));
  } finally {
    await browser.close();
  }
}

run().catch(error => {
  console.error(error.stack);
  process.exitCode = 1;
});
