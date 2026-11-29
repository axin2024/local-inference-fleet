'use strict';

const assert = require('node:assert/strict');
const { join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function checkLifecycle(browser, origin, token) {
  const id = process.env.FLEET_NODES_LIFECYCLE_INSTANCE;
  assert.match(id, /^[a-f0-9]{32}$/);
  const evidence = process.env.FLEET_NODE_EVIDENCE;
  const screens = [];
  for (const width of [1440, 390]) {
    const page = await browser.newPage({viewport: {width, height: 900}, locale: 'zh-CN'});
    page.setDefaultTimeout(8000);
    await page.goto(origin);
    await page.locator('#credential').fill(token);
    await page.locator('#connect button').press('Enter');
    const instance = page.locator('#instances').getByRole('button', {name: id, exact: true});
    await instance.press('Enter');
    screens.push({width, page, instance});
  }

  async function checkState({width, page}, phase, label, probe) {
    const detail = page.locator('#instance-detail');
    await detail.getByText(label, {exact: true}).waitFor();
    await detail.getByText(probe, {exact: true}).waitFor();
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    if (evidence) await detail.screenshot({path: join(evidence, `lifecycle-${phase}-${width}.png`)});
  }

  const advance = async () => {
    const response = await screens[0].page.request.post(`${origin}/fixture/engine-tick`, {headers: {Authorization: `Bearer ${token}`}});
    assert.equal(response.status(), 204);
  };
  for (const screen of screens) await checkState(screen, 'loading', '启动中，等待探针', '暂无探针结果');
  await advance();
  for (const screen of screens) {
    await screen.page.locator('#reload').press('Enter');
    await checkState(screen, 'ready', '探针通过，已就绪', '5 ms');
  }

  const {page, instance} = screens[1];
  const row = instance.locator('xpath=ancestor::tr');
  const drain = page.waitForResponse(response => response.url().endsWith(`/api/instances/${id}/drain`));
  await row.getByRole('button', {name: '停止接收新请求', exact: true}).press('Enter');
  const drained = await drain;
  assert.equal(drained.status(), 200);
  assert.equal((await drained.json()).state, 'draining');
  for (const screen of screens) {
    if (screen.page !== page) await screen.page.locator('#reload').press('Enter');
    await checkState(screen, 'draining', '停止接单，排空中', '5 ms');
  }

  await advance();
  for (const screen of screens) {
    await screen.page.locator('#reload').press('Enter');
    await checkState(screen, 'stopped', '引擎已停止', '5 ms');
    await screen.page.locator('#instance-detail').getByText('实例未就绪', {exact: true}).waitFor();
    await screen.page.close();
  }
  console.log(JSON.stringify({id, widths: screens.map(screen => screen.width), probe_ms: 5,
    states: ['loading', 'ready', 'draining', 'evicted']}));
}

async function run() {
  const origin = process.env.FLEET_NODES_ORIGIN;
  const token = process.env.FLEET_NODES_ADMIN;
  const incoming = process.env.FLEET_NODES_IMPORT;
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  assert.ok(token);
  assert.match(incoming, /^[a-f0-9]{64}$/);
  const browser = await chromium.launch({ executablePath: process.env.FLEET_TEST_CHROME || undefined });
  const nodeLabels = {
    'live-cpu': ['在线', '可进入候选', 'Fixture CPU', '0 MiB'],
    'stale-gpu': ['心跳已过期', '暂停进入候选', 'Fixture CUDA', '2,048 MiB'],
    'unreported': ['等待首次心跳', '暂停进入候选', '待上报', '待上报'],
    'retired-gpu': ['已退役', '暂停进入候选', 'Fixture CUDA', '2,048 MiB'],
  };
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ viewport: { width, height: 900 }, locale: 'zh-CN' });
      page.setDefaultTimeout(8000);
      await page.goto(origin);
      await page.locator('#credential').fill(token);
      await page.locator('#connect button').press('Enter');
      const cards = page.locator('#nodes [data-node]');
      await cards.first().waitFor();
      const proof = page.waitForResponse(response => new URL(response.url()).pathname === '/api/nodes');
      await page.locator('#reload').press('Enter');
      const response = await proof;
      assert.equal(response.status(), 200);
      assert.equal(await cards.count(), 4);
      const readback = await response.json();
      for (const node of readback) {
        const card = page.locator(`#nodes [data-node="${node.id}"]`);
        const fact = label => card.getByText(label, { exact: true }).locator('xpath=following-sibling::dd[1]');
        const [status, scheduling, device, vram] = nodeLabels[node.id];
        assert.equal(await fact('状态').textContent(), status);
        assert.equal(await fact('节点调度').textContent(), scheduling);
        assert.equal(await fact('设备').textContent(), device);
        assert.equal(await fact('显存预算').textContent(), vram);
        assert.equal(node.available, node.id === 'live-cpu');
        if (node.available) {
          assert.equal(await fact('磁盘空闲').textContent(), '2,048 MiB');
          assert.equal(node.protected_cache_packs.length, 1);
          assert.match(await fact('受保护模型包').textContent(), new RegExp(node.protected_cache_packs[0]));
        } else {
          assert.equal(await fact('受保护模型包').textContent(), '等待有效心跳');
        }
        if (node.last_heartbeat) assert.equal(await card.locator('time').getAttribute('datetime'), node.last_heartbeat);
        else assert.equal(await fact('最近心跳').textContent(), '暂无有效心跳记录');
      }
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      if (process.env.FLEET_NODE_EVIDENCE) {
        await page.locator('#nodes').screenshot({ path: join(process.env.FLEET_NODE_EVIDENCE, `node-cards-${width}.png`) });
      }
      const instance = page.locator('#instances tbody tr').first();
      assert.match(await instance.textContent(), /0 B \/ 27 B/);
      await instance.getByRole('button').press('Enter');
      assert.match(await page.locator('#instance-facts').textContent(), /已确认复用 \/ 拉取0 B \/ 27 B/);
      await page.locator('nav button[data-tab="release"]').press('Enter');
      const card = page.locator('.pack-card').filter({hasText:'fixture · registered · Q4'});
      await card.waitFor();
      assert.match(await card.textContent(), /授权许可Apache-2.0授权确认人node-operator/);
      assert.match(await card.textContent(), /上下文上限2,048 tokens/);
      assert.match(await card.textContent(), /已校验 27 B \/ 27 B · 剩余 0 B/);
      const digest = readback.find(node => node.available).protected_cache_packs[0];
      assert.equal(await card.getAttribute('data-pack'), digest);
      assert.equal(await card.getByRole('progressbar').getAttribute('value'), '27');
      assert.match(await page.locator('.pack-card').filter({hasText:'fixture · legacy · Q4'}).textContent(), /历史登记暂无导入回执/);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      if (process.env.FLEET_NODE_EVIDENCE) {
        await page.locator('#packs').screenshot({ path: join(process.env.FLEET_NODE_EVIDENCE, `warehouse-${width}.png`) });
      }
      const importing = page.locator(`[data-import-digest="${incoming}"]`);
      await importing.getByRole('heading', { name: 'fixture · incoming · 正在导入' }).waitFor();
      assert.equal(await importing.getByRole('progressbar').getAttribute('value'), '0');
      assert.match(await importing.textContent(), /已核验字节0 B \/ 27 B剩余27 B/);
      assert.match(await importing.textContent(), /授权许可Apache-2.0导入操作人node-operator/);
      if (process.env.FLEET_NODE_EVIDENCE) {
        await importing.screenshot({ path: join(process.env.FLEET_NODE_EVIDENCE, `import-active-${width}.png`) });
      }
      if (width === 390) {
        const completed = await page.request.post(`${origin}/fixture/complete-import`, { headers: { Authorization: `Bearer ${token}` } });
        assert.equal(completed.status(), 204);
        await importing.waitFor({ state: 'detached' });
        const receipt = page.locator(`#packs [data-pack="${incoming}"]`);
        await receipt.waitFor();
        assert.match(await receipt.textContent(), /已校验 27 B \/ 27 B · 剩余 0 B/);
      }
      await page.close();
      console.log(`${width}px verified node health, protected cache digest, active import and durable receipt`);
    }
    await checkLifecycle(browser, origin, token);
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
