'use strict';

const assert = require('node:assert/strict');
const { join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function run() {
  const origin = process.env.FLEET_NODES_ORIGIN;
  const token = process.env.FLEET_NODES_ADMIN;
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  assert.ok(token);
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
        if (node.last_heartbeat) assert.equal(await card.locator('time').getAttribute('datetime'), node.last_heartbeat);
        else assert.equal(await fact('最近心跳').textContent(), '暂无有效心跳记录');
      }
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      if (process.env.FLEET_NODE_EVIDENCE) {
        await page.locator('#nodes').screenshot({ path: join(process.env.FLEET_NODE_EVIDENCE, `node-cards-${width}.png`) });
      }
      await page.close();
      console.log(`${width}px verified live, stale, unreported, and retired hardware cards against server readback`);
    }
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
