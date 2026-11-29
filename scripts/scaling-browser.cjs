'use strict';

const assert = require('node:assert/strict');
const { join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function run() {
  const origin = process.env.FLEET_NODES_ORIGIN;
  const token = process.env.FLEET_NODES_ADMIN;
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  const headers = { Authorization: `Bearer ${token}` };
  const tick = async () => {
    const response = await fetch(`${origin}/fixture/scaling-tick`, {method: 'POST', headers});
    assert.equal(response.status, 204, await response.text());
  };
  const browser = await chromium.launch({executablePath: process.env.FLEET_TEST_CHROME || undefined});
  const panels = [];
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({viewport: {width, height: 900}});
      page.setDefaultTimeout(8000);
      await page.goto(origin);
      await page.locator('#credential').fill(token);
      await page.locator('#connect button').press('Enter');
      await page.locator('#scope').filter({hasText: 'fleet-admin / admin'}).waitFor();
      await page.getByRole('button', {name: '容量', exact: true}).press('Enter');
      const policy = page.locator('#scaling-policy');
      const refresh = async () => {
        const response = page.waitForResponse(r => new URL(r.url()).pathname === '/api/capacity');
        await page.locator('#capacity-refresh').press('Enter');
        return (await response).json();
      };
      const detail = page.getByRole('region', {name: '扩缩容决策详情'});
      const fact = label => detail.getByText(label, {exact: true}).locator('xpath=following-sibling::dd[1]');
      const show = async id => {
        await page.locator('#capacity-actions').getByRole('button', {name: `replicas / ${id}`, exact: true}).press('Enter');
        assert.equal(await page.evaluate(() => document.activeElement.id), 'scaling-action-detail');
        assert.equal(await fact('决策编号').textContent(), String(id));
      };
      if (width === 1440) {
        await policy.getByLabel('配置资源池').selectOption('replicas');
        assert.equal(await policy.getByLabel('最少副本').inputValue(), '0');
        const save = async (min, max, revision) => {
          await policy.getByLabel('最多副本').fill(String(max));
          await policy.getByLabel('最少副本').fill(String(min));
          const pending = page.waitForResponse(response => response.request().method() === 'POST' &&
            new URL(response.url()).pathname === '/api/capacity/pools/replicas');
          await policy.getByRole('button', {name: '保存副本范围'}).press('Enter');
          const response = await pending;
          assert.equal(response.status(), 200, await response.text());
          const saved = await response.json();
          assert.deepEqual([saved.min_replicas, saved.max_replicas, saved.revision], [min, max, revision]);
          await page.locator('#notice').filter({hasText: `已保存 · 修订 ${revision}`}).waitFor();
        };
        await save(2, 2, 2);
        await tick();
        await refresh();
        await show(1);
        assert.equal(await fact('实例当前状态').textContent(), 'pending');
        assert.equal(await fact('触发时就绪 / 预热').textContent(), '0 / 0');
        assert.match(await fact('预热 / 探针').textContent(), /暂无记录/);
        await tick();
        await tick();
        await save(0, 1, 3);
        await tick();
        await tick();
      }
      const snapshot = await refresh();
      const expanded = snapshot.actions.find(action => action.scaling_id === 1);
      const drained = snapshot.actions.find(action => action.action === 'drain');
      assert.deepEqual([expanded.window.ready_replicas, expanded.min_replicas, expanded.max_replicas, expanded.probe_ms], [0, 2, 2, 5]);
      assert.deepEqual([drained.window.ready_replicas, drained.min_replicas, drained.max_replicas, drained.reason, drained.instance_state],
        [2, 0, 1, 'replica-limit', 'evicted']);
      await show(expanded.scaling_id);
      assert.equal(await fact('当时的副本范围').textContent(), '2–2');
      assert.ok(expanded.instance_ready_at);
      assert.match(await fact('预热 / 探针').textContent(), /\d+ ms \/ 5 ms/);
      if (process.env.FLEET_NODE_EVIDENCE) await detail.screenshot({path: join(process.env.FLEET_NODE_EVIDENCE, `scaling-expand-${width}.png`)});
      await show(drained.scaling_id);
      assert.equal(await fact('当时的副本范围').textContent(), '0–1');
      assert.equal(await fact('触发原因').textContent(), '副本超出新上限');
      assert.equal(await fact('变更实例').textContent(), drained.instance_id);
      assert.equal(await fact('触发时就绪 / 预热').textContent(), '2 / 0');
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      if (process.env.FLEET_NODE_EVIDENCE) await detail.screenshot({path: join(process.env.FLEET_NODE_EVIDENCE, `scaling-drain-${width}.png`)});
      await detail.getByRole('button', {name: '打开该实例'}).press('Enter');
      await page.locator('#instance-title').getByText(drained.instance_id, {exact: true}).waitFor();
      assert.equal(await page.evaluate(() => document.activeElement.id), 'instance-title');
      const actual = await fetch(`${origin}/api/instances/${drained.instance_id}`, {headers}).then(r => r.json());
      assert.equal(actual.state, 'evicted');
      panels.push({width, expand: expanded.scaling_id, drain: drained.scaling_id, instance: drained.instance_id,
        ready_at_drain: drained.window.ready_replicas, pool_rev: drained.pool_revision});
      await page.close();
    }
    console.log(JSON.stringify(panels));
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
