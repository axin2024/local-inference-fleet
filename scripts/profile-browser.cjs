'use strict';

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { dirname, join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function run() {
  const [, , file] = process.argv;
  const report = JSON.parse(readFileSync(file, 'utf8'));
  const profiles = Object.values(report.workload_profiles.north);
  const origin = process.env.FLEET_BROWSER_ORIGIN;
  assert.match(origin || '', /^http:\/\/127\.0\.0\.1:\d+$/);
  const browser = await chromium.launch({executablePath: process.env.FLEET_TEST_CHROME || undefined});
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({viewport: {width, height: 900}});
      await page.goto(origin);
      await page.locator('#credential').fill(process.env.FLEET_BROWSER_ADMIN);
      await page.locator('#connect button').press('Enter');
      await page.locator('#scope').filter({hasText: 'ops / admin'}).waitFor();
      await page.getByRole('button', {name: '容量', exact: true}).press('Enter');
      await page.getByLabel('基准引擎').selectOption(profiles[0].engine);
      await page.getByLabel('基准设备').selectOption(profiles[0].device);
      const chart = page.getByRole('region', {name: '节点和词元长度的性能实测'});
      const table = page.locator('#capacity-profiles');
      for (const profile of profiles) {
        const w = profile.workload;
        const label = `${w.node_type} · ${w.prompt_tokens} 输入 / ${w.generated_tokens} 生成 Token`;
        const group = chart.locator('section').filter({has: page.getByRole('heading', {name: label, exact: true})});
        assert.deepEqual(await group.locator('meter').evaluateAll(bars => bars.map(bar => bar.value)),
          [profile.cold_ms, profile.warm_ms]);
        assert.match(await group.locator('.profile-axis').textContent(), /ms$/);
        const row = table.getByRole('row').filter({hasText: profile.profile_id});
        await row.getByText('实测', {exact: true}).waitFor();
        const confirmed = await row.getByRole('cell').nth(7).textContent();
        assert.ok(confirmed && confirmed !== '—' && confirmed !== '暂无记录');
        await row.getByRole('checkbox').press('Space');
      }
      assert.match(await page.locator('#capacity-compare').textContent(), /解码 Token\/s/);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      await chart.screenshot({path: join(dirname(file), `profile-lengths-${width}.png`)});
      console.log(`${width}px verified measured profiles ${profiles.map(p => p.profile_id).join(', ')}`);
      await verifyLedger(page, report.usage_ledger, width, dirname(file));
      await page.close();
    }
  } finally {
    await browser.close();
  }
}

async function verifyLedger(page, entries, width, evidence) {
  await page.getByRole('button', {name: '计量', exact: true}).press('Enter');
  const table = page.getByRole('region', {name: '请求结算底稿'});
  const details = page.getByRole('region', {name: '请求结算详情'});
  const value = label => details.getByText(label, {exact: true}).locator('xpath=following-sibling::dd[1]');
  await page.getByLabel('计划或实际资源池').fill('chat');
  for (const [action, entry] of Object.entries(entries)) {
    await page.getByLabel('请求或预留 ID').fill(entry.request_id || entry.reservation_id);
    await page.getByRole('button', {name: '查询结算底稿', exact: true}).press('Enter');
    await table.getByRole('button', {name: entry.reservation_id, exact: true}).press('Enter');
    assert.equal(await details.evaluate(node => node === document.activeElement), true);
    assert.equal(await value('预留 ID').textContent(), entry.reservation_id);
    assert.equal(await value('请求 ID').textContent(), entry.request_id || '—');
    assert.equal(await value('重试自预留').textContent(), entry.retry_of || '—');
    assert.equal(await value('计量 ID').textContent(), entry.usage_id || '—');
    assert.equal(await value('结算 Token').textContent(), String(entry.settled_tokens ?? '—'));
    assert.equal(await value('结算费用').textContent(), entry.usage ? `${entry.usage.charge_micros} 微单位` : '未执行 · 无费用');
    if (entry.usage) {
      assert.equal(await value('计量来源').textContent(), entry.usage.usage_source === 'engine-stream' ? '引擎流式报送' : '引擎报送');
    }
    assert.equal(await value('实际资源池 / 修订').textContent(), entry.actual_pool ? `${entry.actual_pool} / ${entry.actual_pool_revision}` : '—');
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await details.screenshot({path: join(evidence, `usage-${action}-${width}.png`)});
  }
  console.log(`${width}px verified unexecuted cancellation, partial metering and settled retry by request and pool`);
}

run().catch(error => { console.error(error); process.exitCode = 1; });
