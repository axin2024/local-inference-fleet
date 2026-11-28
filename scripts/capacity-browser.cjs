'use strict';

const assert = require('node:assert/strict');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function connect(page, credential, role) {
  await page.locator('#credential').fill(credential);
  await page.locator('#connect').getByRole('button').click();
  await page.waitForFunction(expected => document.querySelector('#scope').textContent.endsWith(' / ' + expected), role);
}

function localTime(iso) {
  const timestamp = new Date(iso);
  return new Date(timestamp.getTime() - timestamp.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
}

async function run() {
  const env = process.env;
  const browser = await chromium.launch({ executablePath: env.FLEET_TEST_CHROME, headless: true });
  try {
    const page = await browser.newPage();
    const pageErrors = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    await page.goto(env.FLEET_BROWSER_ORIGIN);
    await connect(page, env.FLEET_BROWSER_ADMIN, 'admin');
    await page.getByRole('button', { name: '容量', exact: true }).click();
    await page.waitForFunction(pool => document.querySelector('#capacity-pools').textContent.includes(pool), env.FLEET_BROWSER_POOL);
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
    await page.locator('#capacity-reservation-id').fill(env.FLEET_BROWSER_RESERVATION);
    await page.getByRole('button', { name: '查询详情' }).click();
    await page.waitForFunction(id => document.querySelector('#capacity-reservation').textContent.includes(id), env.FLEET_BROWSER_RESERVATION);
    await connect(page, env.FLEET_BROWSER_APP, 'application');
    assert.equal(await page.getByRole('button', { name: '容量', exact: true }).isVisible(), false);
    assert.equal(await page.locator('#capacity-pools').textContent(), '');
    assert.equal(await page.locator('#plan-result').textContent(), '');
    assert.deepEqual(pageErrors, []);
    process.stdout.write(JSON.stringify({checks: ['pool-listed', 'planner-compares-same-window', 'plan-download',
      'reservation-detail', 'application-role-clears-operations'], chromium: browser.version(), trace_sha256: plan.trace_sha256}));
  } finally {
    await browser.close();
  }
}

run().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
