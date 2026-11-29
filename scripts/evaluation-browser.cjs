'use strict';

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { dirname, join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function run() {
  const [, , file] = process.argv;
  const { substitution_approval: approval } = JSON.parse(readFileSync(file, 'utf8'));
  assert.match(process.env.FLEET_BROWSER_ORIGIN || '', /^http:\/\/127\.0\.0\.1:\d+$/);
  const browser = await chromium.launch({executablePath: process.env.FLEET_TEST_CHROME || undefined});
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({viewport: {width, height: 900}});
      await page.goto(process.env.FLEET_BROWSER_ORIGIN);
      await page.locator('#credential').fill(process.env.FLEET_BROWSER_ADMIN);
      await page.locator('#connect button').press('Enter');
      await page.locator('#scope').filter({hasText: 'ops / admin'}).waitFor();
      await page.getByRole('button', {name: '容量', exact: true}).press('Enter');
      await page.getByRole('button', {name: approval.evaluation_id, exact: true}).press('Enter');
      const detail = page.getByRole('region', {name: '同任务集替代评估'});
      await detail.getByText(approval.comparison.task_set_sha256, {exact: true}).waitFor();
      assert.equal(await page.evaluate(() => document.activeElement.id), 'evaluation-detail');
      const fact = label => detail.getByText(label, {exact: true}).locator('xpath=following-sibling::dd[1]');
      assert.equal(await fact('获准应用').textContent(), approval.applications.join('、'));
      assert.equal(await fact('获准替代模型').textContent(), approval.approved_models.join('、'));
      assert.deepEqual(await fact('实测费用合计').allTextContents(), ['primary', 'alternate'].map(side => `${approval.comparison[side].charge_micros} 微单位`));
      assert.deepEqual(await fact('质量得分').allTextContents(), ['primary', 'alternate'].map(side => `${(approval[`${side}_score_bps`] / 100).toFixed(2)}%`));
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      await detail.screenshot({path: join(dirname(file), `evaluation-${width}.png`)});
      console.log(`${width}px verified ${approval.evaluation_id}, ${approval.samples} paired requests, application scope and settled costs`);
      await page.close();
    }
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
