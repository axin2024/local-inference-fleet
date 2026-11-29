'use strict';

const assert = require('node:assert/strict');
const { join } = require('node:path');
const { chromium } = require(process.env.FLEET_TEST_PLAYWRIGHT);

const env = process.env;
const model = 'upgrade-fixture';

async function connect(page, credential, role) {
  await page.getByLabel('访问凭据').fill(credential);
  await page.getByRole('button', { name: '连接', exact: true }).click();
  await page.locator('#scope').filter({ hasText: new RegExp('/ ' + role + '$') }).waitFor();
}

async function trial(browser, width) {
  const page = await browser.newPage({ viewport: { width, height: 900 } });
  page.setDefaultTimeout(10000);
  try {
    await page.goto(env.FLEET_BROWSER_ORIGIN);
    await connect(page, env.FLEET_BROWSER_APP, 'application');
    const card = page.getByRole('article', { name: '返回内容' });
    const status = card.getByRole('status');
    const output = card.locator('#result');
    const usage = card.locator('#result-usage');
    const facts = card.locator('#result-meta');
    const form = page.locator('#prompt-form');
    await form.getByLabel('模型', { exact: true }).fill(model);
    await form.getByLabel('服务等级', { exact: true }).fill('standard');
    await form.locator('#max-tokens').fill('8');
    const start = async (message) => {
      await form.getByLabel('输入', { exact: true }).fill(message);
      await form.getByRole('button', { name: '运行', exact: true }).press('Enter');
    };
    const streaming = '正在接收流式输出';
    const fixtureUsage = '本次响应 · 输入 9 Token · 生成 2 Token';
    const completion = page.waitForResponse(response => response.url().endsWith('/v1/chat/completions'));
    await start('Complete this fixture stream');
    const response = await completion;
    assert.equal(response.status(), 200);
    assert.equal(response.headers()['x-fleet-actual-model'], model);
    assert.equal(response.headers()['x-fleet-model-version'], 'old');
    const requestId = response.headers()['x-fleet-request'];
    assert.match(requestId, /^[a-f0-9]{32}$/);
    await page.waitForFunction(() => document.querySelector('#result').textContent === 'First ');
    assert.equal(await status.textContent(), streaming);
    assert.equal(await usage.textContent(), '等待用量统计');
    await status.filter({ hasText: /^已完成$/ }).waitFor();
    assert.equal(await output.textContent(), 'First second');
    assert.equal(await usage.textContent(), fixtureUsage);
    assert.equal(await facts.locator('dt').evaluateAll(nodes => nodes.find(node => node.textContent === '实际模型').nextElementSibling.textContent), model);
    assert.equal(await facts.locator('dt').evaluateAll(nodes => nodes.find(node => node.textContent === '实际版本').nextElementSibling.textContent), 'old');
    assert.equal(await facts.getByText(requestId, { exact: true }).count(), 1);
    assert.equal(await card.getByLabel('请求 ID', { exact: true }).inputValue(), requestId);
    assert.equal(await facts.locator('dd').evaluateAll(nodes => nodes.every(node => node.scrollWidth === node.clientWidth)), true);
    await card.screenshot({ path: join(env.FLEET_TEST_BROWSER_EVIDENCE, `stream-result-${width}.png`) });
    await card.getByRole('button', { name: '查询回执' }).press('Enter');
    const receipt = card.locator('#request-receipt');
    await receipt.waitFor();
    const saved = JSON.parse(await receipt.textContent());
    assert.deepEqual([saved.id, saved.state, saved.prompt_tokens, saved.generated_tokens], [requestId, 'completed', 9, 2]);

    await start('Interrupt this fixture stream');
    await page.waitForFunction(() => document.querySelector('#result').textContent === 'First ');
    assert.equal(await status.textContent(), streaming);
    await status.filter({ hasText: /^生成中断 · 已保留部分输出$/ }).waitFor();
    assert.equal(await output.textContent(), 'First ');
    assert.equal(await usage.textContent(), '本次响应未提供用量统计');
    assert.equal(await receipt.isHidden(), true);

    await start('Stop this fixture stream');
    await page.waitForFunction(() => document.querySelector('#result').textContent === 'First ');
    await page.getByRole('button', { name: '停止接收' }).press('Enter');
    await status.filter({ hasText: /^已停止接收$/ }).waitFor();
    assert.equal(await output.textContent(), 'First ');
    assert.equal(await usage.textContent(), '本次响应未提供用量统计');

    await form.getByLabel('流式', { exact: true }).uncheck();
    await start('Show this fixture in one response');
    await status.filter({ hasText: /^已完成$/ }).waitFor();
    assert.equal(await output.textContent(), '4');
    assert.equal(await usage.textContent(), '本次响应 · 输入 9 Token · 生成 1 Token');
    await form.getByLabel('流式', { exact: true }).check();
    const running = page.waitForEvent('requestfailed', request => request.url().endsWith('/v1/chat/completions'));
    await start('Replace the session during this fixture stream');
    await page.waitForFunction(() => document.querySelector('#result').textContent === 'First ');
    await connect(page, env.FLEET_BROWSER_ADMIN, 'admin');
    await running;
    assert.deepEqual(await Promise.all([status, output, usage, facts].map(element => element.textContent())), ['', '', '', '']);
    assert.equal(await card.getByLabel('请求 ID', { exact: true }).inputValue(), '');
    return { width, model, version: 'old', requestId, streamed: 'First second', promptTokens: 9, generatedTokens: 2,
      interrupted: true, stopped: true, nonstream: true, sessionReset: true };
  } finally {
    await page.close();
  }
}

async function main() {
  const browser = await chromium.launch({ executablePath: env.FLEET_TEST_CHROME });
  try {
    const desktop = await trial(browser, 1440);
    const mobile = await trial(browser, 390);
    console.log(JSON.stringify({ desktop, mobile }));
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
