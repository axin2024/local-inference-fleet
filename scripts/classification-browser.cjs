'use strict';

const assert = require('node:assert/strict');
const {readFile} = require('node:fs/promises');
const {chromium} = require(process.env.FLEET_TEST_PLAYWRIGHT || 'playwright');

async function checkWorkbench(page,width) {
  const origin=process.env.FLEET_BROWSER_ORIGIN;
  const pack=process.env.FLEET_BROWSER_PACK;
  await page.goto(origin);
  const element=id=>page.locator('#'+id);
  await element('credential').fill(process.env.FLEET_BROWSER_OPERATOR);
  await page.locator('#connect button').click();
  await element('class-pool-panel').locator('summary').click();
  await element('class-node').selectOption('classification');
  await element('class-profile').selectOption({index:1});
  await element('class-new-pool').fill('browser-test-'+width);
  await page.locator('#class-create-pool button').click();
  await element('class-pool-receipt').getByText(/4 槽/).waitFor();
  await page.getByRole('button',{name:'批量分类',exact:true}).click();
  await element('class-policy-pool').fill('browser-test-'+width);
  await page.locator('#class-policy button').click();
  await element('notice').getByText(/已保留 2/).waitFor();
  await element('class-key').fill(process.env.FLEET_BROWSER_APPLICATION);
  await element('class-job').fill(process.env.FLEET_BROWSER_JOB);
  await element('class-refresh').click();
  await element('class-progress').getByText(/成功 98/).waitFor();
  await element('class-quality').click();
  await element('class-score').getByText(/90.0%/).waitFor();
  assert.equal(await element('class-errors').locator('tbody tr').count(),2);
  const download=page.waitForEvent('download');
  await element('class-download').click();
  const file=await download;
  const saved=await readFile(await file.path(),'utf8');
  const rows=saved.trim().split('\n').map(line=>JSON.parse(line));
  assert.equal(rows.length,98);
  assert.equal(rows[0].line,1);
  assert.equal(rows[97].line,100);
  await element('class-app').fill('classify-lab');
  await element('class-traffic-pool').fill('classification');
  await page.locator('#class-traffic button').click();
  await element('class-totals').getByText('online',{exact:true}).waitFor();
  assert.equal(await element('class-seconds').locator('tbody tr').count(),60);
  await element('class-pool').fill('classification');
  await element('class-pack').fill(pack);
  await element('class-input').fill('{"key":"test","input":"sample 70","reference":"yes"}\n{"key":"bad"}');
  await page.locator('#class-upload button[type=submit], #class-upload button:not([type])').click();
  await element('class-preview').getByText(/可提交 1 行.*第 2 行/).waitFor();
  await element('class-valid').check();
  await element('class-submit').click();
  await element('class-progress').getByText(/等待 1/).waitFor();
  const id=await element('class-job').inputValue();
  assert.notEqual(id,process.env.FLEET_BROWSER_JOB);
  await element('class-sample-size').fill('1');
  await element('class-freeze').click();
  await element('class-score').getByText(/冻结 1 行/).waitFor();
  await element('class-pause').click();
  await element('class-progress').getByText(/paused/).waitFor();
  await element('class-resume').click();
  await element('class-progress').getByText(/queued/).waitFor();
  await element('class-run').click();
  await element('class-progress').getByText(/complete.*成功 1/).waitFor();
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  console.log(JSON.stringify({width,pool:'browser-test-'+width,slots:4,downloaded:rows.length,quality:0.9,job:id}));
}
(async()=>{
  const browser=await chromium.launch({executablePath:process.env.FLEET_TEST_CHROME||undefined});
  try{
    for(const width of [1440,390]){
      const page=await browser.newPage({viewport:{width,height:900},locale:'zh-CN'});
      page.setDefaultTimeout(8000);
      try{await checkWorkbench(page,width);}finally{await page.close();}
    }
  }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});
