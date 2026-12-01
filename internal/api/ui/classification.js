'use strict';

let classificationSession = new AbortController();
let classificationPreviewKey = '';
let classificationWorker;
let testProfiles = [];

function clearClassificationDisplay() {
  for (const id of ['class-preview','class-score','class-rows','class-errors']) byId(id).replaceChildren();
  set('class-progress','请输入作业编号。');
  classificationPreviewKey = '';
  byId('class-submit').disabled = true;
}
function resetClassification() {
  classificationSession.abort();
  classificationSession = new AbortController();
  classificationWorker?.abort();
  clearClassificationDisplay();
  byId('class-key').value = '';
  byId('class-job').value = '';
  byId('class-pool-panel').open = false;
  for (const id of ['class-pool-panel','class-policy-panel','class-traffic-panel']) byId(id).hidden = true;
  for (const id of ['class-totals','class-seconds','class-hardware','class-pool-receipt']) byId(id).replaceChildren();
  testProfiles = [];
}

function classificationBody() {
  return {pool:value('class-pool'),pack:value('class-pack'),labels:value('class-labels').split(',').map(s=>s.trim()),
    max_output_tokens:Number(value('class-max')),jsonl:byId('class-input').value};
}
function jobPath() {
  const id = value('class-job');
  if (!/^[0-9a-f]{32}$/.test(id)) throw new Error('请输入 32 位作业编号。');
  return '/v1/batch-jobs/'+id;
}
async function batchRequest(path, method='GET', body, key, signal=classificationSession.signal) {
  const token=value('class-key');
  if (!token) throw new Error('请输入应用密钥。');
  const headers={'Authorization':'Bearer '+token};
  if (body!==undefined) headers['Content-Type']='application/json';
  if (key) headers['X-Request-ID']=key;
  const response=await fetch(path,{method,headers,body:body===undefined?undefined:JSON.stringify(body),signal,cache:'no-store'});
  const data=await response.json();
  signal.throwIfAborted();
  if (!response.ok) {
    const err=new Error(data.error?.message??('HTTP '+response.status));
    err.status=response.status;
    throw err;
  }
  return data;
}
function progress(data) {
  const c=data.counts;
  set('class-progress',data.job+' · '+data.state+' · 等待 '+c.pending+' · 运行 '+c.running+' · 成功 '+c.succeeded+' · 失败 '+c.failed);
}
function invalidatePreview() {
  classificationPreviewKey='';
  byId('class-submit').disabled=true;
  set('class-preview','');
}
byId('class-key').addEventListener('input',()=>{
  classificationSession.abort();
  classificationSession=new AbortController();
  classificationWorker?.abort();
  clearClassificationDisplay();
});
byId('class-job').addEventListener('input',()=>{
  classificationWorker?.abort();
  classificationSession.abort();
  classificationSession=new AbortController();
  clearClassificationDisplay();
});
byId('class-upload').addEventListener('input',event=>{if(event.target.id!=='class-valid') invalidatePreview();});
eventAction('class-file','change',async()=>{
  const file=byId('class-file').files[0];
  if(!file)return;
  if(file.size>4*1024*1024)throw new Error('输入文件上限为 4 MiB。');
  byId('class-input').value=await file.text();
  invalidatePreview();
});
eventAction('class-upload','submit',async()=>{
  const body=classificationBody();
  const data=await batchRequest('/v1/batch-jobs/preview','POST',body);
  if(JSON.stringify(body)!==JSON.stringify(classificationBody()))return;
  classificationPreviewKey=crypto.randomUUID();
  byId('class-submit').disabled=!data.accepted;
  set('class-preview','可提交 '+data.accepted+' 行 · 最多 '+data.maximum_tokens+' token · 费用上限 '+data.maximum_fee_micros+' 微单位。 '+data.errors.map(e=>'第 '+e.line+' 行 '+e.reason).join('，'));
});
eventAction('class-submit','click',async()=>{
  if(!classificationPreviewKey)throw new Error('请先预览当前输入。');
  const out=await batchRequest('/v1/batch-jobs','POST',{...classificationBody(),submit_valid_rows:byId('class-valid').checked},classificationPreviewKey);
  byId('class-job').value=out.id;
  progress(await batchRequest(jobPath()));
});
eventAction('class-run','click',async()=>{
  if(classificationWorker)return;
  const worker=new AbortController();
  classificationWorker=worker;
  byId('class-run').disabled=true;
  const signal=AbortSignal.any([worker.signal,classificationSession.signal]);
  try {
    const path=jobPath();
    let state=await batchRequest(path,'GET',undefined,undefined,signal);
    while(state.state==='queued') {
      try{state=await batchRequest(path+'/next','POST',undefined,undefined,signal);}
      catch(err){if(err.status!==429)throw err;throw new Error('当前没有可认领的批槽位。可检查池配置和节点状态后继续运行。');}
      progress(state);
    }
    progress(state);
  } finally {classificationWorker=undefined;byId('class-run').disabled=false;}
});
for(const command of ['pause','resume','retry']){
  eventAction('class-'+command,'click',async()=>{
    const out=await batchRequest(jobPath()+'/'+command,'POST');
    if(command==='pause')classificationWorker?.abort();
    progress(out);
  });
}
async function results(){
  const out=await batchRequest(jobPath()+'/results');
  progress(out);
  table('class-rows',['行号','行键','状态','结果','尝试','首次错误','模型版本'],(out.results??[]).map(r=>[r.line,r.key,r.state,r.label,r.attempt,r.first_error,r.model_version]));
  return out;
}
eventAction('class-refresh','click',results);
eventAction('class-download','click',async()=>{
  const out=await results();
  const blob=new Blob((out.results??[]).map(r=>JSON.stringify(r)+'\n'),{type:'application/x-ndjson'});
  const url=URL.createObjectURL(blob);
  const link=document.createElement('a');
  link.href=url;link.download=out.job+'.jsonl';link.click();
  setTimeout(()=>URL.revokeObjectURL(url),1000);
});
async function quality(freeze){
  const q=await batchRequest(jobPath()+'/sample',freeze?'POST':'GET',freeze?{size:Number(value('class-sample-size'))}:undefined);
  set('class-score',q.sample?'冻结 '+q.sample+' 行 · 结构有效 '+q.schema_valid+'/'+q.sample+' · 正确 '+q.correct+' · 准确率 '+(100*q.accuracy).toFixed(1)+'%':'尚未冻结样本。');
  table('class-errors',['原始行','行键','原文','参考答案','模型结果','模型版本','模型包'],q.mismatches.map(x=>[x.line,x.key,x.input,x.expected,x.actual,x.model_version,x.pack]));
}
eventAction('class-freeze','click',()=>quality(true));
eventAction('class-quality','click',()=>quality(false));
eventAction('class-policy','submit',async()=>{
  const p=await(await request('/api/pools/'+encodeURIComponent(value('class-policy-pool'))+'/batch-policy',{method:'PUT',body:JSON.stringify({online_reserved:Number(value('class-reserved')),batch_concurrency:Number(value('class-concurrency')),borrow_idle:byId('class-borrow').checked})})).json();
  notice('已保留 '+p.online_reserved+' 个在线槽，批并发上限 '+p.batch_concurrency+'。');
});
eventAction('class-traffic','submit',async()=>{
  const data=await json('/api/applications/'+encodeURIComponent(value('class-app'))+'/traffic/'+encodeURIComponent(value('class-traffic-pool')));
  set('class-hardware',data.current_hardware.map(d=>d.node+' · '+d.device+' · '+d.engine+' · '+d.slots+' 槽').join(' / ')||'当前没有就绪节点');
  const ms=v=>v==null?'—':v.toFixed(1);
  table('class-totals',['类型','请求','失败','未计量失败','实计 token','费用（微单位）','排队 / 首 token / 总耗时（ms）'],data.totals.map(r=>[r.traffic,r.requests,r.failed,r.unmetered_failures,r.charged_tokens,r.charge_micros,[r.mean_queue_ms,r.mean_first_token_ms,r.mean_total_ms].map(ms).join(' / ')]));
  table('class-seconds',['UTC 秒','在线排队','批排队','批执行','在线耗时 ms','在线失败率'],data.last_minute_utc.map(s=>[s.utc,s.online_queued,s.batch_queued,s.batch_running,ms(s.online_mean_total_ms),s.online_finished?(100*s.online_failed/s.online_finished).toFixed(1)+'%':'—']));
});
byId('class-pool-panel').addEventListener('toggle',()=>handle(async()=>{
  if(!byId('class-pool-panel').open)return;
  const view=await json('/api/capacity');
  testProfiles=view.profiles.filter(p=>p.source==='measured');
  options('class-node',nodes.filter(n=>n.available).map(n=>[n.id,n.id]));
  options('class-profile',testProfiles.map(p=>[p.engine+' · '+p.device+' · '+p.slots+' 槽 · '+p.pack.slice(0,8),p.profile_id]));
}));
eventAction('class-create-pool','submit',async()=>{
  const profile=testProfiles.find(p=>p.profile_id===value('class-profile'));
  if(!profile)throw new Error('请选择已有的实测性能画像。');
  const pool=await json('/api/capacity/pools/'+encodeURIComponent(value('class-new-pool')),{pack:profile.pack,engine:profile.engine,profile_id:profile.profile_id,
    transfer_domain:value('class-domain'),nodes:[value('class-node')],allow_cpu:true,min_replicas:1,max_replicas:1,window_ms:1000,cooldown_ms:2000,max_context:Number(value('class-context')),tariff:{revision:1,input_micros_per_million:0,output_micros_per_million:0}});
  set('class-pool-receipt',pool.pool+' · 修订 '+pool.revision+' · '+pool.slots_per_replica+' 槽 · 测试费率 0');
});
