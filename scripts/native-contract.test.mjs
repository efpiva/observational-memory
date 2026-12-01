import assert from 'node:assert/strict';
import { test } from 'node:test';
import { targets, validateBuilds, validateReceipts, packageIdentities, criterionStatuses } from './native-contract.mjs';
import { createA5Diagnostic, a5FailureForSummary, resetRecallObservations } from './a5-diagnostic.mjs';
import { mkdtemp, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { recalled } from '../tests/host/alpha/oracles.mjs';
import { captureFailureTiming, failureTimingForSummary } from './fixture-timing.mjs';
const source={sourceSha256:'a'.repeat(64),commit:'b'.repeat(40)};
const builds=()=>targets.map((target,i)=>({schemaVersion:2,target,...source,sha256:String(i+1).repeat(64),info:{apiVersion:36,storeSchemaVersion:23,runtimeStoreWireVersion:3,stageWireVersion:3,historicalFragmentWireVersion:1},privatePathScan:'passed',unicodeOperation:'passed'}));
const result=()=>({...source,targets:validateBuilds(builds(),source),packages:[{name:'core',version:'0.1.0-alpha.2',sha256:'d'.repeat(64)},{name:'adapter',version:'0.1.0-alpha.2',sha256:'e'.repeat(64)}]});
function receipts(r) { return targets.map(target=>({schemaVersion:2,target,packages:packageIdentities(r),nativeSha256:r.targets[target].sha256,smoke:{default:'passed',development:'passed',standalone:'passed',bundled:'passed',unicode:'passed'},criteria:criterionStatuses,cleanup:{forced:false,childrenClosed:true,groupsEmpty:true,serverClosed:true}})); }
test('native builds require exact complete unique same-source same-commit targets',()=>{
  assert.deepEqual(Object.keys(validateBuilds(builds(),source)),targets);
  assert.throws(()=>validateBuilds(builds().slice(1),source));
  const duplicate=builds();duplicate[2]=duplicate[1];assert.throws(()=>validateBuilds(duplicate,source));
  for(const field of ['sourceSha256','commit','target','sha256']) { const b=builds();b[1][field]='wrong';assert.throws(()=>validateBuilds(b,source)); }
  const mismatchedInfo=builds();mismatchedInfo[1].info.extraWireVersion=999;assert.throws(()=>validateBuilds(mismatchedInfo,source));
  for(const [field,value] of [['apiVersion',30],['apiVersion',35],...[20,21,22,24,'23'].map(value=>['storeSchemaVersion',value]),['runtimeStoreWireVersion',2],['stageWireVersion',2]]) {
    const prior=builds();prior.forEach(b=>{b.info[field]=value;});assert.throws(()=>validateBuilds(prior,source));
  }
});
test('native inventory refuses worker-only API 33 with otherwise compatible metadata',()=>{
  const prior=builds();prior.forEach(b=>{b.info.apiVersion=33;});
  assert.throws(()=>validateBuilds(prior,source),{code:'ERR_ASSERTION',actual:33,expected:36});
});
function blockedJourney(a5Failure) {
  return { criteria: { A5: { status: 'not_exercised' } }, failures: [{ a5Failure }] };
}
test('A5 failure after successful restart/reset identifies exact reset recall without changing acceptance',()=>{
  const diagnostic=createA5Diagnostic();
  assert.equal(diagnostic.failed(),undefined);
  diagnostic.mark('restart'); diagnostic.mark('restart_persistence'); diagnostic.mark('reset');
  diagnostic.mark('reset_recall');
  const result={status:'error',tool:'om_recall',error:'om_recall_refused',arguments:'PRIVATE'};
  diagnostic.observeResetRecall(result);
  assert.throws(()=>recalled(result,{}),{code:'ERR_ASSERTION',actual:'error',expected:'ok'},'diagnosis never converts failed exact recall to a pass');
  const journey=blockedJourney(diagnostic.failed());
  assert.deepEqual(a5FailureForSummary(journey),{substep:'reset_recall',outcome:'om_recall_refused'});
  assert.equal(journey.criteria.A5.status,'not_exercised');
  assert.equal(journey.failures.length,1);
  diagnostic.mark('reset_window');
  assert.deepEqual(diagnostic.failed(),{substep:'reset_window',outcome:'failed'},'old refusal cannot label a later failure');
  diagnostic.complete(); assert.equal(diagnostic.failed(),undefined);
});
test('A5 labels every bounded substep and confirms refusal only from the direct reset tool result',()=>{
  const diagnostic=createA5Diagnostic();
  for(const substep of ['restart','restart_persistence','reset','reset_recall','reset_window','deletion','retirement','deleted_recall']) {
    diagnostic.mark(substep);
    assert.deepEqual(a5FailureForSummary(blockedJourney(diagnostic.failed())),{substep,outcome:'failed'});
  }
  for(const result of [undefined,'om_recall_refused',new Error('om_recall_refused'),
    {status:'ok',tool:'om_recall',error:'om_recall_refused'},
    {status:'error',tool:'other',error:'om_recall_refused'},
    {status:'error',tool:'om_recall',error:'prefix om_recall_refused'},
    {status:'error',tool:'om_recall',error:{toString(){throw Error('PRIVATE');}}}]) {
    diagnostic.mark('reset_recall'); diagnostic.observeResetRecall(result);
    assert.deepEqual(diagnostic.failed(),{substep:'reset_recall',outcome:'failed'});
  }
  diagnostic.mark('reset');
  diagnostic.observeResetRecall({status:'error',tool:'om_recall',error:'om_recall_refused'});
  assert.deepEqual(diagnostic.failed(),{substep:'reset',outcome:'failed'});
  assert.throws(()=>diagnostic.mark('PRIVATE'));
});
test('published A5 diagnostics omit unknown fields and never inspect or serialize untrusted data',()=>{
  const expected={substep:'reset_recall',outcome:'om_recall_refused'};
  const poison={get message(){throw Error('PRIVATE');},toJSON(){throw Error('PRIVATE');}};
  const untrusted={...expected,raw:'PRIVATE',ids:['PRIVATE'],toJSON:poison.toJSON};
  Object.defineProperty(untrusted,'message',{get(){throw Error('PRIVATE');}});
  assert.deepEqual(a5FailureForSummary(blockedJourney(untrusted)),expected);
  for(const failure of [null,undefined,'PRIVATE',{},
    {substep:'PRIVATE',outcome:'failed'}, {substep:'reset',outcome:'PRIVATE'},
    {substep:'retirement',outcome:'om_recall_refused'},
    Object.create(expected),
    {get substep(){throw Error('PRIVATE');},outcome:'failed'},
    {substep:'reset',get outcome(){throw Error('PRIVATE');}},
    {substep:{toString(){throw Error('PRIVATE');}},outcome:'failed'}]) {
    assert.equal(a5FailureForSummary(blockedJourney(failure)),undefined);
  }
  const diagnostic=createA5Diagnostic(); diagnostic.mark('reset_recall');
  diagnostic.observeResetRecall({get status(){throw Error('PRIVATE');},tool:'om_recall',error:'om_recall_refused'});
  assert.deepEqual(diagnostic.failed(),{substep:'reset_recall',outcome:'failed'});
  for(const journey of [undefined,{}, {get failures(){throw Error('PRIVATE');}},
    {criteria:{A5:{status:'passed'}},failures:[{a5Failure:expected}]},
    {criteria:{A5:{status:'not_exercised'}},failures:[{}, {a5Failure:expected}]}]) {
    assert.equal(a5FailureForSummary(journey),undefined);
  }
  assert.equal(JSON.stringify(a5FailureForSummary(blockedJourney({...expected,raw:poison}))),JSON.stringify(expected));
});
test('reset recall observations are bounded, local and indeterminate for missing/corrupt evidence',async()=>{
  const root=await mkdtemp(path.join(tmpdir(),'om-a5-diagnostic-')), file=path.join(root,'receipts.jsonl');
  const unknown={resultPresence:'indeterminate',flatRefusal:'indeterminate'};
  try {
    assert.deepEqual(resetRecallObservations(file),unknown);
    await writeFile(file,'');
    assert.deepEqual(resetRecallObservations(file),{resultPresence:'absent',flatRefusal:'indeterminate'});
    const row={kind:'actor-result',phase:'reset',result:{status:'error',tool:'om_recall',error:'om_recall_refused'}};
    await writeFile(file,JSON.stringify(row)+'\n');
    assert.deepEqual(resetRecallObservations(file),{resultPresence:'present',flatRefusal:'yes'});
    for(const text of ['{PRIVATE}\n','{}\n',JSON.stringify({...row,phase:null})+'\n',JSON.stringify(row),JSON.stringify(row)+'\n{',JSON.stringify(row)+'\n'+JSON.stringify(row)+'\n',JSON.stringify({...row,result:null})+'\n']) {
      await writeFile(file,text); assert.deepEqual(resetRecallObservations(file),unknown);
    }
    for(const result of [{status:'error',tool:'om_recall',error:{message:'om_recall_refused'}},{details:row.result}]) {
      await writeFile(file,JSON.stringify({...row,result})+'\n');
      assert.deepEqual(resetRecallObservations(file),{resultPresence:'present',flatRefusal:'indeterminate'});
    }
    await writeFile(file,Buffer.from([0xff,0x0a])); assert.deepEqual(resetRecallObservations(file),unknown);
    await truncate(file,16*1048576+1); assert.deepEqual(resetRecallObservations(file),unknown);
  } finally { await rm(root,{recursive:true,force:true}); }
});
test('reset recall additions sanitize closed values, preserve first failure and stay reset-only',()=>{
  const diagnostic=createA5Diagnostic();
  diagnostic.mark('reset_recall'); diagnostic.resetRecallBoundary('background_settlement');
  const first=diagnostic.failed();
  diagnostic.resetRecallBoundary('post_oracle_write');
  diagnostic.observeResetRecall({status:'error',tool:'om_recall',error:'om_recall_refused'});
  assert.deepEqual(first,{substep:'reset_recall',outcome:'failed',boundary:'background_settlement'});
  const observations={resultPresence:'present',flatRefusal:'yes'};
  assert.deepEqual(a5FailureForSummary(blockedJourney({...first,observations})),{...first,observations});
  const poison={get resultPresence(){throw Error('PRIVATE');},get flatRefusal(){throw Error('PRIVATE');},toJSON(){throw Error('PRIVATE');}};
  for(const observations of [poison,{resultPresence:'PRIVATE',flatRefusal:'PRIVATE'},{resultPresence:'absent',flatRefusal:'no'},{resultPresence:'indeterminate',flatRefusal:'yes'}]) {
    assert.deepEqual(a5FailureForSummary(blockedJourney({...first,observations,boundary:'PRIVATE',oraclePassed:true})),{substep:'reset_recall',outcome:'failed'});
  }
  diagnostic.mark('reset_window'); diagnostic.resetRecallBoundary('post_oracle_write');
  assert.deepEqual(diagnostic.failed(),{substep:'reset_window',outcome:'failed'});
  assert.deepEqual(a5FailureForSummary(blockedJourney({substep:'retirement',outcome:'failed',boundary:'exact_oracle',observations})),{substep:'retirement',outcome:'failed'});
});
test('actual reset turn, finalization and public summary distinguish terminal, settlement, oracle and write failures',async()=>{
  const qualification=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  const verification=await readFile(new URL('./verify-platform.mjs',import.meta.url),'utf8');
  const section=(text,start,end)=>{const a=text.indexOf(start),b=text.indexOf(end,a);assert.ok(a>=0&&b>a);return text.slice(a,b);};
  const turn=section(qualification,'async function turn(', '\ntry {');
  const fail=section(qualification,'function fail(e)', '\nfunction signal(');
  const reset=section(qualification,"    a5Diagnostic.mark('reset_recall');", "    const resetSnapshot=");
  const finalize=qualification.split('\n').find(line=>line.includes('resetRecallObservations(receiptPath)'));
  assert.ok(finalize,'actual journey must finalize the independent receipt observation');
  const summary=section(verification,'  const a5Failure=a5FailureForSummary(journey);','  console.error(JSON.stringify(summary));');
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  const record={id:'root',text:'expected',derivation:{kind:'reflection',observationIds:[]}};
  const seedEvidence={snapshot:{memory:{records:[{record}]}},provenance:{root:{id:'root'},sources:[]}};
  const page={status:'ok',complete:true,traversalExhausted:true,rootId:'root',nodes:[{id:'root',kind:'record',status:'ok',record,parents:[],sources:[]}]};
  for(const scenario of ['submission','terminal','settlement','input','result','refused','oracle','write','passed','cleanup']) {
    const root=await mkdtemp(path.join(tmpdir(),'om-a5-wiring-')),receiptPath=path.join(root,'receipts.jsonl');
    try {
      const actor=['settlement','refused','cleanup'].includes(scenario)?{status:'error',tool:'om_recall',error:'om_recall_refused'}:structuredClone(page);
      if(scenario==='oracle') actor.nodes[0].record.text='different provenance';
      const rows=()=>[...(scenario==='input'?[]:[{kind:'llm_input',event:{runId:'run',sessionId:'session'},context:{agentId:'main'}}]),...(scenario==='result'?[]:[{kind:'actor-result',phase:'reset',result:actor}])];
      await writeFile(receiptPath,rows().map(r=>JSON.stringify(r)+'\n').join(''));
      const calls=[];
      const rpc=async(method,params,label,timeout)=>{calls.push({method,label,timeout});if(scenario==='submission')throw Error('PRIVATE submission');return method==='agent'?{runId:'run'}:{status:scenario==='terminal'?'error':'ok'};};
      const idle=async()=>{calls.push({method:'idle'});if(['settlement','cleanup'].includes(scenario))throw Error('PRIVATE settlement');};
      const evidenceWrite=async()=>{calls.push({method:'write'});if(scenario==='write')throw Error('PRIVATE write');};
      const run=new AsyncFunction('assert','rpc','idle','rows','randomUUID','a5Diagnostic','recalled','writeFile','path','root','receiptPath','seedEvidence','resetRecallObservations','captureFailureTiming',
        `let activePhase,gatewayTimerFired; const deadline=200; const failures=[]; const key='key',rootId='root'; const cleanup={childrenClosed:true,groupsEmpty:${scenario!=='cleanup'},serverClosed:true};\n${fail}\n${turn}\ntry {\n${reset}\n} catch(e) {fail(e);} finally {\n${finalize}\n}\nreturn {criteria:{A5:{status:'not_exercised'}},failures};`);
      const journey=await run(assert,rpc,idle,rows,()=> 'nonce',createA5Diagnostic(),recalled,evidenceWrite,path,root,receiptPath,seedEvidence,resetRecallObservations,(d,f)=>captureFailureTiming(d,f,100));
      let emitted;
      await new AsyncFunction('a5FailureForSummary','journey','target','result','packageIdentities','criterionStatuses','writeFile','path','out','failureTimingForSummary',summary)(a5FailureForSummary,journey,targets[0],result(),packageIdentities,criterionStatuses,async(_file,text)=>{emitted=JSON.parse(text);},path,root,failureTimingForSummary);
      const boundary={submission:'actor_submission',terminal:'actor_terminal',settlement:'background_settlement',input:'input_receipt_lookup',result:'actor_result_lookup',refused:'exact_oracle',oracle:'exact_oracle',write:'post_oracle_write',cleanup:'background_settlement'}[scenario];
      const observations=scenario==='cleanup'?{resultPresence:'indeterminate',flatRefusal:'indeterminate'}:scenario==='result'?{resultPresence:'absent',flatRefusal:'indeterminate'}:{resultPresence:'present',flatRefusal:['settlement','refused'].includes(scenario)?'yes':'no'};
      const expected=boundary?{substep:'reset_recall',outcome:scenario==='refused'?'om_recall_refused':'failed',boundary,observations,...(scenario==='write'?{oraclePassed:true}:{})}:undefined;
      assert.deepEqual(emitted.a5Failure,expected,scenario);
      assert.deepEqual(emitted.failureTiming,scenario==='passed'?undefined:{deadline:'before',gatewayTimer:'unknown'},scenario);
      assert.equal(emitted.criteria.A5,'not_passed');
      assert.ok(!JSON.stringify(emitted).includes('PRIVATE'));
      assert.deepEqual(calls.filter(c=>c.method==='agent.wait'),scenario==='submission'?[]:[{method:'agent.wait',label:'wait-reset',timeout:35000}]);
      assert.equal(calls.filter(c=>c.method==='agent').length,1);
      assert.equal(calls.filter(c=>c.method==='write').length,['write','passed'].includes(scenario)?1:0);
    } finally { await rm(root,{recursive:true,force:true}); }
  }
});
test('common timing snapshots the actual first failure, never later cleanup or deadline passage',async()=>{
  const qualification=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  const fail=qualification.slice(qualification.indexOf('function fail(e)'),qualification.indexOf('\nfunction signal('));
  const run=new Function('captureFailureTiming','a5Diagnostic','deadline','clock',`
    const failures=[]; let activePhase='deleted',gatewayTimerFired=clock.fired;
    ${fail}
    fail(Error('PRIVATE substantive failure'));
    clock.now=1000; gatewayTimerFired=true;
    fail(Error('PRIVATE later shutdown'));
    return {criteria:{A5:{status:'not_exercised'}},failures};`);
  for(const [now,deadline,fired,expected] of [
    [10,100,undefined,{deadline:'before',gatewayTimer:'unknown'}],
    [100,100,true,{deadline:'after',gatewayTimer:'fired'}],
    [101,100,undefined,{deadline:'after',gatewayTimer:'unknown'}],
    [NaN,100,undefined,{deadline:'unknown',gatewayTimer:'unknown'}],
  ]) {
    const clock={now,fired};
    const journey=run((d,f)=>captureFailureTiming(d,f,clock.now),{failed:()=>undefined},deadline,clock);
    assert.equal(journey.failures.length,1);
    assert.deepEqual(failureTimingForSummary(journey),expected);
    assert.equal(journey.failures[0].message,'PRIVATE substantive failure');
    assert.equal(a5FailureForSummary(journey),undefined,'timing covers failures outside an active A5 substep');
  }
});
test('only the existing gateway timer callback directly marks gateway timer fired',async()=>{
  const source=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  const timer=source.split('\n').find(line=>line.includes('const timer = setTimeout')&&line.includes('timedOut = true'));
  assert.ok(timer);
  for(const cliArgs of [['gateway','run'],['gateway','call','agent.wait']]) {
    let fire,stops=0;
    const read=new Function('setTimeout','stop','remaining','timeout','cliArgs',`
      let timedOut=false,gatewayTimerFired;
      ${timer}
      return ()=>({timedOut,gatewayTimerFired});`)((callback,ms)=>{fire=callback;assert.equal(ms,20);},()=>stops++,()=>20,30,cliArgs);
    assert.deepEqual(captureFailureTiming(100,read().gatewayTimerFired,101),{deadline:'after',gatewayTimer:'unknown'});
    fire();
    assert.equal(read().timedOut,true); assert.equal(stops,1);
    assert.deepEqual(captureFailureTiming(100,read().gatewayTimerFired,101),{deadline:'after',gatewayTimer:cliArgs[1]==='run'?'fired':'unknown'});
  }
});
test('common timing publication is first-failure-only and excludes arbitrary data and getters',()=>{
  const timing={deadline:'before',gatewayTimer:'unknown'};
  const first={failureTiming:{...timing,raw:'PRIVATE',toJSON(){throw Error('PRIVATE');}}};
  assert.deepEqual(failureTimingForSummary({failures:[first]}),timing);
  assert.equal(failureTimingForSummary({failures:[{},first]}),undefined);
  assert.equal(failureTimingForSummary({get failures(){throw Error('PRIVATE');}}),undefined);
  const poison={get deadline(){throw Error('PRIVATE');},gatewayTimer:'PRIVATE'};
  assert.deepEqual(failureTimingForSummary({failures:[{failureTiming:poison}]}),{deadline:'unknown',gatewayTimer:'unknown'});
  assert.deepEqual(captureFailureTiming(undefined,true,10),{deadline:'unknown',gatewayTimer:'fired'});
});
test('native inventory refuses API 34 without exact evidence routes',()=>{
  const prior=builds();prior.forEach(b=>{b.info.apiVersion=34;});
  assert.throws(()=>validateBuilds(prior,source),{code:'ERR_ASSERTION',actual:34,expected:36});
});
test('release needs all matching target receipts, exact archive pair and successful oracles',()=>{
  const r=result(), good=receipts(r);validateReceipts(good,r);
  assert.throws(()=>validateReceipts(good.slice(1),r));
  assert.throws(()=>validateReceipts([good[0],good[0],good[2]],r));
  const rotated=structuredClone(good);rotated.forEach((v,i)=>{v.target=targets[(i+1)%3];});assert.throws(()=>validateReceipts(rotated,r));
  for(const change of [x=>{x[0].target='linux-riscv64-gnu';},x=>{x[0].nativeSha256='f'.repeat(64);},x=>{x[1].packages[1].sha256='f'.repeat(64);},x=>{x[2].criteria.A3='not_exercised';},x=>{x[1].cleanup.groupsEmpty=false;},x=>{x[0].smoke.development='failed';}]) {const bad=structuredClone(good);change(bad);assert.throws(()=>validateReceipts(bad,r));}
});
