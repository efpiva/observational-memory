import assert from 'node:assert/strict';
import { test } from 'node:test';
import { targets, validateBuilds, validateReceipts, packageIdentities, criterionStatuses } from './native-contract.mjs';
import { createA5Diagnostic, a5FailureForSummary, resetRecallObservations } from './a5-diagnostic.mjs';
import { a7UninstallForSummary, blockedA6Location, blockedA7Location } from './platform-diagnostics.mjs';
import { mkdtemp, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { recalled } from '../tests/host/alpha/oracles.mjs';
import { captureA7UninstallEntry, captureFailureTiming, failureTimingForSummary, createResetSettlementTiming, resetSettlementTimingForSummary } from './fixture-timing.mjs';
const emptyCallTiming={foregroundCalls:[],foregroundCallsCoverage:'complete',resetStatusCalls:[],resetStatusCallsCoverage:'complete',
  activeCall:{commandClass:'unknown',elapsed:'unknown',outcome:'not_observed'},
  firstResetStatus:{observation:'not_observed',state:'unknown',availability:'unknown',liveCount:'unknown',pendingCount:'unknown'}};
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
  const idleSource=section(qualification,'async function idle(', '\nasync function turn(');
  const fail=section(qualification,'function fail(e)', '\nfunction signal(');
  const reset=section(qualification,"    a5Diagnostic.mark('reset_recall');", "    const resetSnapshot=");
  const finalize=qualification.split('\n').find(line=>line.includes('resetRecallObservations(receiptPath)'));
  assert.ok(finalize,'actual journey must finalize the independent receipt observation');
  const summary=section(verification,'  const a5Failure=a5FailureForSummary(journey);','  console.error(JSON.stringify(summary));');
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  const record={id:'root',text:'expected',derivation:{kind:'reflection',observationIds:[]}};
  const seedEvidence={snapshot:{memory:{records:[{record}]}},provenance:{root:{id:'root'},sources:[]}};
  const page={status:'ok',complete:true,traversalExhausted:true,rootId:'root',nodes:[{id:'root',kind:'record',status:'ok',record,parents:[],sources:[]}]};
  for(const scenario of ['submission','terminal','settlement','held','busy','input','result','refused','oracle','write','passed','cleanup']) {
    const root=await mkdtemp(path.join(tmpdir(),'om-a5-wiring-')),receiptPath=path.join(root,'receipts.jsonl');
    try {
      const actor=['settlement','refused','cleanup'].includes(scenario)?{status:'error',tool:'om_recall',error:'om_recall_refused'}:structuredClone(page);
      if(scenario==='oracle') actor.nodes[0].record.text='different provenance';
      const rows=()=>[...(scenario==='input'?[]:[{kind:'llm_input',event:{runId:'run',sessionId:'session'},context:{agentId:'main'}}]),...(scenario==='result'?[]:[{kind:'actor-result',phase:'reset',result:actor}])];
      await writeFile(receiptPath,rows().map(r=>JSON.stringify(r)+'\n').join(''));
      const calls=[];
      const rpc=async(method,params,label,timeout)=>{
        calls.push({method,label,timeout});
        if(scenario==='submission')throw Error('PRIVATE submission');
        if(method==='observational-memory.status') {
          if(['settlement','cleanup'].includes(scenario))throw Error('PRIVATE settlement');
          return {local:{service:{state:scenario==='held'?'held':'running',work:{availability:'last_observed',liveCount:['held','busy'].includes(scenario)?1:0,pendingCount:0}}}};
        }
        return method==='agent'?{runId:'run'}:{status:scenario==='terminal'?'error':'ok'};
      };
      const timing=createResetSettlementTiming(0);
      const resetSettlementTiming={...timing,mark:field=>timing.mark(field,{preparationElapsed:59000,a4Elapsed:180000,resetTerminalElapsed:210000}[field])};
      for(const field of ['preparationElapsed','a4Elapsed']) {
        const line=qualification.split('\n').find(line=>line.includes(`resetSettlementTiming.mark('${field}')`));
        assert.ok(line); new Function('resetSettlementTiming',line)(resetSettlementTiming);
      }
      const evidenceWrite=async()=>{calls.push({method:'write'});if(scenario==='write')throw Error('PRIVATE write');};
      const run=new AsyncFunction('assert','rpc','setTimeout','rows','randomUUID','a5Diagnostic','recalled','writeFile','path','root','receiptPath','seedEvidence','resetRecallObservations','captureFailureTiming','resetSettlementTiming',
        `let activePhase,gatewayTimerFired,a6Location=null; const deadline=200; const failures=[]; const criteria={A5:{status:'not_exercised'},A6:{status:'not_exercised'}}; const key='key',rootId='root'; const cleanup={childrenClosed:true,groupsEmpty:${scenario!=='cleanup'},serverClosed:true};\n${fail}\n${idleSource}\n${turn}\ntry {\n${reset}\n} catch(e) {fail(e);} finally {\nresetSettlementTiming.mark('resetTerminalElapsed'); resetSettlementTiming.statusCompleted();\n${finalize}\n}\nreturn {criteria,failures};`);
      const journey=await run(assert,rpc,callback=>{callback();},rows,()=> 'nonce',createA5Diagnostic(),recalled,evidenceWrite,path,root,receiptPath,seedEvidence,resetRecallObservations,(d,f)=>captureFailureTiming(d,f,100),resetSettlementTiming);
      let emitted;
      await new AsyncFunction('a5FailureForSummary','blockedA6Location','blockedA7Location','failureTimingForSummary','resetSettlementTimingForSummary','a7UninstallForSummary','journey','target','result','packageIdentities','criterionStatuses','writeFile','path','out',summary)(a5FailureForSummary,blockedA6Location,blockedA7Location,failureTimingForSummary,resetSettlementTimingForSummary,a7UninstallForSummary,journey,targets[0],result(),packageIdentities,criterionStatuses,async(_file,text)=>{emitted=JSON.parse(text);},path,root);
      const boundary={submission:'actor_submission',terminal:'actor_terminal',settlement:'background_settlement',held:'background_settlement',busy:'background_settlement',input:'input_receipt_lookup',result:'actor_result_lookup',refused:'exact_oracle',oracle:'exact_oracle',write:'post_oracle_write',cleanup:'background_settlement'}[scenario];
      const observations=scenario==='cleanup'?{resultPresence:'indeterminate',flatRefusal:'indeterminate'}:scenario==='result'?{resultPresence:'absent',flatRefusal:'indeterminate'}:{resultPresence:'present',flatRefusal:['settlement','refused'].includes(scenario)?'yes':'no'};
      const expected=boundary?{substep:'reset_recall',outcome:scenario==='refused'?'om_recall_refused':'failed',boundary,observations,...(scenario==='write'?{oraclePassed:true}:{})}:undefined;
      if(scenario==='refused') expected.predicate='status_ok';
      if(scenario==='oracle') expected.predicate='record_exact';
      assert.deepEqual(emitted.a5Failure,expected,scenario);
      const settlementFailure=['settlement','held','busy','cleanup'].includes(scenario);
      assert.deepEqual(emitted.resetSettlementTiming,settlementFailure?{
        preparationElapsed:'<60',a4Elapsed:'180–209',resetTerminalElapsed:'210–239',
        statusStarted:scenario==='busy'?12:1,statusCompleted:['settlement','cleanup'].includes(scenario)?0:scenario==='busy'?12:1,
        ...emptyCallTiming,
        ...(['held','busy'].includes(scenario)?{firstResetStatus:{observation:'observed',state:scenario==='held'?'held':'running',availability:'last_observed',liveCount:'one',pendingCount:'zero'}}:{}),
      }:undefined,scenario);
      assert.equal(calls.filter(c=>c.method==='observational-memory.status').length,['submission','terminal'].includes(scenario)?0:scenario==='busy'?12:1,scenario);
      assert.equal(emitted.a6Location,undefined,'reset recall is before A6');
      assert.equal(emitted.a7Location,null,'reset recall is before A7');
      assert.deepEqual(emitted.failureTiming,scenario==='passed'?undefined:{deadline:'before',gatewayTimer:'unknown'},scenario);
      assert.equal(emitted.criteria.A5,'not_passed');
      assert.ok(!JSON.stringify(emitted).includes('PRIVATE'));
      assert.deepEqual(calls.filter(c=>c.method==='agent.wait'),scenario==='submission'?[]:[{method:'agent.wait',label:'wait-reset',timeout:35000}]);
      assert.equal(calls.filter(c=>c.method==='agent').length,1);
      assert.equal(calls.filter(c=>c.method==='write').length,['write','passed'].includes(scenario)?1:0);
    } finally { await rm(root,{recursive:true,force:true}); }
  }
});
test('A6 publication accepts only first-failure fixed locations after A5 and before A6 confirmation',()=>{
  const journey=location=>({criteria:{A5:{status:criterionStatuses.A5},A6:{status:'not_exercised'}},failures:[{a6Location:location}]});
  const locations=['pre_audit_rpc','compact_rpc','post_audit_rpc','gateway_stop','write_fallback_evidence','native_fallback_oracle','raw_history_preservation_oracle','no_om_provider_assertion'];
  for(const location of locations) assert.equal(blockedA6Location(journey(location)),location);
  const poison={toString(){throw Error('PRIVATE');},toJSON(){throw Error('PRIVATE');}};
  for(const location of [undefined,null,'PRIVATE','compact_rpc PRIVATE',poison,{},['compact_rpc']]) assert.equal(blockedA6Location(journey(location)),null);
  for(const value of [undefined,{},
    {...journey('compact_rpc'),criteria:{A5:{status:'not_exercised'},A6:{status:'not_exercised'}}},
    {...journey('compact_rpc'),criteria:{A5:{status:'passed'},A6:{status:criterionStatuses.A6}}},
    {...journey('compact_rpc'),criteria:{A5:{status:'passed'}}},
    {...journey('compact_rpc'),failures:[{}, {a6Location:'compact_rpc'}],diagnostics:{a6Location:'compact_rpc'}},
    {...journey('compact_rpc'),failures:[Object.create({a6Location:'compact_rpc'})]},
    {...journey('compact_rpc'),failures:[{get a6Location(){throw Error('PRIVATE');}}]},
    {get criteria(){throw Error('PRIVATE');}},
    {...journey('compact_rpc'),get failures(){throw Error('PRIVATE');}},
  ]) assert.equal(blockedA6Location(value),null);
  const safe=journey('compact_rpc');
  Object.assign(safe.failures[0],{message:poison,command:poison,receipt:poison,timestamp:poison,statePath:poison,toJSON:poison.toJSON});
  assert.equal(JSON.stringify({a6Location:blockedA6Location(safe)}),'{"a6Location":"compact_rpc"}');
});
test('actual A6 fragment snapshots first entry, clears setup gaps and wires only blocked public diagnostics',async()=>{
  const qualification=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  const verification=await readFile(new URL('./verify-platform.mjs',import.meta.url),'utf8');
  const section=(text,start,end)=>{const a=text.indexOf(start),b=text.indexOf(end,a);assert.ok(a>=0&&b>a);return text.slice(a,b);};
  const fail=section(qualification,'function fail(e)','\nfunction signal(');
  const fragment=section(qualification,"    activePhase='fallback';",'\n  }\n} catch(e)');
  const summary=section(verification,'  const a5Failure=a5FailureForSummary(journey);','  console.error(JSON.stringify(summary));');
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  // Fixed failures exercise the actual statements, including setup between marked operations.
  for(const scenario of ['pre_audit_rpc','compact_rpc','post_audit_rpc','gateway_stop','write_fallback_evidence','native_fallback_oracle','raw_history_preservation_oracle','no_om_provider_assertion','before','between','evidence_setup','earlier','after','a7_write','passed']) {
    const calls=[];
    const enter=location=>{calls.push(location);if(scenario===location||scenario==='earlier'&&location==='compact_rpc')throw Error('PRIVATE');};
    let outputs=0;
    const gateway={output(){outputs++;if(scenario==='before'||scenario==='evidence_setup'&&outputs===2)throw Error('PRIVATE');return '';}};
    const provider={get requests(){if(scenario==='between')throw Error('PRIVATE');return [{phase:'fallback',body:{model:scenario==='no_om_provider_assertion'?'synthetic-http':'native'}}];}};
    const rpc=async(method,params,label)=>{enter({'fallback-before':'pre_audit_rpc',fallback:'compact_rpc','fallback-after':'post_audit_rpc'}[label]);return {};};
    const config={get plugins(){if(scenario==='after')throw Error('PRIVATE');return {slots:{},entries:{'observational-memory':{enabled:true}}};}};
    const write=async file=>{if(file.endsWith('fallback-evidence.json'))enter('write_fallback_evidence');else if(scenario==='a7_write')throw Error('PRIVATE');};
    const run=new AsyncFunction('assert','rpc','gateway','provider','stop','writeFile','path','nativeFallback','preserved','config','cli','stat','a5Diagnostic','scenario','captureFailureTiming','resetSettlementTiming','captureA7UninstallEntry',`
      const deadline=200; let activePhase,gatewayTimerFired,a6Location=null,a7Location=null,a7Uninstall;
      const failures=[],criteria={A5:{status:'passed'},A6:{status:'not_exercised'},A7:{status:'not_exercised'}};
      const root='/PRIVATE',key='PRIVATE',env={OPENCLAW_CONFIG_PATH:'/PRIVATE/config'};
      ${fail}
      if(scenario==='earlier')fail(Error('PRIVATE earlier'));
      try {${fragment}} catch(e) {fail(e);}
      a6Location='gateway_stop'; gatewayTimerFired=true; // Later state must not relabel the first failure.
      fail(Error('PRIVATE later'));
      return {criteria,failures,diagnostics:{a7Location}};
    `);
    const journey=await run(assert,rpc,gateway,provider,async()=>enter('gateway_stop'),write,path,()=>{enter('native_fallback_oracle');return {};},()=>{enter('raw_history_preservation_oracle');return {};},config,async()=>{},async()=>({isFile:()=>true}),createA5Diagnostic(),scenario,(d,f)=>captureFailureTiming(d,f,100),createResetSettlementTiming(0),captureA7UninstallEntry);
    let emitted;
    await new AsyncFunction('a5FailureForSummary','blockedA6Location','blockedA7Location','failureTimingForSummary','resetSettlementTimingForSummary','a7UninstallForSummary','journey','target','result','packageIdentities','criterionStatuses','writeFile','path','out',summary)(a5FailureForSummary,blockedA6Location,blockedA7Location,failureTimingForSummary,resetSettlementTimingForSummary,a7UninstallForSummary,journey,targets[0],result(),packageIdentities,criterionStatuses,async(_file,text)=>{emitted=JSON.parse(text);},path,'/PRIVATE');
    assert.deepEqual(emitted.failureTiming,{deadline:'before',gatewayTimer:scenario==='passed'?'fired':'unknown'},scenario);
    const expected=['before','between','evidence_setup','earlier','after','a7_write','passed'].includes(scenario)?null:scenario;
    assert.equal(emitted.a6Location,expected??undefined,scenario);
    assert.equal(journey.failures.length,1,scenario);
    assert.equal(journey.failures[0].a6Location,expected??undefined,scenario);
    assert.equal(emitted.a5Failure,undefined);
    assert.equal(emitted.resetSettlementTiming,undefined);
    assert.equal(emitted.a7Location,scenario==='a7_write'?'write_disabled_config':null,'A7 reporting is unchanged, with no A7 marker on A6 failures or adjacent setup');
    assert.equal(journey.diagnostics.a7Location,scenario==='passed'?'archive_regular_file':scenario==='a7_write'?'write_disabled_config':null,scenario);
    assert.equal(emitted.criteria.A5,criterionStatuses.A5);
    assert.equal(emitted.criteria.A6,['passed','after','a7_write'].includes(scenario)?criterionStatuses.A6:'not_passed');
    assert.ok(!JSON.stringify(emitted).includes('PRIVATE'),scenario);
    assert.deepEqual(calls.slice(0,3),scenario==='before'?[]:scenario==='pre_audit_rpc'?['pre_audit_rpc']:scenario==='compact_rpc'||scenario==='earlier'?['pre_audit_rpc','compact_rpc']:['pre_audit_rpc','compact_rpc','post_audit_rpc']);
  }
  const passedOutput=section(verification,"  await writeFile(path.join(out,`acceptance-${target}.json`)",'\n} catch {');
  assert.ok(!passedOutput.includes('a6Location'),'successful receipts and summaries are unchanged');
  assert.ok(!passedOutput.includes('resetSettlementTiming'),'successful receipts and summaries are unchanged');
});
test('common timing snapshots the actual first failure, never later cleanup or deadline passage',async()=>{
  const qualification=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  const fail=qualification.slice(qualification.indexOf('function fail(e)'),qualification.indexOf('\nfunction signal('));
  const run=new Function('captureFailureTiming','a5Diagnostic','deadline','clock','resetSettlementTiming',`
    const failures=[],criteria={A5:{status:'not_exercised'},A6:{status:'not_exercised'}}; let activePhase='deleted',a6Location=null,gatewayTimerFired=clock.fired;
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
    const journey=run((d,f)=>captureFailureTiming(d,f,clock.now),{failed:()=>undefined},deadline,clock,createResetSettlementTiming(0));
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
    const read=new Function('setTimeout','stop','commandDeadline','Date','cliArgs',`
      let timedOut=false,gatewayTimerFired,observation;
      ${timer}
      return ()=>({timedOut,gatewayTimerFired});`)((callback,ms)=>{fire=callback;assert.equal(ms,20);},()=>stops++,100,{now:()=>80},cliArgs);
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
test('reset settlement timing uses monotonic coarse ranges and unknown unreached boundaries',async()=>{
  const failure={substep:'reset_recall',boundary:'background_settlement'};
  const unknown={preparationElapsed:'unknown',a4Elapsed:'unknown',resetTerminalElapsed:'unknown',statusStarted:'unknown',statusCompleted:'unknown',...emptyCallTiming};
  const origin=987654;
  assert.deepEqual(createResetSettlementTiming(origin).failed(failure),unknown);
  for(const [elapsed,expected] of [[0,'<60'],[59999,'<60'],[60000,'60–119'],[119999,'60–119'],[120000,'120–179'],[179999,'120–179'],[180000,'180–209'],[209999,'180–209'],[210000,'210–239'],[239999,'210–239'],[240000,'240+'],[900000,'240+'],[-1,'unknown'],[NaN,'unknown']]) {
    const timing=createResetSettlementTiming(origin);
    timing.mark('preparationElapsed',origin+elapsed);
    assert.deepEqual(timing.failed(failure),{...unknown,preparationElapsed:expected});
  }
  const timing=createResetSettlementTiming(origin);
  assert.throws(()=>timing.mark('PRIVATE'));
  for(let n=0;n<20;n++){timing.statusStarted();timing.statusCompleted();}
  assert.deepEqual(timing.failed(failure),{...unknown,statusStarted:12,statusCompleted:12,firstResetStatus:{...emptyCallTiming.firstResetStatus,observation:'observed'}});
  const first=timing.failed(failure);
  timing.mark('a4Elapsed',origin+240000);
  assert.equal(first.a4Elapsed,'unknown','a first-failure snapshot cannot acquire later cleanup observations');
  assert.equal(timing.failed(failure),first,'later observations cannot replace a latched matching snapshot');
  const source=await readFile(new URL('./qualify-alpha.mjs',import.meta.url),'utf8');
  assert.ok(source.includes('const resetSettlementTiming = createResetSettlementTiming();\nconst deadline = Date.now() + 240000;'));
  assert.equal(source.match(/createResetSettlementTiming\(\)/g)?.length,1,'origin is shared with the single unchanged journey budget');
  assert.ok(source.indexOf("mark('preparationElapsed')")<source.indexOf("if(args[4]!=='--prepare-only')"));
  assert.ok(source.indexOf("criteria.A4={status:")<source.indexOf("mark('a4Elapsed')"));
  assert.ok(source.indexOf("mark('a4Elapsed')")<source.indexOf("a5Diagnostic.mark('restart')"));
  const idle=source.slice(source.indexOf('async function idle('),source.indexOf('\nasync function turn('));
  const otherTiming=createResetSettlementTiming(0);
  let calls=0;
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  await new AsyncFunction('assert','rpc','resetSettlementTiming',`const activePhase='restart'; ${idle}; await idle('key');`)(assert,async()=>{calls++;return {local:{service:{work:{availability:'last_observed',liveCount:0,pendingCount:0}}}};},otherTiming);
  assert.equal(calls,1);
  assert.deepEqual(otherTiming.failed(failure),unknown,'non-reset lookups never populate reset counters');
});
test('reset settlement publication is matching-first-failure-only and allowlists every scalar',()=>{
  const a5Failure={substep:'reset_recall',boundary:'background_settlement',outcome:'failed'};
  const snapshot={preparationElapsed:'<60',a4Elapsed:'180–209',resetTerminalElapsed:'210–239',statusStarted:2,statusCompleted:1,...emptyCallTiming};
  const journey=value=>({criteria:{A5:{status:'not_exercised'}},failures:[{a5Failure,resetSettlementTiming:value}]});
  const poison={toJSON(){throw Error('PRIVATE');},toString(){throw Error('PRIVATE');}};
  assert.deepEqual(resetSettlementTimingForSummary(journey({...snapshot,raw:poison,timestamp:poison,receipt:poison,toJSON:poison.toJSON})),snapshot);
  for(const field of ['preparationElapsed','a4Elapsed','resetTerminalElapsed','statusStarted','statusCompleted']) {
    for(const value of ['PRIVATE',poison,-1,13,1.5,null,undefined]) {
      const input={...snapshot,[field]:value};
      const sanitized=resetSettlementTimingForSummary(journey(input));
      assert.equal(sanitized[field],'unknown');
      assert.ok(!JSON.stringify(sanitized).includes('PRIVATE'));
    }
    const input={...snapshot};Object.defineProperty(input,field,{get(){throw Error('PRIVATE');}});
    assert.equal(resetSettlementTimingForSummary(journey(input))[field],'unknown');
  }
  assert.equal(resetSettlementTimingForSummary(journey({...snapshot,statusCompleted:3})).statusCompleted,'unknown');
  for(const value of [undefined,{}, {get failures(){throw Error('PRIVATE');}},
    {...journey(snapshot),criteria:{A5:{status:'passed'}}},
    {...journey(snapshot),failures:[{},...journey(snapshot).failures]},
    {...journey(snapshot),failures:[{a5Failure:{...a5Failure,boundary:'actor_terminal'},resetSettlementTiming:snapshot}]},
    {...journey(snapshot),failures:[{a5Failure:{...a5Failure,substep:'deleted_recall'},resetSettlementTiming:snapshot}]},
    {...journey(snapshot),failures:[{get a5Failure(){throw Error('PRIVATE');},resetSettlementTiming:snapshot}]},
    {...journey(snapshot),failures:[Object.create(journey(snapshot).failures[0])]},
    journey(undefined),journey(null)]) assert.equal(resetSettlementTimingForSummary(value),undefined);
  const timing=createResetSettlementTiming(0);
  for(const failure of [undefined,{...a5Failure,boundary:'actor_terminal'},{...a5Failure,substep:'deleted_recall'}]) assert.equal(timing.failed(failure),undefined);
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
