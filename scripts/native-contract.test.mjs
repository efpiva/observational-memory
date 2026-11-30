import assert from 'node:assert/strict';
import { test } from 'node:test';
import { targets, validateBuilds, validateReceipts, packageIdentities, criterionStatuses } from './native-contract.mjs';
import { createA5Diagnostic, a5FailureForSummary } from './a5-diagnostic.mjs';
import { recalled } from '../tests/host/alpha/oracles.mjs';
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
