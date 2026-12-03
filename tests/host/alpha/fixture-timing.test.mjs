import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EventEmitter } from 'node:events';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { captureFailureTiming, createResetSettlementTiming, resetSettlementTimingForSummary, failureTimingForSummary } from '../../../scripts/fixture-timing.mjs';
import { createA5Diagnostic, a5FailureForSummary } from '../../../scripts/a5-diagnostic.mjs';
import { a7UninstallForSummary, blockedA6Location, blockedA7Location } from '../../../scripts/platform-diagnostics.mjs';
import { criterionStatuses, packageIdentities, targets } from '../../../scripts/native-contract.mjs';

const matching = {substep:'reset_recall', boundary:'background_settlement'};
const journey = snapshot => ({criteria:{A5:{status:'not_exercised'}}, failures:[{a5Failure:matching, resetSettlementTiming:snapshot}]});
const status = (state='running', availability='last_observed', liveCount=1, pendingCount=2) => ({local:{service:{state,work:{availability,liveCount,pendingCount}}}});
const section = (text,start,end) => {const a=text.indexOf(start),b=text.indexOf(end,a);assert.ok(a>=0&&b>a);return text.slice(a,b);};

test('foreground command classes use only fixed structural command/method checks, never labels or params', () => {
  const timing=createResetSettlementTiming(0);
  const commands=[
    [['plugins','install','PRIVATE'], 'install'], [['config','validate'], 'config'],
    ...Object.entries({agent:'turn_submission','agent.wait':'agent_wait','observational-memory.status':'status','sessions.compact':'compact','omAlpha.audit':'audit','sessions.reset':'reset','sessions.delete':'delete'}).map(([m,c])=>[['gateway','call',m,'--params','PRIVATE'],c]),
    [['plugins','uninstall','PRIVATE'], 'uninstall'],
    ...[['gateway','run'],['gateway','call','toString'],['foreign','call','agent'],['gateway','call','agent PRIVATE'],['PRIVATE'],[],null,Object.create(['gateway','call','agent']),['gateway','call',{toString(){throw Error('PRIVATE');}}]].map(a=>[a,'unknown']),
  ];
  for(const [args] of commands) timing.callStarted(args,false,0)('completed',5000);
  const snapshot=timing.failed(matching,9000);
  assert.deepEqual(snapshot.foregroundCalls.map(r=>r.commandClass),commands.map(([,c])=>c));
  assert.ok(snapshot.foregroundCalls.every(r=>r.elapsed==='5–14'&&r.outcome==='completed'));
  assert.ok(!JSON.stringify(snapshot).includes('PRIVATE'));
});

test('call durations are monotonic coarse ranges; failure freezes a pending active call independently of later settlement', () => {
  const timing=createResetSettlementTiming(0);
  for(const ms of [0,1000,5000,15000,30000,60000,120000,-1,NaN]) {
    timing.callStarted(['config','validate'],false,100)('failed',100+ms);
    // Checked below in insertion order, without recording exact clocks.
  }
  timing.mark('resetTerminalElapsed',220000);
  timing.statusStarted(); timing.statusCompleted(status());
  timing.statusStarted();
  const finish=timing.callStarted(['gateway','call','observational-memory.status'],true,221000);
  const snapshot=timing.failed(matching,239000);
  assert.deepEqual(snapshot.foregroundCalls.map(r=>r.elapsed),['<1','1–4','5–14','15–29','30–59','60–119','120+','unknown','unknown']);
  assert.ok(snapshot.foregroundCalls.every(r=>r.outcome==='failed'));
  assert.deepEqual(snapshot.activeCall,{commandClass:'status',elapsed:'15–29',outcome:'pending'});
  assert.equal(snapshot.statusStarted,2); assert.equal(snapshot.statusCompleted,1);
  assert.equal(snapshot.resetTerminalElapsed,'210–239');
  const copy=JSON.stringify(snapshot);
  finish('completed',300000); timing.statusCompleted(status('held')); timing.mark('resetTerminalElapsed',300000);
  assert.equal(JSON.stringify(timing.failed(matching,310000)),copy);
  assert.ok(Object.isFrozen(snapshot.firstResetStatus)&&Object.isFrozen(snapshot.resetStatusCalls[0]));
  assert.deepEqual(resetSettlementTimingForSummary(journey(snapshot)),snapshot);
});

test('bounded ordinary rows cannot crowd out reset-status attempts or omitted active calls', () => {
  const timing=createResetSettlementTiming(0);
  for(let i=0;i<80;i++)timing.callStarted(['config','validate'],false,0)('completed',1000);
  for(let i=0;i<12;i++)timing.callStarted(['gateway','call','observational-memory.status'],true,0)('completed',5000);
  timing.callStarted(['gateway','call','observational-memory.status'],true,1000);
  const snapshot=timing.failed(matching,3000);
  assert.equal(snapshot.foregroundCalls.length,48); assert.equal(snapshot.foregroundCallsCoverage,'omitted');
  assert.equal(snapshot.resetStatusCalls.length,12); assert.equal(snapshot.resetStatusCallsCoverage,'omitted');
  assert.deepEqual(snapshot.activeCall,{commandClass:'status',elapsed:'1–4',outcome:'pending'});
  const exported=resetSettlementTimingForSummary(journey({...snapshot,foregroundCalls:Array(60).fill(snapshot.foregroundCalls[0]),foregroundCallsCoverage:'complete'}));
  assert.equal(exported.foregroundCalls.length,48); assert.equal(exported.foregroundCallsCoverage,'omitted');
});

test('first parsed status uses own enum fields and safe count categories, never coerces unavailable or malformed to zero', () => {
  for(const [response,expected] of [
    [status(), {state:'running',availability:'last_observed',liveCount:'one',pendingCount:'many'}],
    [status('not-started','last_observed',0,0),{state:'not-started',availability:'last_observed',liveCount:'zero',pendingCount:'zero'}],
    [status('stopped','unavailable',0,0),{state:'stopped',availability:'unavailable',liveCount:'unknown',pendingCount:'unknown'}],
    [status('held','last_observed',-1,'0'),{state:'held',availability:'last_observed',liveCount:'unknown',pendingCount:'unknown'}],
    [status('PRIVATE','PRIVATE',0,0),{state:'unknown',availability:'unknown',liveCount:'unknown',pendingCount:'unknown'}],
    [status('running','last_observed',NaN,Number.MAX_SAFE_INTEGER+1),{state:'running',availability:'last_observed',liveCount:'unknown',pendingCount:'unknown'}],
    ...[undefined,null,[],{},Object.create(status()),{get local(){throw Error('PRIVATE');}}].map(response=>[response,{state:'unknown',availability:'unknown',liveCount:'unknown',pendingCount:'unknown'}]),
  ]) {
    const timing=createResetSettlementTiming(0); timing.statusStarted(); timing.statusCompleted(response);
    timing.statusCompleted(status());
    assert.deepEqual(timing.failed(matching,0).firstResetStatus,{observation:'observed',...expected});
  }
  const timing=createResetSettlementTiming(0);
  assert.deepEqual(timing.failed(matching,0).firstResetStatus,{observation:'not_observed',state:'unknown',availability:'unknown',liveCount:'unknown',pendingCount:'unknown'});
});

test('public summary re-sanitizes only the matching first-failure snapshot and rejects foreign fields/accessors', () => {
  const poison={toJSON(){throw Error('PRIVATE');},toString(){throw Error('PRIVATE');}};
  const bad={commandClass:poison,elapsed:'PRIVATE',outcome:'PRIVATE',path:poison};
  const snapshot={foregroundCalls:[bad,Object.create({commandClass:'reset'})],foregroundCallsCoverage:'PRIVATE',resetStatusCalls:[],resetStatusCallsCoverage:'complete',activeCall:bad,firstResetStatus:{observation:'observed',state:'running',availability:'unavailable',liveCount:'zero',pendingCount:'zero',raw:poison},extra:poison};
  Object.defineProperty(bad,'elapsed',{get(){throw Error('PRIVATE');}});
  const exported=resetSettlementTimingForSummary(journey(snapshot));
  assert.deepEqual(exported.foregroundCalls[0],{commandClass:'unknown',elapsed:'unknown',outcome:'unknown'});
  assert.deepEqual(exported.foregroundCalls[1],exported.foregroundCalls[0]);
  assert.equal(exported.foregroundCallsCoverage,'unknown');
  assert.equal(exported.firstResetStatus.liveCount,'unknown');
  assert.ok(!JSON.stringify(exported).includes('PRIVATE'));
  for(const input of [undefined,{},journey(undefined),journey(null),{...journey(snapshot),criteria:{A5:{status:'passed'}}},
    {...journey(snapshot),failures:[{},...journey(snapshot).failures]},
    {...journey(snapshot),failures:[{a5Failure:{...matching,boundary:'exact_oracle'},resetSettlementTiming:snapshot}]},
    {get failures(){throw Error('PRIVATE');}},Object.create(journey(snapshot)),
  ])assert.equal(resetSettlementTimingForSummary(input),undefined);
});

test('real CLI/RPC/idle and public-summary boundaries preserve pending/failed/parsed distinctions with no added calls or timers', async () => {
  const source=await readFile(new URL('../../../scripts/qualify-alpha.mjs',import.meta.url),'utf8');
  const verification=await readFile(new URL('../../../scripts/verify-platform.mjs',import.meta.url),'utf8');
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  const code=[section(source,'function fail(e)','\nfunction signal('),section(source,'function command(','\nfunction waitReceipt('),section(source,'async function idle(','\nasync function turn(')].join('\n');
  for(const scenario of ['pending','failed','parse','malformed']) {
    const calls=[],timers=[]; let firstResponse=status(),onPending;
    const spawn=(_executable,args)=>{
      calls.push(args.slice(1));
      const child=Object.assign(new EventEmitter(),{stdout:new EventEmitter(),stderr:new EventEmitter()});
      queueMicrotask(()=>{
        child.emit('spawn');
        if(calls.length===1)child.stdout.emit('data',JSON.stringify(firstResponse));
        else if(scenario==='pending')onPending();
        else child.stdout.emit('data',scenario==='parse'?'PRIVATE invalid JSON':JSON.stringify(scenario==='malformed'?{}:status()));
        child.emit('close',calls.length===2&&scenario==='failed'?1:0,null);
      });
      return child;
    };
    const run=new AsyncFunction('assert','spawn','process','setTimeout','clearTimeout','writeFile','path','sha','captureFailureTiming','a5Diagnostic','resetSettlementTiming','pending',`
      const hostRoot='/PRIVATE/host',root='/PRIVATE/root',env={},commands=[],children=new Set(),groups=new Set(),cleanup={forced:false},failures=[];
      const deadline=Date.now()+240000,criteria={A5:{status:'not_exercised'},A6:{status:'not_exercised'},A7:{status:'not_exercised'}};
      let activePhase='reset',gatewayTimerFired,a6Location=null,a7Location=null,a7Uninstall;
      const signal=()=>{};
      ${code}
      pending(()=>fail(Error('PRIVATE early failure')));
      try {await idle('PRIVATE key');} catch(e) {fail(e);}
      return {criteria,failures};
    `);
    const diagnostic=createA5Diagnostic(); diagnostic.mark('reset_recall'); diagnostic.resetRecallBoundary('background_settlement');
    const result=await run(assert,spawn,{execPath:'/PRIVATE/node'},(callback,ms)=>{timers.push(ms);if(ms===250)queueMicrotask(callback);return {};},()=>{},async()=>{},path,()=> 'PRIVATE_HASH',captureFailureTiming,diagnostic,createResetSettlementTiming(),fn=>{onPending=fn;});
    const snapshot=result.failures[0].resetSettlementTiming;
    assert.equal(calls.length,2,'only the two existing status calls');
    assert.deepEqual(calls.map(c=>c.slice(0,3)),Array(2).fill(['gateway','call','observational-memory.status']));
    assert.equal(timers.length,3,'only existing command timers and idle wait');
    assert.equal(timers[1],250);
    assert.ok([timers[0],timers[2]].every(ms=>ms>32000&&ms<=33000));
    assert.equal(snapshot.statusStarted,2); assert.equal(snapshot.statusCompleted,scenario==='malformed'?2:1);
    assert.equal(snapshot.resetStatusCalls[1].outcome,scenario==='pending'?'pending':scenario==='failed'?'failed':'completed');
    assert.equal(snapshot.activeCall.outcome,scenario==='pending'?'pending':'not_observed');
    assert.deepEqual(snapshot.firstResetStatus,{observation:'observed',state:'running',availability:'last_observed',liveCount:'one',pendingCount:'many'});
    firstResponse.local.service.state='PRIVATE';
    const summary=section(verification,'  const a5Failure=a5FailureForSummary(journey);','  console.error(JSON.stringify(summary));');
    let emitted;
    const packed={packages:[{name:'core',version:'0.1.0-alpha.3',sha256:'d'.repeat(64)},{name:'adapter',version:'0.1.0-alpha.3',sha256:'e'.repeat(64)}],targets:{[targets[0]]:{sha256:'a'.repeat(64)}}};
    await new AsyncFunction('a5FailureForSummary','blockedA6Location','blockedA7Location','failureTimingForSummary','resetSettlementTimingForSummary','a7UninstallForSummary','journey','target','result','packageIdentities','criterionStatuses','writeFile','path','out',summary)(a5FailureForSummary,blockedA6Location,blockedA7Location,failureTimingForSummary,resetSettlementTimingForSummary,a7UninstallForSummary,result,targets[0],packed,packageIdentities,criterionStatuses,async(_file,text)=>{emitted=JSON.parse(text);},path,'/PRIVATE/out');
    assert.deepEqual(emitted.resetSettlementTiming,snapshot);
    assert.ok(!JSON.stringify(emitted).includes('PRIVATE'));
  }
  const start=section(source,'async function start()','\nasync function idle(');
  assert.ok(!start.includes('cli('),'Gateway lifetime bypasses foreground CLI timing');
  const success=section(verification,'  validateReceipt(receipt,result,target);','\n} catch {');
  assert.ok(!success.includes('resetSettlementTiming'),'success publication stays unchanged');
});
