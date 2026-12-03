import assert from 'node:assert/strict';
import { test } from 'node:test';
import { criterionStatuses } from '../../../scripts/native-contract.mjs';
import { a7UninstallForSummary, blockedA6Location, blockedA7Location } from '../../../scripts/platform-diagnostics.mjs';
import { captureA7UninstallEntry, captureFailureTiming, createResetSettlementTiming, failureTimingForSummary, resetSettlementTimingForSummary } from '../../../scripts/fixture-timing.mjs';
import { createA5Diagnostic, a5FailureForSummary } from '../../../scripts/a5-diagnostic.mjs';
import { packageIdentities, targets } from '../../../scripts/native-contract.mjs';
import { EventEmitter } from 'node:events';
import { readFile } from 'node:fs/promises';
import path from 'node:path';

const unknown={entryDeadline:'unknown',entryElapsed:'unknown',spawnAdmission:'unknown',spawnReturn:'unknown',osSpawn:'unknown',processError:'unknown',commandTimer:'unknown',close:'unknown',closeOutcome:'unknown'};
const locations=['write_disabled_config','validate_disabled_config','uninstall','archive_regular_file'];
const entered=location=>({criteria:{A6:{status:criterionStatuses.A6},A7:{status:'not_exercised'}},diagnostics:{a7Location:location}});

test('blocked A7 exports only the four fixed locations after A6 passed',()=>{
  for(const location of locations) {
    const journey=entered(location);
    Object.assign(journey,{failures:[{message:'arbitrary failure details'}],commands:[{label:'arbitrary command',args:['arbitrary argument'],output:'arbitrary output',timedOut:true}],root:'arbitrary root',at:123});
    journey.diagnostics.extra='arbitrary diagnostics';
    assert.deepEqual({a7Location:blockedA7Location(journey)},{a7Location:location});
    // Missing command rows establish neither a different location nor an outcome.
    delete journey.commands;
    assert.equal(blockedA7Location(journey),location);
  }
});

test('blocked A7 rejects invalid and spoofed location values without copying content',()=>{
  const invalid=[undefined,null,false,7,{},[],['uninstall'],{toString:()=> 'uninstall'},new String('uninstall'),'','UNINSTALL','uninstall\n','prefix uninstall','uninstall:timeout','timeout','write_disabled_config arbitrary details'];
  for(const value of invalid) assert.equal(blockedA7Location(entered(value)),null);
  for(const location of locations) {
    const journey=entered(undefined);
    journey.failures=[{message:location}];
    journey.commands=[{label:location,timedOut:true}];
    journey.diagnostics.policy=location;
    assert.equal(blockedA7Location(journey),null);
  }
});

test('blocked A7 hides stale or spoofed locations before A7 entry and after completion',()=>{
  assert.equal(blockedA7Location(),null);
  assert.equal(blockedA7Location({}),null);
  for(const location of locations) {
    const notEntered=entered(undefined);
    assert.equal(blockedA7Location(notEntered),null);
    for(const status of [undefined,null,'not_exercised','not_passed','passed',criterionStatuses.A6+' arbitrary details']) {
      const journey=entered(location);journey.criteria.A6.status=status;
      assert.equal(blockedA7Location(journey),null);
    }
    for(const status of [undefined,null,criterionStatuses.A7,'not_passed','arbitrary status']) {
      const journey=entered(location);journey.criteria.A7.status=status;
      assert.equal(blockedA7Location(journey),null);
    }
    const noA6=entered(location);delete noA6.criteria.A6;
    const noA7=entered(location);delete noA7.criteria.A7;
    assert.equal(blockedA7Location(noA6),null);
    assert.equal(blockedA7Location(noA7),null);
  }
});

test('uninstall entry reuses the shared 240-second deadline and coarse ranges',()=>{
  const deadline=340000;
  for(const [elapsed,range] of [[0,'<60'],[60000,'60–119'],[120000,'120–179'],[180000,'180–209'],[210000,'210–239'],[240000,'240+'],[300000,'240+']]) {
    assert.deepEqual(captureA7UninstallEntry(deadline,100000+elapsed),{...unknown,entryDeadline:elapsed<240000?'before':'after',entryElapsed:range});
  }
  assert.deepEqual(captureA7UninstallEntry(NaN,100),unknown);
  assert.equal(captureA7UninstallEntry(deadline,99999).entryElapsed,'unknown');
});

test('uninstall publication reads only allowlisted own fields of the matching first failure',()=>{
  const snapshot={...unknown,entryDeadline:'before',entryElapsed:'210–239',spawnAdmission:'attempted',spawnReturn:'returned',osSpawn:'confirmed',processError:'observed',commandTimer:'fired',close:'observed',closeOutcome:'nonzero'};
  const journey=value=>({...entered('uninstall'),failures:[{a7Location:'uninstall',a7Uninstall:value}]});
  const poison={toJSON(){throw Error('PRIVATE');},toString(){throw Error('PRIVATE');}};
  assert.deepEqual(a7UninstallForSummary(journey({...snapshot,pid:poison,code:poison,signal:poison,stderr:poison,output:poison,label:poison,path:poison,at:poison,error:poison,toJSON:poison.toJSON})),snapshot);
  assert.deepEqual(a7UninstallForSummary(journey({...unknown,entryDeadline:'after'})),{...unknown,entryDeadline:'after'},'late entry alone cannot establish spawn refusal');
  assert.deepEqual(a7UninstallForSummary(journey({...unknown,spawnAdmission:'refused_by_deadline_before_spawn'})),{...unknown,spawnAdmission:'refused_by_deadline_before_spawn'});
  for(const key of Object.keys(snapshot)) {
    for(const value of [undefined,null,{},[],poison,123,false,'PRIVATE',snapshot[key]+' PRIVATE']) {
      assert.deepEqual(a7UninstallForSummary(journey({...snapshot,[key]:value})),{...snapshot,[key]:'unknown'});
    }
    const input={...snapshot};Object.defineProperty(input,key,{get(){throw Error('PRIVATE');}});
    assert.deepEqual(a7UninstallForSummary(journey(input)),{...snapshot,[key]:'unknown'});
  }
  for(const value of [undefined,{},journey(undefined),journey(null),
    {...journey(snapshot),criteria:{A6:{status:'not_exercised'},A7:{status:'not_exercised'}}},
    {...journey(snapshot),criteria:{A6:{status:criterionStatuses.A6},A7:{status:criterionStatuses.A7}}},
    {...journey(snapshot),failures:[{},...journey(snapshot).failures]},
    {...journey(snapshot),failures:[{a7Location:'validate_disabled_config',a7Uninstall:snapshot}]},
    {...journey(snapshot),failures:[Object.create(journey(snapshot).failures[0])]},
    {...journey(snapshot),failures:[{get a7Location(){throw Error('PRIVATE');},a7Uninstall:snapshot}]},
    {...journey(snapshot),failures:[{a7Location:'uninstall',get a7Uninstall(){throw Error('PRIVATE');}}]},
    {get criteria(){throw Error('PRIVATE');}}, {...journey(snapshot),get failures(){throw Error('PRIVATE');}},
    {...entered('uninstall'),commands:[{label:'uninstall',timedOut:true}],diagnostics:{a7Location:'uninstall',a7Uninstall:snapshot}},
  ]) assert.equal(a7UninstallForSummary(value),undefined);
});

test('actual uninstall command and first-failure wiring separate attempt, spawn, timer and close without changing acceptance',async()=>{
  const qualification=await readFile(new URL('../../../scripts/qualify-alpha.mjs',import.meta.url),'utf8');
  const verification=await readFile(new URL('../../../scripts/verify-platform.mjs',import.meta.url),'utf8');
  const section=(text,start,end)=>{const a=text.indexOf(start),b=text.indexOf(end,a);assert.ok(a>=0&&b>a);return text.slice(a,b);};
  const command=section(qualification,'function command(','\nfunction json(');
  const cli=section(qualification,'async function cli(','\nasync function rpc(');
  const fail=section(qualification,'function fail(e)','\nfunction signal(');
  const uninstall=section(qualification,'    delete config.plugins.slots.contextEngine;','\n  }\n} catch(e)');
  const summary=section(verification,'  const a5Failure=a5FailureForSummary(journey);','  console.error(JSON.stringify(summary));');
  const AsyncFunction=Object.getPrototypeOf(async function(){}).constructor;
  for(const scenario of ['crossing','expired','spawn_delay','command_limit','spawn_throw','spawn_error','timeout','timeout_zero','signal','nonzero','unknown_close','output_bound','earlier','before_a6','validate','archive','passed']) {
    let uninstallChild,commandTimer,now=scenario==='command_limit'?100000:239500;const calls=[],timers=[],cleared=[];
    const childProcess={execPath:'/PRIVATE/node',kill:()=>{}};
    const spawn=(_executable,args)=>{
      const isUninstall=args[2]==='uninstall';calls.push(args.slice(1));
      if(isUninstall&&scenario==='spawn_throw') throw Error('PRIVATE synchronous spawn error');
      const child=Object.assign(new EventEmitter(),{pid:123,stdout:new EventEmitter(),stderr:new EventEmitter()});
      if(isUninstall) {
        uninstallChild=child;
        if(scenario==='crossing')now=240100;
        if(['spawn_delay','command_limit'].includes(scenario))now+=100;
      }
      queueMicrotask(()=>{
        if(!isUninstall) {child.emit('spawn');if(scenario==='expired')now=240000;child.emit('close',scenario==='validate'?1:0,null);return;}
        assert.equal(child.listenerCount('error'),1,'spawn crossing must retain error supervision');
        assert.equal(child.listenerCount('close'),1,'spawn crossing must retain close supervision');
        if(scenario==='spawn_error') {child.emit('error',Object.assign(Error('PRIVATE'),{code:'PRIVATE'}));child.emit('close',-2,null);return;}
        child.emit('spawn');
        if(scenario==='output_bound') child.stdout.emit('data',Buffer.alloc(1048577));
        if(['crossing','timeout','timeout_zero','output_bound'].includes(scenario)) commandTimer.callback();
        const sig=['crossing','timeout','signal'].includes(scenario)?'PRIVATE_SIGNAL':null;
        child.emit('close',scenario==='unknown_close'?null:sig?null:['nonzero','before_a6'].includes(scenario)?17:0,sig);
      });
      return child;
    };
    const setTimeout=(callback,ms)=>{const timer={callback,ms};timers.push(timer);if(uninstallChild&&!commandTimer)commandTimer=timer;return timer;};
    const run=new AsyncFunction('assert','spawn','process','setTimeout','clearTimeout','Date','writeFile','path','sha','captureFailureTiming','captureA7UninstallEntry','a5Diagnostic','resetSettlementTiming','scenario','stat',`
      const hostRoot='/PRIVATE/host',root='/PRIVATE/root',env={},commands=[],children=new Set(),groups=new Set(),cleanup={forced:false};
      const deadline=240000,criteria={A5:{status:'passed'},A6:{status:scenario==='before_a6'?'not_exercised':'native_fallback_and_raw_preservation_passed'},A7:{status:'not_exercised'}},failures=[];
      let activePhase='fallback',gatewayTimerFired,a6Location=null,a7Location=null,a7Uninstall;
      const config={plugins:{slots:{contextEngine:'observational-memory'},entries:{'observational-memory':{enabled:true}}}};
      const signal=()=>{};
      ${fail}\n${command}\n${cli}
      if(scenario==='earlier')fail(Error('PRIVATE earlier failure'));
      try {${uninstall}} catch(e) {fail(e);}
      const first=failures[0];
      return {journey:{criteria,failures,commands,cleanup,diagnostics:{a7Location}},first,unclosed:children.size,late:()=>fail(Error('PRIVATE later cleanup'))};
    `);
    const execution=await run(assert,spawn,childProcess,setTimeout,t=>cleared.push(t),{now:()=>now},async()=>{},path,()=> 'PRIVATE_HASH',
      (d,f)=>captureFailureTiming(d,f,now),d=>captureA7UninstallEntry(d,now),createA5Diagnostic(),createResetSettlementTiming(0),scenario,
      async()=>{if(scenario==='archive')throw Error('PRIVATE archive');return {isFile:()=>true};});
    const {journey,first}=execution;
    assert.equal(execution.unclosed,0,'all admitted children close under supervision');
    const matching=!['earlier','before_a6','validate','archive','passed','spawn_delay','command_limit'].includes(scenario);
    let expected;
    if(matching) {
      expected={...unknown,entryDeadline:scenario==='expired'?'after':'before',entryElapsed:scenario==='expired'?'240+':'210–239',spawnAdmission:scenario==='expired'?'refused_by_deadline_before_spawn':'attempted'};
      if(!['spawn_throw','expired'].includes(scenario))expected.spawnReturn='returned';
      if(!['spawn_throw','expired','spawn_error'].includes(scenario))expected.osSpawn='confirmed';
      if(scenario==='spawn_error')expected.processError='observed';
      if(['crossing','timeout','timeout_zero'].includes(scenario))expected.commandTimer='fired';
      if(!['spawn_throw','expired','output_bound'].includes(scenario)) {
        expected.close='observed';
        expected.closeOutcome=['crossing','timeout','signal'].includes(scenario)?'signal':['nonzero','spawn_error'].includes(scenario)?'nonzero':scenario==='timeout_zero'?'zero':'unknown';
      }
      assert.deepEqual(first.a7Uninstall,expected,scenario);
      assert.equal(Object.isFrozen(first.a7Uninstall),true);
    }
    if(scenario==='expired') {
      assert.equal(uninstallChild,undefined,'expired budget must refuse before uninstall spawn');
      assert.equal(first.message,'alpha_deadline');
      assert.equal(timers.length,1,'only the earlier validation command has a timer');
      assert.equal(journey.commands.length,1,'no refused command completion is fabricated');
    }
    if(scenario==='crossing') {
      assert.equal(commandTimer.ms,0,'spawn must not extend the absolute shared deadline');
      assert.ok(cleared.includes(commandTimer),'close clears the existing command timer');
      assert.equal(journey.commands.at(-1).timedOut,true);
    }
    if(scenario==='spawn_delay')assert.equal(commandTimer.ms,400,'synchronous spawn time consumes shared budget');
    if(scenario==='command_limit')assert.equal(commandTimer.ms,59900,'synchronous spawn time consumes the existing 60-second command limit');
    if(commandTimer)commandTimer.callback();
    if(uninstallChild&&scenario!=='expired')uninstallChild.emit('close',0,null);
    execution.late();
    assert.equal(journey.failures.length,1,scenario==='passed'?'only the artificial later failure is retained':scenario);
    assert.deepEqual(a7UninstallForSummary(journey),expected,scenario);
    assert.equal(journey.criteria.A7.status,['passed','earlier','spawn_delay','command_limit'].includes(scenario)?criterionStatuses.A7:'not_exercised',scenario);
    assert.equal(first?.a7Uninstall!==undefined,matching,scenario);
    assert.equal(calls.length,['expired','validate'].includes(scenario)?1:2,'only admitted existing validate and uninstall commands');
    assert.deepEqual(calls.at(-1),['expired','validate'].includes(scenario)?['config','validate']:['plugins','uninstall','observational-memory','--force']);
    assert.ok(timers.every(t=>t.ms===500||t.ms===5000||
      (t===commandTimer&&t.ms===({crossing:0,spawn_delay:400,command_limit:59900})[scenario])||
      (scenario==='command_limit'&&t.ms===30000)),'unchanged command budget and force timeout');
    let emitted;
    const result={packages:[{name:'core',version:'0.1.0-alpha.2',sha256:'d'.repeat(64)},{name:'adapter',version:'0.1.0-alpha.2',sha256:'e'.repeat(64)}],targets:{[targets[0]]:{sha256:'a'.repeat(64)}}};
    await new AsyncFunction('a5FailureForSummary','blockedA6Location','blockedA7Location','failureTimingForSummary','resetSettlementTimingForSummary','a7UninstallForSummary','journey','target','result','packageIdentities','criterionStatuses','writeFile','path','out',summary)(a5FailureForSummary,blockedA6Location,blockedA7Location,failureTimingForSummary,resetSettlementTimingForSummary,a7UninstallForSummary,journey,targets[0],result,packageIdentities,criterionStatuses,async(_file,text)=>{emitted=JSON.parse(text);},path,'/PRIVATE/out');
    assert.deepEqual(emitted.a7Uninstall,expected,scenario);
    assert.ok(!JSON.stringify(emitted).includes('PRIVATE'),scenario);
  }
  const success=section(verification,'  validateReceipt(receipt,result,target);','\n} catch {');
  assert.ok(!success.includes('a7Uninstall'),'success receipts and summaries are unchanged');
});
