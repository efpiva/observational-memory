#!/usr/bin/env node
// One finite packed-artifact journey. No production overrides or private imports.
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync, readFileSync, watch } from 'node:fs';
import { cp, mkdir, mkdtemp, readFile, realpath, readdir, stat, writeFile } from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createProvider, marker, reflection, seedPrompt } from '../tests/host/alpha/provider.mjs';
import { archive, provenance, retired, savedSelection, carrierFormatter, compactReduction, installedCore } from '../tests/host/alpha/readback.mjs';
import { delivered, preserved, recalled, nativeFallback } from '../tests/host/alpha/oracles.mjs';
import { responseMessages } from '../tests/host/alpha/responses-wire.mjs';
import { currentNativeTarget } from '../packages/core/src/native-platform.ts';
import { createA5Diagnostic, resetRecallObservations } from './a5-diagnostic.mjs';
import { captureA7UninstallEntry, captureFailureTiming, createResetSettlementTiming } from './fixture-timing.mjs';
const nativeTarget = currentNativeTarget();
const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const args = process.argv.slice(2);
assert.ok([4,5,6].includes(args.length), 'Require --host-root ABS --tarball ABS [--prepare-only | --instance ABS]');
assert.equal(args[0], '--host-root'); assert.equal(args[2], '--tarball');
assert.ok(path.isAbsolute(args[1]) && path.isAbsolute(args[3]));
if (args.length === 5) assert.equal(args[4], '--prepare-only');
if (args.length === 6) { assert.equal(args[4], '--instance'); assert.ok(path.isAbsolute(args[5])); }
assert.equal(process.version, 'v24.22.2');
const hostRoot = await realpath(args[1]), tarball = await realpath(args[3]);
// Expected identity comes from the supplied archive, never the installed file.
const tarballNative = execFileSync('tar', ['-xOf', tarball, `package/node_modules/@efpiva/observational-memory/native/${nativeTarget}/om-node.node`], { maxBuffer: 64 * 1048576 });
const expectedNativeHash = sha(tarballNative);
const host = JSON.parse(await readFile(path.join(hostRoot,'package.json'), 'utf8'));
assert.equal(host.name, 'openclaw'); assert.equal(host.version, '2026.11.5');
const build = JSON.parse(await readFile(path.join(hostRoot,'dist/build-info.json'), 'utf8'));
assert.equal(build.commit, 'e13cf15ece9bbd969b7362927c315362c90c97ff');
const continuing = args.length === 6;
const root = continuing ? args[5] : await mkdtemp(path.join(os.tmpdir(), 'om-alpha-acceptance-'));
console.log(`ALPHA_INSTANCE=${root}`);
const receiptPath = path.join(root, 'receipts.jsonl');
const commands = [], criteria = Object.fromEntries(Array.from({ length: 8 }, (_,i) => [`A${i+1}`, { status: 'not_exercised' }]));
const failures = [], children = new Set(), groups = new Set();
const a5Diagnostic = createA5Diagnostic();
const cleanup = { forced: false, childrenClosed: false, groupsEmpty: false, serverClosed: false };
let provider, gateway, activePhase = 'startup', installed, prepared, seed, rootId, saved, gatewayTimerFired, a6Location = null, a7Location = null, a7Uninstall;
const resetSettlementTiming = createResetSettlementTiming();
const deadline = Date.now() + 240000;
const remaining = () => { const n = deadline - Date.now(); assert.ok(n > 0, 'alpha_deadline'); return n; };
const env = { PATH: `${path.dirname(process.execPath)}:/usr/bin:/bin`, HOME: path.join(root,'home'), TMPDIR: path.join(root,'tmp'), XDG_CONFIG_HOME: path.join(root,'config'), XDG_CACHE_HOME: path.join(root,'cache'), XDG_DATA_HOME: path.join(root,'data'), OPENCLAW_STATE_DIR: path.join(root,'state'), OPENCLAW_CONFIG_PATH: path.join(root,'config/openclaw.json'), npm_config_cache: path.join(root,'cache/npm'), NO_COLOR: '1', OPENCLAW_DISABLE_BONJOUR: '1', OPENCLAW_EXEC_SHELL_SNAPSHOT: '0', OPENCLAW_NO_RESPAWN: '1', OPENCLAW_SKIP_CHANNELS: '1', OM_ALPHA_RECEIPTS: receiptPath };
const record = (kind, fields = {}) => appendFileSync(receiptPath, JSON.stringify({ kind, at: Date.now(), ...fields }) + '\n', { mode: 0o600 });
function rows() { const bytes = readFileSync(receiptPath); assert.ok(bytes.length <= 16 * 1048576); return bytes.toString().split('\n').slice(0,-1).filter(Boolean).map(s => JSON.parse(s)); }
function fail(e) { if (!failures.length) {
  const failureTiming=captureFailureTiming(deadline,gatewayTimerFired);
  const a5Failure=a5Diagnostic.failed();
  const settlementTiming=resetSettlementTiming.failed(a5Failure);
  const uninstallFailure=criteria.A6.status==='native_fallback_and_raw_preservation_passed' && criteria.A7.status==='not_exercised' && a7Location==='uninstall' && a7Uninstall
    ? {a7Location, a7Uninstall:Object.freeze({...a7Uninstall})} : {};
  failures.push({ ...uninstallFailure, ...(settlementTiming ? {resetSettlementTiming:settlementTiming} : {}), phase: activePhase, message: String(e.message).slice(0,2048), category: 'unclassified_substantive_or_fixture_failure', failureTiming, ...(a5Failure ? {a5Failure} : {}), ...(criteria.A5.status==='passed' && criteria.A6.status==='not_exercised' && a6Location ? {a6Location} : {}) });
} }
function signal(child, name) { if (!child.pid || !groups.has(child.pid)) return; try { process.kill(-child.pid, name); } catch (e) { if (e.code !== 'ESRCH') throw e; } }
function command(cliArgs, label, timeout = 30000, observation) {
  const now = Date.now(), budget = deadline - now;
  if (observation && budget <= 0) observation.spawnAdmission = 'refused_by_deadline_before_spawn';
  assert.ok(budget > 0, 'alpha_deadline');
  const commandDeadline = Math.min(deadline, now + timeout);
  if (observation) observation.spawnAdmission = 'attempted';
  const child = spawn(process.execPath, [path.join(hostRoot,'openclaw.mjs'), ...cliArgs], { cwd: root, env, detached: true, stdio: ['ignore','pipe','pipe'] });
  if (observation) {
    observation.spawnReturn = 'returned'; // A returned ChildProcess is not OS spawn confirmation.
    child.once('spawn', () => { observation.osSpawn = 'confirmed'; });
  }
  children.add(child); if (child.pid) groups.add(child.pid);
  let output = '', timedOut = false, force, closed = false, spawnError;
  const stop = () => { if (!closed) { signal(child,'SIGTERM'); force ??= setTimeout(() => { if (!closed) { cleanup.forced = true; signal(child,'SIGKILL'); } }, 5000); } };
  const consume = chunk => { output += chunk.toString(); if (Buffer.byteLength(output) > 1048576) { fail(Error(`output_bound:${label}`)); stop(); } };
  child.stdout.on('data',consume); child.stderr.on('data',consume);
  const timer = setTimeout(() => { timedOut = true; if(observation) observation.commandTimer='fired'; if(cliArgs[0]==='gateway' && cliArgs[1]==='run') gatewayTimerFired=true; stop(); }, Math.max(0,commandDeadline-Date.now()));
  const handle = { child, stop, closed: false, output: () => output };
  handle.result = new Promise(resolve => {
    child.once('error', e => { spawnError = e.code; if(observation) observation.processError='observed'; });
    child.once('close', (code, sig) => {
      if(observation) {
        observation.close='observed';
        observation.closeOutcome=typeof sig==='string' && sig ? 'signal' : sig===null && Number.isInteger(code) ? (code===0 ? 'zero' : 'nonzero') : 'unknown';
      }
      closed = true; handle.closed = true; children.delete(child); clearTimeout(timer); clearTimeout(force);
      if (child.pid) try { process.kill(-child.pid,0); } catch (e) { if (e.code === 'ESRCH') groups.delete(child.pid); }
      const outputPath = path.join(root,`${String(commands.length).padStart(2,'0')}-${label}.log`);
      const row = { label, args: cliArgs, code, signal: sig, timedOut, spawnError, closed: true, outputPath, outputSha256: sha(output) };
      commands.push(row); void writeFile(outputPath,output,{ mode: 0o600 }).then(() => resolve({ ...row, output }));
    });
  });
  return handle;
}
function json(output) {
  const lines = output.split('\n');
  for (let a = 0; a < lines.length; a++) if (lines[a].trimStart().startsWith('{')) for (let b = lines.length; b > a; b--) try { return JSON.parse(lines.slice(a,b).join('\n')); } catch {}
  throw Error('cli_json_unavailable');
}
async function cli(params,label,timeout,observation) {
  const settled = resetSettlementTiming.callStarted(params,activePhase==='reset');
  try {
    const result = await command(params,label,timeout,observation).result;
    assert.equal(result.code,0,`${label}:${result.output.slice(-2000)}`); assert.ok(!result.signal && !result.timedOut);
    settled('completed'); return result;
  } catch(e) { settled('failed'); throw e; }
}
async function rpc(method,params,label=method,timeout=30000) { const r = await cli(['gateway','call',method,'--params',JSON.stringify(params),'--json','--timeout',String(timeout)],label,timeout+3000); return json(r.output); }
function waitReceipt(predicate,label,timeout=45000) {
  return new Promise((resolve,reject) => {
    let done = false;
    function check() { if (done) return; try { if (failures.length) throw Error(failures[0].message); const value = predicate(rows()); if (value) finish(null,value); else if (gateway?.closed) finish(Error(`gateway_closed:${label}`)); } catch(e) { finish(e); } }
    function finish(error,value) { if (done) return; done = true; watcher.close(); clearTimeout(timer); error ? reject(error) : resolve(value); }
    const watcher = watch(receiptPath,check); watcher.on('error',e=>finish(e));
    const timer = setTimeout(()=>finish(Error(`evidence_timeout:${label}`)),Math.min(timeout,remaining()));
    void gateway?.result.then(check); check();
  });
}
async function port() { const s = net.createServer(); await new Promise((r,j)=>{s.once('error',j);s.listen(0,'127.0.0.1',r);}); const p=s.address().port; await new Promise(r=>s.close(r)); return p; }
async function start() { const count=rows().filter(r=>r.kind==='gateway-ready').length; gateway=command(['gateway','run'],`gateway-${count+1}`,remaining()); await waitReceipt(rs=>rs.filter(r=>r.kind==='gateway-ready').length>count,'public_gateway_ready'); }
async function stop() { if (!gateway) return; gateway.stop(); const result=await gateway.result; assert.ok(!cleanup.forced && !result.timedOut, 'normal_gateway_cleanup_required'); gateway=undefined; }
async function idle(key) {
  // Bounded public status observations, never SQLite polling concurrent with writes.
  for(let n=0;n<12;n++) {
    if(activePhase==='reset') resetSettlementTiming.statusStarted();
    const s=await rpc('observational-memory.status',{sessionKey:key},`status-${activePhase}-${n}`);
    if(activePhase==='reset') resetSettlementTiming.statusCompleted(s);
    const c=s.local.service.work;
    if(c.availability==='last_observed' && c.liveCount===0 && c.pendingCount===0) return s;
    assert.notEqual(s.local.service.state,'held','service_held');
    await new Promise(r=>setTimeout(r,250));
  }
  throw Error('service_did_not_settle');
}
async function turn(key,phase,message) {
  activePhase=phase;
  a5Diagnostic.resetRecallBoundary('actor_submission');
  const admitted=await rpc('agent',{sessionKey:key,message,idempotencyKey:randomUUID(),deliver:false},`turn-${phase}`);
  assert.equal(typeof admitted.runId,'string');
  a5Diagnostic.resetRecallBoundary('actor_terminal');
  const settled=await rpc('agent.wait',{runId:admitted.runId,timeoutMs:30000},`wait-${phase}`,35000);
  assert.equal(settled.status,'ok');
  if(phase==='reset') resetSettlementTiming.mark('resetTerminalElapsed');
  a5Diagnostic.resetRecallBoundary('background_settlement');
  await idle(key);
  a5Diagnostic.resetRecallBoundary('input_receipt_lookup');
  const input=rows().filter(r=>r.kind==='llm_input'&&r.event.runId===admitted.runId&&r.context.agentId==='main').at(-1); assert.ok(input);
  return { admitted, settled, sessionId:input.event.sessionId };
}
try {
  if (!continuing) {
    for (const dir of ['home','tmp','config','cache','data','state','workspace','worker-workspace','observer']) await mkdir(path.join(root,dir),{mode:0o700});
    await writeFile(receiptPath,'',{mode:0o600});
    const p=await port(), model=id=>({id,name:'Canned loopback alpha model',reasoning:false,input:['text'],contextWindow:32768,maxTokens:16384,cost:{input:0,output:0,cacheRead:0,cacheWrite:0}});
    const config={memory:{search:{provider:'none'}},logging:{file:path.join(root,'state/openclaw.log')},gateway:{mode:'local',bind:'loopback',port:p,auth:{mode:'token',token:randomUUID()},controlUi:{enabled:false}},browser:{enabled:false},discovery:{mdns:{mode:'off'}},update:{checkOnStart:false},cron:{enabled:false},agents:{ownership:'explicit',defaults:{workspace:path.join(root,'workspace'),model:{primary:'om-alpha-source/synthetic-source',fallbacks:[]},systemAgent:{agentId:'main'},thinkingDefault:'off',contextPruning:{mode:'off'}},entries:{main:{workspace:path.join(root,'workspace'),tools:{byProvider:{'om-alpha-source':{allow:['om_recall']},'om-alpha-worker':{allow:['validate_source_entry_ids','record_observations','validate_supporting_observation_ids','record_reflections']}}}},'om-fixture-worker':{workspace:path.join(root,'worker-workspace'),contextInjection:'never',model:{primary:'om-alpha-worker/synthetic-http',fallbacks:[]}}}},tools:{toolSearch:false},models:{mode:'replace',providers:Object.fromEntries([['om-alpha-source','synthetic-source'],['om-alpha-worker','synthetic-http']].map(([name,id])=>[name,{baseUrl:'http://127.0.0.1:9/v1',api:'openai-responses',apiKey:'disposable-canned-no-real-credential',models:[model(id)]}]))},plugins:{allow:['observational-memory','om-alpha-observer'],load:{paths:[path.join(root,'observer')]},entries:{'om-alpha-observer':{enabled:true,hooks:{allowConversationAccess:true}}}}};
    await cp(new URL('../tests/host/alpha/observer.mjs',import.meta.url),path.join(root,'observer/index.mjs'));
    await writeFile(path.join(root,'observer/package.json'),JSON.stringify({name:'om-alpha-observer',version:'0.0.0',type:'module',openclaw:{extensions:['./index.mjs']}}));
    await writeFile(path.join(root,'observer/openclaw.plugin.json'),JSON.stringify({id:'om-alpha-observer',name:'Passive alpha observer',configSchema:{type:'object',additionalProperties:false,properties:{}}}));
    await writeFile(env.OPENCLAW_CONFIG_PATH,JSON.stringify(config,null,2),{mode:0o600});
    const installation=await cli(['plugins','install',tarball,'--no-enable','--force','--accept-capabilities'],'install',60000);
    const current=JSON.parse(await readFile(env.OPENCLAW_CONFIG_PATH,'utf8'));
    const entry=current.plugins.installs?.['observational-memory'];
    installed=entry?.installPath;
    if(!installed) {
      for(const name of await readdir(path.join(root,'state/extensions'))) {
        const candidate=path.join(root,'state/extensions',name);
        try { const m=JSON.parse(await readFile(path.join(candidate,'openclaw.plugin.json'),'utf8')); if(m.id==='observational-memory') installed=candidate; } catch {}
      }
    }
    assert.ok(installed && path.isAbsolute(installed),'installed_production_path');
    const packed=JSON.parse(await readFile(path.join(installed,'package.json'),'utf8')); assert.equal(packed.main,'./dist/index.js');
    const core = await installedCore(installed);
    const nativeHash=sha(await readFile(core.packagedNativePath())); assert.equal(nativeHash,expectedNativeHash);
    current.plugins.slots={...(current.plugins.slots??{}),contextEngine:'observational-memory'};
    current.plugins.entries['observational-memory']={enabled:true,hooks:{allowConversationAccess:true},config:{enabled:true,embeddings:null,telemetry:{enabled:false},worker:{agentId:'om-fixture-worker',sourceAgentIds:['main']},context:{recentTokens:2048},work:{maxWorkers:1,maxModelTurns:8}}};
    await writeFile(env.OPENCLAW_CONFIG_PATH,JSON.stringify(current,null,2),{mode:0o600});
    await cli(['config','validate'],'validate-config');
    const files=[];
    async function inventory(dir,base){for(const e of (await readdir(dir,{withFileTypes:true})).sort((a,b)=>a.name.localeCompare(b.name))){if(e.name==='node_modules')continue;const p=path.join(dir,e.name);if(e.isDirectory())await inventory(p,base);else if(e.isFile())files.push({path:path.relative(base,p),sha256:sha(await readFile(p))});}}
    await inventory(installed,installed);
    prepared={root,hostRoot,tarball,tarballSha256:sha(await readFile(tarball)),installed,nativeHash,productionFiles:files,productionSha256:sha(JSON.stringify(files)),configuration:env.OPENCLAW_CONFIG_PATH,commands,qualified:false};
    await writeFile(path.join(root,'prepared.json'),JSON.stringify(prepared,null,2),{mode:0o600});
  } else {
    prepared=JSON.parse(await readFile(path.join(root,'prepared.json'),'utf8')); installed=prepared.installed;
    assert.equal(prepared.tarballSha256,sha(await readFile(tarball))); assert.equal(prepared.hostRoot,hostRoot);
    assert.equal(prepared.nativeHash,expectedNativeHash);
    assert.equal(sha(await readFile((await installedCore(installed)).packagedNativePath())),expectedNativeHash);
  }
  resetSettlementTiming.mark('preparationElapsed');
  criteria.A1={status:'package_install_config_passed',evidence:'prepared.json',remaining:'actual production worker registration is connected-journey evidence'};
  if(args[4]!=='--prepare-only') {
    // Instrumentation is separate from the installed production package.
    await cp(new URL('../tests/host/alpha/observer.mjs',import.meta.url),path.join(root,'observer/index.mjs'));
    await writeFile(path.join(root,'fixture-inputs.json'),JSON.stringify(await Promise.all(['scripts/qualify-alpha.mjs','tests/host/alpha/provider.mjs','tests/host/alpha/observer.mjs','tests/host/alpha/readback.mjs','tests/host/alpha/oracles.mjs','tests/host/alpha/responses-wire.mjs'].map(async name => ({path:name,sha256:sha(await readFile(new URL(`../${name}`,import.meta.url)))})))),{mode:0o600});
    // One journey per instance. A failed started instance is evidence, not replayable.
    await writeFile(path.join(root,'journey-started.json'),JSON.stringify({started:Date.now(),tarballSha256:prepared.tarballSha256}),{flag:'wx',mode:0o600});
    provider=createProvider({root,rows,record,phase:()=>activePhase,fail});
    await new Promise((r,j)=>{provider.server.once('error',j);provider.server.listen(0,'127.0.0.1',r);});
    const config=JSON.parse(await readFile(env.OPENCLAW_CONFIG_PATH,'utf8'));
    for(const p of Object.values(config.models.providers)) {
      assert.equal(p.api,'openai-responses','responses_only_alpha_configuration');
      p.baseUrl=`http://127.0.0.1:${provider.server.address().port}/v1`;
    }
    await writeFile(env.OPENCLAW_CONFIG_PATH,JSON.stringify(config,null,2),{mode:0o600});
    await writeFile(path.join(root,'tested-config.json'),JSON.stringify(config,null,2),{mode:0o600});
    await start();
    const key=`agent:main:alpha-${randomUUID()}`,foreign=`agent:main:alpha-foreign-${randomUUID()}`;
    // Below pressure, no existing examined range: exercise a genuine native/raw
    // compaction fallback before any derived memory can justify replacement.
    assert.ok(Buffer.byteLength(seedPrompt)>=4096&&Buffer.byteLength(seedPrompt)<=6144,'small_seed_bytes');
    seed=await turn(key,'seed',seedPrompt);
    saved=await archive(installed,path.join(root,'state'),key,seed.sessionId);
    const records=saved.snapshot.memory.records.map(r=>r.record);
    const r=records.find(r=>r.derivation.kind==='reflection'&&r.text===reflection);assert.ok(r,'saved_reflection_missing');rootId=r.id;
    const exact=await provenance(saved,rootId);
    assert.ok(exact.sources.some(s=>s.rawJson.includes(marker)));
    assert.equal(saved.snapshot.checkpoint.current,saved.snapshot.observer.cursor.capturedRevision);
    assert.ok(saved.snapshot.reflector.cursor);
    const seedEvidence={snapshot:saved.snapshot,provenance:exact,sourceSizes:exact.sources.map(s=>{const content=JSON.parse(s.rawJson).content;return {id:s.source.entryId,rawJsonBytes:Buffer.byteLength(s.rawJson),contentJsonBytes:Buffer.byteLength(JSON.stringify(content)),textBytes:Buffer.byteLength(typeof content==='string'?content:content.filter(b=>b.type==='text').map(b=>b.text).join(''))};}),seedPromptBytes:Buffer.byteLength(seedPrompt)};
    assert.ok(exact.sources.some(s=>JSON.parse(s.rawJson).content===seedPrompt),'exact_seed_content');
    await writeFile(path.join(root,'seed-evidence.json'),JSON.stringify(seedEvidence,null,2),{mode:0o600});
    criteria.A1={status:'passed',evidence:'installed production entry/addon and native worker/tool events; prepared.json'};
    criteria.A2={status:'connected_publication_passed',evidence:'seed-evidence.json and clean native llm_output/worker tool results',limits:'Save-before-ACK, withheld ACK/wake under storage refusal, identical redelivery after release, and retained earlier-stage progress after later failure reuse focused assertions in packages/openclaw/src/host/accepted-capture.test.ts and packages/openclaw/src/stage-driver.test.ts; this journey does not replace or instrument the ACK method.'};
    await turn(key,'suffix','OM_ALPHA_UNCOVERED_SUFFIX');
    activePhase='compact';
    const originalsBefore=await rpc('omAlpha.audit',{sessionKey:key},'audit-before');
    const compact=await rpc('sessions.compact',{key},'compact');assert.equal(compact.compacted,true);
    const originalsAfter=await rpc('omAlpha.audit',{sessionKey:key},'audit-after');
    const preservation=preserved(originalsBefore,originalsAfter);
    const projected=await archive(installed,path.join(root,'state'),key,seed.sessionId);
    const selection=await savedSelection(projected);
    const contextEvidence={compact,originalsBefore,originalsAfter,preservation,projectionSnapshot:projected.snapshot,selection};
    const persistContext=()=>writeFile(path.join(root,'context-evidence.json'),JSON.stringify(contextEvidence,null,2),{mode:0o600});
    await persistContext();
    await turn(key,'context','OM_ALPHA_CURRENT_EXCHANGE');
    const contextRequest=provider.requests.filter(r=>r.phase==='context'&&r.body.model==='synthetic-source').at(-1);assert.ok(contextRequest);
    const hook=rows().filter(r=>r.kind==='llm_input'&&r.context.agentId==='main'&&r.event.prompt.includes('OM_ALPHA_CURRENT_EXCHANGE')).at(-1);assert.ok(hook);
    // Final model-visible user content is decisive, not the initial hook's
    // system addition or serialized tools/metadata. Preserve it before assertions.
    Object.assign(contextEvidence,{hook,finalWire:contextRequest.body,httpOrder:contextRequest.order,httpSha256:contextRequest.sha256,responseChain:provider.requests.filter(r=>r.order<contextRequest.order)});
    await persistContext(); // Keep independent selection and actual input even if an assertion fails.
    const delivery=delivered(hook,contextRequest.body,{selection,projectionCarrier:await carrierFormatter(installed),removed:seedPrompt,suffix:'OM_ALPHA_UNCOVERED_SUFFIX',current:'OM_ALPHA_CURRENT_EXCHANGE',requests:provider.requests});
    assert.ok(responseMessages(contextRequest.body,provider.requests).every(m=>!m.content.includes('OM_ALPHA_ANSWER_SEED')));
    const after=await archive(installed,path.join(root,'state'),key,seed.sessionId);
    assert.ok(after.snapshot.capture.targets[0].messagesJson.includes(marker));
    const costReduction=await compactReduction(installed,selection,originalsBefore,contextRequest.body,provider.requests);
    Object.assign(contextEvidence,{delivery,costReduction,afterSnapshot:after.snapshot}); await persistContext();
    criteria.A3={status:'manual_compact_delivery_and_preservation_passed',evidence:'context-evidence.json: complete native original/digest preservation, exact selected saved carrier once in final user text, replaced processed prompt, ordered suffix/current wire',limits:'Manual public compact path, not overflow recovery. No uniqueness assumption about assembly callbacks.'};
    await turn(key,'own',`OM_ALPHA_OWN id=${rootId}`);
    const own=rows().find(r=>r.kind==='actor-result'&&r.phase==='own');assert.ok(own);const ownExact=recalled(own.result,seedEvidence);
    await writeFile(path.join(root,'recall-evidence.json'),JSON.stringify({own:ownExact,providerResult:own.result},null,2),{mode:0o600});
    await turn(foreign,'foreign',`OM_ALPHA_FOREIGN id=${rootId}`);
    const foreignResult=rows().find(r=>r.kind==='actor-result'&&r.phase==='foreign');assert.ok(foreignResult);assert.ok(!JSON.stringify(foreignResult.result).includes(marker));
    criteria.A4={status:'exact_recall_and_foreign_passed',evidence:'seed-evidence exact provenance and native actor-result receipts'};
    resetSettlementTiming.mark('a4Elapsed');
    a5Diagnostic.mark('restart');
    await stop();await start();
    await turn(key,'restart','OM_ALPHA_RESTART_CONTEXT');
    a5Diagnostic.mark('restart_persistence');
    const restarted=await archive(installed,path.join(root,'state'),key,seed.sessionId);assert.ok(restarted.snapshot.memory.records.some(x=>x.record.id===rootId));
    a5Diagnostic.mark('reset');
    const reset=await rpc('sessions.reset',{key,reason:'reset',expectedSessionId:seed.sessionId},'reset');assert.equal(reset.ok,true);
    a5Diagnostic.mark('reset_recall');
    await turn(key,'reset',`OM_ALPHA_RESET id=${rootId}`);
    a5Diagnostic.resetRecallBoundary('actor_result_lookup');
    const resetResult=rows().find(r=>r.kind==='actor-result'&&r.phase==='reset');assert.ok(resetResult);
    a5Diagnostic.observeResetRecall(resetResult.result);
    a5Diagnostic.resetRecallBoundary('exact_oracle');
    const resetExact=recalled(resetResult.result,seedEvidence,a5Diagnostic.resetRecallPredicate);
    a5Diagnostic.resetRecallBoundary('post_oracle_write');
    await writeFile(path.join(root,'reset-recall-evidence.json'),JSON.stringify({reset:resetExact,providerResult:resetResult.result},null,2),{mode:0o600});
    a5Diagnostic.mark('reset_window');
    const resetSnapshot=await archive(installed,path.join(root,'state'),key,seed.sessionId);assert.notEqual(resetSnapshot.snapshot.checkpoint.start,'0');
    a5Diagnostic.mark('deletion');
    const deletion=await rpc('sessions.delete',{key,expectedSessionId:seed.sessionId,deleteTranscript:true},'delete');assert.equal(deletion.ok,true);
    a5Diagnostic.mark('retirement');
    const retirement=await retired(saved);
    a5Diagnostic.mark('deleted_recall');
    await turn(key,'deleted',`OM_ALPHA_DELETED id=${rootId}`);
    const deleted=rows().find(r=>r.kind==='actor-result'&&r.phase==='deleted');assert.ok(deleted);assert.ok(!JSON.stringify(deleted.result).includes(marker));
    criteria.A5={status:'passed',evidence:{restart:true,resetStart:resetSnapshot.snapshot.checkpoint.start,retirement}};
    a5Diagnostic.complete();
    // Native empty/unsupported OM range after exact deletion must not fabricate
    // OM compaction authority. Public host fallback may no-op or truly compact.
    activePhase='fallback';
    const fallbackGateway=gateway, fallbackLogStart=fallbackGateway.output().length;
    // Last-entered location only, snapshotted by fail(), not a failed-operation claim.
    // Clear between operations so adjacent synchronous setup cannot inherit a label.
    a6Location='pre_audit_rpc';
    const fallbackBefore=await rpc('omAlpha.audit',{sessionKey:key},'fallback-before');
    a6Location=null;
    a6Location='compact_rpc';
    const fallback=await rpc('sessions.compact',{key},'fallback');
    a6Location=null;
    a6Location='post_audit_rpc';
    const fallbackAfter=await rpc('omAlpha.audit',{sessionKey:key},'fallback-after');
    a6Location=null;
    const fallbackRequests=provider.requests.filter(r=>r.phase==='fallback');
    // Settle this gateway before assessing its bounded fallback-through-shutdown
    // log window. Preserve evidence even when native handling was unsuccessful.
    a6Location='gateway_stop';
    await stop();
    a6Location=null;
    const fallbackLog=fallbackGateway.output().slice(fallbackLogStart);
    const fallbackEvidencePath=path.join(root,'fallback-evidence.json');
    const fallbackEvidence=JSON.stringify({fallback,fallbackBefore,fallbackAfter,httpRequests:fallbackRequests.length,phaseLog:fallbackLog},null,2);
    a6Location='write_fallback_evidence';
    await writeFile(fallbackEvidencePath,fallbackEvidence,{mode:0o600});
    a6Location=null;
    a6Location='native_fallback_oracle';
    const handling=nativeFallback(fallback,fallbackLog);
    a6Location=null;
    a6Location='raw_history_preservation_oracle';
    const rawPreservation=preserved(fallbackBefore,fallbackAfter);
    a6Location=null;
    a6Location='no_om_provider_assertion';
    assert.ok(!fallbackRequests.some(r=>r.body.model==='synthetic-http'));
    a6Location=null;
    criteria.A6={status:'native_fallback_and_raw_preservation_passed',evidence:{fallback,handling,rawPreservation,httpRequests:fallbackRequests.length},limits:'Retired/no eligible OM range fallback only; unchanged unsupported/failed-stage refusal invariants reused. Checks fallback-phase engine exceptions/quarantine, not global zero warnings.'};
    delete config.plugins.slots.contextEngine; config.plugins.entries['observational-memory'].enabled=false;
    a7Location='write_disabled_config';
    await writeFile(env.OPENCLAW_CONFIG_PATH,JSON.stringify(config,null,2),{mode:0o600});
    a7Location='validate_disabled_config';
    await cli(['config','validate'],'validate-disabled');
    a7Location='uninstall';
    a7Uninstall=captureA7UninstallEntry(deadline);
    await cli(['plugins','uninstall','observational-memory','--force'],'uninstall',60000,a7Uninstall);
    a7Location='archive_regular_file';
    assert.ok((await stat(path.join(root,'state/observational-memory/main/om.sqlite'))).isFile());
    criteria.A7={status:'install_config_disable_remove_passed',evidence:'CLI logs, tested-config.json and preserved archive',limits:'README instructions and independent review remain parent acceptance work.'};
  }
} catch(e) { fail(e); }
finally {
  if(gateway){gateway.stop();await gateway.result;gateway=undefined;}
  for(const child of children)signal(child,'SIGTERM');
  if(provider){const timer=setTimeout(()=>{cleanup.forced=true;for(const s of provider.sockets)s.destroy();provider.server.closeAllConnections();},5000);await new Promise(r=>provider.server.listening?provider.server.close(r):r());await Promise.allSettled([...provider.pending]);clearTimeout(timer);cleanup.serverClosed=!provider.server.listening;}
  else cleanup.serverClosed=true;
  cleanup.childrenClosed=children.size===0;cleanup.groupsEmpty=true;
  for(const pid of groups)try{process.kill(-pid,0);cleanup.groupsEmpty=false;}catch(e){if(e.code!=='ESRCH')cleanup.groupsEmpty=false;}
  if(!cleanup.childrenClosed||!cleanup.groupsEmpty||cleanup.forced)fail(Error('owned_local_cleanup_not_proven'));
  if(failures[0]?.a5Failure?.substep==='reset_recall') failures[0].a5Failure.observations=cleanup.childrenClosed&&cleanup.groupsEmpty&&cleanup.serverClosed ? resetRecallObservations(receiptPath) : {resultPresence:'indeterminate',flatRefusal:'indeterminate'};
  const result={root,tarball,hostRoot,build,prepared,criteria,failures,commands,cleanup,qualified:false,fullD1:false,realModelSemantics:'untested',functionalStatus:failures.length?'blocked':'finite_steps_passed',safetyStatus:cleanup.forced||!cleanup.groupsEmpty?'held':'no_new_safety_finding_from_executed_steps',fixtureStatus:failures.length?'requires_diagnosis':'executed',diagnostics:{policy:'Warnings retained in logs; no global zero-warning assertion.',a7Location}};
  await writeFile(path.join(root,continuing?'journey-result.json':'result.json'),JSON.stringify(result,null,2),{mode:0o600});
  console.log(JSON.stringify({root,criteria,failures,cleanup,qualified:false,fullD1:false},null,2));
  process.exitCode=failures.length?2:0;
}
