// CI runner: keep fixture content and diagnostics private, export only allowlisted facts.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, mkdir, writeFile, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { root, json } from './package-common.mjs';
import { currentNativeTarget } from '../packages/core/src/native-platform.ts';
import { packageIdentities, criterionStatuses, validateReceipt } from './native-contract.mjs';
import { a5FailureForSummary } from './a5-diagnostic.mjs';
import { a7UninstallForSummary, blockedA6Location, blockedA7Location } from './platform-diagnostics.mjs';
import { failureTimingForSummary, resetSettlementTimingForSummary } from './fixture-timing.mjs';
async function main() {
const target=currentNativeTarget(), out=path.join(root,'artifacts');
const result=await json(path.join(out,'pack-result.json'));
const scratch=await mkdtemp(path.join(tmpdir(),'om-platform-private-'));
const npm=path.join(path.dirname(process.execPath),'npm');
const publicEnv={...process.env,npm_config_registry:'https://registry.npmjs.org/',npm_config_fetch_retries:'0',npm_config_ignore_scripts:'true'};
let instance, smoke, journey;
async function captured(command,args,cwd,label,env=publicEnv) {
  const child=spawn(command,args,{cwd,env,stdio:['ignore','pipe','pipe']});
  const chunks=[]; let bytes=0,overflow=false;
  const collect=b=>{bytes+=b.length;if(bytes<=4*1048576)chunks.push(b);else overflow=true;};
  child.stdout.on('data',collect);child.stderr.on('data',collect);
  const code=await new Promise((resolve,reject)=>{child.once('error',reject);child.once('close',resolve);});
  const raw=Buffer.concat(chunks).toString();
  await writeFile(path.join(scratch,`${label}.log`),raw,{mode:0o600});
  if(label==='journey') instance=raw.match(/^ALPHA_INSTANCE=(.+)$/m)?.[1];
  assert.ok(!overflow,'Private output bound exceeded'); assert.equal(code,0,'Private runner failed'); return raw;
}
try {
  assert.equal(process.version,'v24.22.2');
  await captured(process.execPath,['scripts/test-package.mjs'],root,'smoke');
  smoke=await json(path.join(out,`package-smoke-${target}.json`));
  // Check the host archive before any scripts-disabled disposable installation.
  const packed=JSON.parse(await captured(npm,['pack','openclaw@2026.11.5','--ignore-scripts','--json','--registry=https://registry.npmjs.org/'],scratch,'host-pack'));
  assert.equal(packed.length,1);
  const archive=path.join(scratch,packed[0].filename);
  const integrity='sha512-'+createHash('sha512').update(await readFile(archive)).digest('base64');
  assert.equal(integrity,'sha512-mqPlsGLOe8NS85BfP1vWW9YVwFXchsV75QTkEbyR4csylORxts+fmfZp9+qbD7aPbXQIctyjRk+CPL91fDvxBA==');
  const hostDir=path.join(scratch,'host');await mkdir(hostDir);
  await writeFile(path.join(hostDir,'package.json'),JSON.stringify({name:'om-disposable-host',private:true}));
  await captured(npm,['install','--ignore-scripts','--no-audit','--no-fund','--registry=https://registry.npmjs.org/',archive],hostDir,'host-install');
  await captured(process.execPath,['scripts/qualify-alpha.mjs','--host-root',path.join(hostDir,'node_modules/openclaw'),'--tarball',path.join(out,result.packages[1].filename)],root,'journey');
  assert.ok(instance && path.isAbsolute(instance));
  journey=await json(path.join(instance,'result.json'));
  assert.deepEqual(journey.failures,[]);
  assert.equal(journey.prepared.tarballSha256,result.packages[1].sha256);
  assert.equal(journey.prepared.nativeHash,result.targets[target].sha256);
  const criteria=Object.fromEntries(Object.keys(criterionStatuses).map(k=>[k,journey.criteria[k]?.status]));
  const receipt={schemaVersion:2,target,packages:packageIdentities(result),nativeSha256:result.targets[target].sha256,smoke:smoke.smoke,criteria,
    cleanup:Object.fromEntries(['forced','childrenClosed','groupsEmpty','serverClosed'].map(k=>[k,journey.cleanup[k]]))};
  validateReceipt(receipt,result,target);
  await writeFile(path.join(out,`acceptance-${target}.json`),JSON.stringify(receipt,null,2)+'\n');
  await writeFile(path.join(out,`verification-${target}.json`),JSON.stringify({status:'passed',...receipt},null,2)+'\n');
  console.log(JSON.stringify(receipt));
} catch {
  // Never emit paths, config, prompts, arbitrary errors or raw fixture results.
  if(instance) try { journey=await json(path.join(instance,'result.json')); } catch {}
  const a5Failure=a5FailureForSummary(journey);
  const a6Location=blockedA6Location(journey);
  const a7Uninstall=a7UninstallForSummary(journey);
  const failureTiming=failureTimingForSummary(journey);
  const resetSettlementTiming=resetSettlementTimingForSummary(journey);
  const summary={schemaVersion:2,target,status:'blocked',...(resetSettlementTiming ? {resetSettlementTiming} : {}),...(failureTiming ? {failureTiming} : {}),...(a5Failure ? {a5Failure} : {}),packages:packageIdentities(result).map((p,i)=>({name:i===0?'@efpiva/observational-memory':'@efpiva/observational-memory-openclaw',version:/^0\.1\.0-alpha\.[0-9]+$/.test(p.version)?p.version:null,sha256:/^[a-f0-9]{64}$/.test(p.sha256)?p.sha256:null})).slice(0,2),
    nativeSha256:/^[a-f0-9]{64}$/.test(result.targets?.[target]?.sha256)?result.targets[target].sha256:null,
    criteria:Object.fromEntries(Object.entries(criterionStatuses).map(([k,expected])=>[k,journey?.criteria?.[k]?.status===expected?expected:'not_passed'])),
    cleanup:Object.fromEntries(['forced','childrenClosed','groupsEmpty','serverClosed'].map(k=>[k,typeof journey?.cleanup?.[k]==='boolean'?journey.cleanup[k]:null])),
    ...(a6Location ? {a6Location} : {}),
    ...(a7Uninstall ? {a7Uninstall} : {}),
    a7Location:blockedA7Location(journey)};
  await writeFile(path.join(out,`verification-${target}.json`),JSON.stringify(summary,null,2)+'\n');
  console.error(JSON.stringify(summary)); process.exitCode=1;
}

}
main().catch(()=>{console.error(JSON.stringify({status:'blocked',privateDiagnosticsRetained:true}));process.exitCode=1;});
