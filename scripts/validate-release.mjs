// Read-only gate. Validate both archives before the first registry mutation.
import assert from 'node:assert/strict';
import path from 'node:path';
import { readFile } from 'node:fs/promises';
import { root, coreName, adapterName, sha, json, run, validateManifest } from './package-common.mjs';
const out=path.join(root,'artifacts'), result=await json(path.join(out,'pack-result.json'));
assert.equal(result.packages.length,2);
for(const [i,p] of result.packages.entries()) {
  const name=i===0?coreName:adapterName;
  assert.equal(p.name,name); assert.equal(p.version,result.packages[0].version);
  assert.equal(p.filename,`${name.slice(1).replace('/','-')}-${p.version}.tgz`);
  const archive=path.join(out,p.filename);assert.equal(sha(await readFile(archive)),p.sha256);
  const manifest=JSON.parse(run('tar',['-xOf',archive,'package/package.json']));
  validateManifest(manifest,name,i===0?'packages/core':'packages/openclaw');
  assert.equal(manifest.version,p.version);
  if(i===1)assert.equal(manifest.dependencies[coreName],result.packages[0].version);
  const files=run('tar',['-tzf',archive]).trim().split('\n');
  for(const file of files) assert.ok(!/(^|\/)(?:\.git|\.pi|tests?|fixtures)(\/|$)/.test(file),file);
  const nativePath=i===0?'package/native/om-node.node':'package/node_modules/@efpiva/observational-memory/native/om-node.node';
  // Binary bytes, not text decoding.
  const {execFileSync}=await import('node:child_process');
  assert.equal(sha(execFileSync('tar',['-xOf',archive,nativePath],{maxBuffer:64*1048576})),result.addonSha256);
}
const smoke=await json(path.join(out,'package-smoke.json'));
assert.equal(smoke.addonSha256,result.addonSha256);
assert.deepEqual(smoke.checks.map(check=>check.conditions),[[],['--conditions=development']]);
for(const check of smoke.checks) assert.deepEqual(check.result,smoke.result);
assert.deepEqual(smoke.packages,result.packages.map(({name,version,sha256})=>({name,version,sha256})));
console.log('Both exact alpha archives and smoke evidence validated. No registry mutation performed.');
