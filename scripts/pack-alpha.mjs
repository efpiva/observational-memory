#!/usr/bin/env node
// Offline local packaging. No build, download, installation or publication.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { cp, mkdir, mkdtemp, readFile, realpath, readdir, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { root, coreName, adapterName, sha, json, run, inventory, validateManifest, collectNativeLicenses, sourceIdentity } from './package-common.mjs';
import { targets, validateBuilds } from "./native-contract.mjs";
const args = process.argv.slice(2);
assert.ok(args.length === 0 || (args.length === 2 && args[0] === '--output' && path.isAbsolute(args[1])), 'Use --output ABS');
assert.equal(process.version,'v24.22.2');
const output = args[1] ?? path.join(root,'artifacts'); await mkdir(output,{recursive:true});
const stage = await mkdtemp(path.join(tmpdir(),'observational-memory-pack-'));
const source = await sourceIdentity();
const nativeBuilds = validateBuilds(await Promise.all(targets.map(async target => {
  const dir=path.join(root,'artifacts/native',target), b=await json(path.join(dir,'build.json'));
  assert.equal(b.target,target); assert.equal(sha(await readFile(path.join(dir,'om-node.node'))),b.sha256,'Native artifact hash mismatch'); return b;
})),source);
const lock = await readFile(path.join(root,'pnpm-lock.yaml'),'utf8');
const packages = [];
let coreStage;
for (const [directory,name] of [['core',coreName],['openclaw',adapterName]]) {
  const source = path.join(root,'packages',directory), target = path.join(stage,directory); await mkdir(target);
  const manifest = await json(path.join(source,'package.json'));
  const packedManifest = {...manifest}; delete packedManifest.devDependencies; delete packedManifest.scripts;
  if (directory === 'core') packedManifest.exports = Object.fromEntries(Object.entries(manifest.exports).map(([key,value]) =>
    [key, typeof value === 'object' ? Object.fromEntries(Object.entries(value).filter(([condition]) => condition !== 'development')) : value]));
  validateManifest(packedManifest,name,`packages/${directory}`);
  for (const f of ['dist','README.md']) await cp(path.join(source,f),path.join(target,f),{recursive:true});
  for (const f of ['LICENSE','THIRD_PARTY_NOTICES']) await cp(path.join(root,f),path.join(target,f));
  if (directory === 'core') {
    assert.deepEqual(manifest.dependencies ?? {},{});
    for (const nativeTarget of targets) {
      await mkdir(path.join(target,'native',nativeTarget),{recursive:true});
      await cp(path.join(root,'artifacts/native',nativeTarget,'om-node.node'),path.join(target,'native',nativeTarget,'om-node.node'));
    }
    await collectNativeLicenses(path.join(target,'licenses'));
    coreStage = target;
  } else {
    assert.equal(manifest.dependencies[coreName],packages[0].version);
    await cp(path.join(source,'openclaw.plugin.json'),path.join(target,'openclaw.plugin.json'));
    const bundled = new Map();
    async function bundle(name, from) {
      let dir = from, found;
      if (name === coreName) { found = coreStage; }
      else for (;;) {
        try { found = await realpath(path.join(dir,'node_modules',name)); await readFile(path.join(found,'package.json')); break; }
        catch(e) { if(e.code !== 'ENOENT') throw e; const up=path.dirname(dir); assert.notEqual(up,dir,`Missing locked dependency ${name}`); dir=up; }
      }
      const p=await json(path.join(found,'package.json'));
      if (bundled.has(name)) { assert.equal(bundled.get(name),p.version,'Conflicting bundled dependency'); return; }
      if(name !== coreName) assert.ok(lock.includes(`  '${name}@${p.version}':`) || lock.includes(`  ${name}@${p.version}:`),`Not locked: ${name}`);
      bundled.set(name,p.version);
      const dest=path.join(target,'node_modules',name);
      await cp(found,dest,{recursive:true,dereference:true,filter:f=>path.basename(f)!=='node_modules'});
      if (name !== coreName) {
        const notices=(await readdir(found)).filter(f=>/^(?:licen[sc]e|copying|copyright|notice)(?:[._-]|$)/i.test(f));
        assert.ok(notices.length,`Missing npm license: ${name}@${p.version}`);
        for (const notice of notices) await cp(path.join(found,notice),path.join(dest,notice),{recursive:true});
      }
      for(const dependency of Object.keys(p.dependencies??{})) await bundle(dependency,found);
    }
    for (const [dep,version] of Object.entries(manifest.dependencies)) { await bundle(dep,source); assert.equal(bundled.get(dep),version); }
    // npm bundleDependencies must name every flattened transitive dependency.
    packedManifest.bundleDependencies=[...bundled.keys()].sort();
  }
  await writeFile(path.join(target,'package.json'),JSON.stringify(packedManifest,null,2)+'\n');
  const runtimeFiles=await inventory(target);
  for(const f of runtimeFiles.filter(f=>!f.path.startsWith('node_modules/'))) {
    assert.ok(!/(^|\/)(?:src|tests?|fixtures|\.git|\.pi|docs)(\/|$)/.test(f.path),f.path);
    assert.ok(!/\.test\.|test-fixture|service-test-scheduler/.test(f.path),f.path);
  }
  const [packed]=JSON.parse(run(path.join(path.dirname(process.execPath),'npm'),['pack','--ignore-scripts','--offline','--json','--pack-destination',output],target));
  const tarball=await readFile(path.join(output,packed.filename));
  packages.push({name,version:manifest.version,filename:packed.filename,sha256:sha(tarball),integrity:packed.integrity,files:runtimeFiles});
}
assert.equal((await sourceIdentity()).sourceSha256,source.sourceSha256,'Source changed while packing');
const result={schemaVersion:2,targets:nativeBuilds,...source,packages};
await writeFile(path.join(output,'pack-result.json'),JSON.stringify(result,null,2)+'\n');
await writeFile(path.join(output,'SHA256SUMS'),packages.map(p=>`${p.sha256}  ${p.filename}`).join('\n')+'\n');
console.log(JSON.stringify({output,stage,targets:nativeBuilds,packages:packages.map(({files,...p})=>p)},null,2));
