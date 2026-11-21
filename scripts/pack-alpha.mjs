#!/usr/bin/env node
// Offline local packaging. No build, download, installation or publication.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { cp, mkdir, mkdtemp, readFile, realpath, readdir, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { root, coreName, adapterName, sha, json, run, inventory, validateManifest, collectNativeLicenses } from './package-common.mjs';
const args = process.argv.slice(2);
assert.ok(args.length === 0 || (args.length === 2 && args[0] === '--output' && path.isAbsolute(args[1])), 'Use --output ABS');
assert.equal(process.version,'v24.22.2'); assert.equal(process.platform,'darwin'); assert.equal(process.arch,'arm64');
const output = args[1] ?? path.join(root,'artifacts'); await mkdir(output,{recursive:true});
const stage = await mkdtemp(path.join(tmpdir(),'observational-memory-pack-'));
const addon = path.join(root,'packages/core/native/om-node.node'), addonSha256 = sha(await readFile(addon));
const info = createRequire(import.meta.url)(addon).getBindingInfo();
assert.equal(info.apiVersion,24); assert.equal(info.storeSchemaVersion,12); assert.equal(info.runtimeStoreWireVersion,2);
assert.equal((await json(path.join(root,'artifacts/native-build.json'))).sha256,addonSha256,'Require inspected matching fresh build');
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
    await mkdir(path.join(target,'native')); await cp(addon,path.join(target,'native/om-node.node'));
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
  packages.push({name,version:manifest.version,filename:packed.filename,sha256:sha(tarball),integrity:packed.integrity,addonSha256,files:runtimeFiles});
}
const sourceFiles = [];
for (const dir of ['crates','scripts','packages/core/src','packages/openclaw/src','tests','.github/workflows','docs']) for (const f of await inventory(path.join(root,dir))) sourceFiles.push({...f,path:`${dir}/${f.path}`});
for(const f of ['Cargo.lock','Cargo.toml','rust-toolchain.toml','pnpm-lock.yaml','pnpm-workspace.yaml','package.json','.gitignore','README.md','LICENSE','THIRD_PARTY_NOTICES','packages/core/package.json','packages/core/README.md','packages/core/tsconfig.json','packages/core/tsconfig.build.json','packages/openclaw/package.json','packages/openclaw/README.md','packages/openclaw/openclaw.plugin.json','packages/openclaw/tsconfig.json','packages/openclaw/tsconfig.build.json'])sourceFiles.push({path:f,sha256:sha(await readFile(path.join(root,f)))});
const result={schemaVersion:1,addonSha256,info,sourceSha256:sha(JSON.stringify(sourceFiles)),sourceFiles,packages};
await writeFile(path.join(output,'pack-result.json'),JSON.stringify(result,null,2)+'\n');
await writeFile(path.join(output,'SHA256SUMS'),packages.map(p=>`${p.sha256}  ${p.filename}`).join('\n')+'\n');
console.log(JSON.stringify({output,stage,addonSha256,packages:packages.map(({files,...p})=>p)},null,2));
