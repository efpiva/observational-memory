// Exercise the actual archives from an outside-workspace, offline installation.
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, writeFile, readFile } from 'node:fs/promises';
import path from 'node:path';
import { tmpdir } from 'node:os';
import { root, coreName, adapterName, sha, json, run, inventory, validateManifest } from './package-common.mjs';
import { currentNativeTarget } from "../packages/core/src/native-platform.ts";
import { packageIdentities } from "./native-contract.mjs";
import { validateArchives } from "./release-archives.mjs";
const target=currentNativeTarget();
const args=process.argv.slice(2); assert.ok(args.length===0 || (args.length===2 && args[0]==='--output' && path.isAbsolute(args[1])));
const output=args[1]??path.join(root,'artifacts'), result=await json(path.join(output,'pack-result.json'));
await validateArchives(output,result);
const nativeSha256=result.targets[target].sha256;
const scratch=await mkdtemp(path.join(tmpdir(),'observational-memory-smoke-'));
await mkdir(path.join(scratch,'node_modules/@efpiva'),{recursive:true});
const dirs=[];
for(const [i,p] of result.packages.entries()) {
  const archive=path.join(output,p.filename); assert.equal(sha(await readFile(archive)),p.sha256);
  const dir=path.join(scratch,i===0?'core':'adapter');await mkdir(dir);
  run('tar',['-xzf',archive,'--strip-components=1','-C',dir],scratch);
  const files=await inventory(dir); assert.deepEqual(files,p.files,'Exact tarball file inventory');
  const m=await json(path.join(dir,'package.json'));
  validateManifest(m,i===0?coreName:adapterName,i===0?'packages/core':'packages/openclaw');
  for(const name of ['LICENSE','THIRD_PARTY_NOTICES'])assert.ok((await readFile(path.join(dir,name))).length>100);
  if(i===1)assert.equal(m.dependencies[coreName],result.packages[0].version);
  if(i===0) {
    for(const entry of Object.values(m.exports)) if(typeof entry==='object') {
      assert.ok(entry.default.startsWith('./dist/') && entry.types.startsWith('./dist/'));
      assert.ok(files.some(f=>f.path===entry.default.slice(2)) && files.some(f=>f.path===entry.types.slice(2)),'Compiled JS and declarations required');
    }
    const licenses=await json(path.join(dir,'licenses/cargo-inventory.json'));
    assert.equal(licenses.length,54); assert.ok(licenses.some(p=>p.name==='unicode-ident' && p.files.includes('LICENSE-UNICODE')));
    assert.ok(licenses.some(p=>p.name==='libsqlite3-sys' && p.files.includes('SQLITE-NOTICE')));
    assert.ok((await readFile(path.join(dir,'licenses/rust-1.95.0/COPYRIGHT-library.html'))).length>10000);
  }
  for(const f of files) assert.ok(!/(^|\/)(?:src|tests?|fixtures|\.git|\.pi)(\/|$)/.test(f.path) && !/\.test\./.test(f.path),f.path);
  dirs.push(dir);
}
assert.equal(result.packages[0].version,result.packages[1].version);
const npm=path.join(path.dirname(process.execPath),'npm');
await writeFile(path.join(scratch,'package.json'),JSON.stringify({name:'outside-workspace-package-smoke',private:true,type:'module'}));
run(npm,['install','--offline','--ignore-scripts','--no-audit','--no-fund','--package-lock=false',...result.packages.map(p=>path.join(output,p.filename))],scratch);
const probe=`import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { loadPackagedNativeBinding, packagedNativePath } from '${coreName}';
const require=createRequire(import.meta.url);
const sha=b=>createHash('sha256').update(b).digest('hex');
const binding=loadPackagedNativeBinding(), info=binding.getBindingInfo();
assert.equal(info.apiVersion,36);assert.equal(info.storeSchemaVersion,23);assert.equal(info.runtimeStoreWireVersion,3);assert.equal(info.stageWireVersion,3);assert.equal(info.historicalFragmentWireVersion,1);
const inspect=await binding.inspectJson({capturedJson:'{"hello":"雪"}',objectPaths:[],valuePaths:[['hello']]}); assert.deepEqual(inspect,{wireVersion:1,status:'ok',values:['"雪"']});
assert.equal(sha(await readFile(packagedNativePath())),${JSON.stringify(nativeSha256)});
const adapterManifest=require.resolve('${adapterName}/package.json');
const adapterRequire=createRequire(adapterManifest);
const bundledPath=adapterRequire.resolve('${coreName}');
assert.ok(bundledPath.includes('/${adapterName}/node_modules/${coreName}/'));
const bundled=await import(bundledPath);
assert.equal(sha(await readFile(bundled.packagedNativePath())),${JSON.stringify(nativeSha256)});
assert.deepEqual(bundled.loadPackagedNativeBinding().getBindingInfo(),info);
const plugin=await import('${adapterName}');assert.equal(plugin.default.id,'observational-memory');assert.equal(typeof plugin.default.register,'function');
for(const p of ${JSON.stringify(Object.keys((await json(path.join(dirs[0],'package.json'))).exports).filter(s=>s!=='.'&&s!=='./package.json'))}) {
  await import('${coreName}/'+p.slice(2));
  await import(adapterRequire.resolve('${coreName}/'+p.slice(2)));
}
assert.deepEqual(await bundled.loadPackagedNativeBinding().inspectJson({capturedJson:'{"hello":"雪"}',objectPaths:[],valuePaths:[['hello']]}),inspect);
console.log(JSON.stringify({info,plugin:plugin.default.id}));`;
await writeFile(path.join(scratch,'probe.mjs'),probe);
const checks=[];
for(const conditions of [[],['--conditions=development']]) {
  const probeResult=run(process.execPath,[...conditions,'probe.mjs'],scratch);
  checks.push({conditions,result:JSON.parse(probeResult)}); console.log(probeResult);
}
await writeFile(path.join(output,`package-smoke-${target}.json`),JSON.stringify({schemaVersion:2,target,packages:packageIdentities(result),nativeSha256,smoke:{default:'passed',development:'passed',standalone:'passed',bundled:'passed',unicode:'passed'}},null,2)+'\n');
console.log(`Offline exact-archive native smoke passed: ${target}`);
