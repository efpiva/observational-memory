import assert from 'node:assert/strict';
import path from 'node:path';
import { mkdtemp, mkdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { coreName, adapterName, sha, json, run, inventory, validateManifest, sourceIdentity } from './package-common.mjs';
import { targets, validateBuilds } from './native-contract.mjs';
export async function validateArchives(out,result) {
  assert.equal(result.schemaVersion,2); assert.equal(result.packages.length,2);
  assert.ok(!Object.hasOwn(result,'addonSha256'));
  assert.equal(sha(JSON.stringify(result.sourceFiles)),result.sourceSha256,'Source inventory digest');
  const source=await sourceIdentity();
  assert.equal(result.sourceSha256,source.sourceSha256,'Archives must match current source');
  assert.equal(result.commit,source.commit,'Archives must match current commit');
  const builds=validateBuilds(Object.values(result.targets),result);
  assert.deepEqual(result.targets,builds,'Exact target map');
  const scratch=await mkdtemp(path.join(tmpdir(),'om-archive-check-'));
  try {
    const trees=[];
    for (const [i,p] of result.packages.entries()) {
      const name=i===0?coreName:adapterName;
      assert.equal(p.name,name); assert.equal(p.version,result.packages[0].version);
      assert.equal(p.filename,`${name.slice(1).replace('/','-')}-${p.version}.tgz`);
      const archive=path.join(out,p.filename); assert.equal(sha(await readFile(archive)),p.sha256);
      const members=run('tar',['-tzf',archive]).trim().split('\n');
      assert.equal(new Set(members).size,members.length,'Duplicate archive entry');
      for(const f of members) assert.ok(f.startsWith('package/') && !f.split('/').includes('..') && !/(^|\/)(?:\.git|\.pi|tests?|fixtures)(\/|$)/.test(f),'Unsafe archive member');
      const dir=path.join(scratch,String(i)); await mkdir(dir);
      run('tar',['-xzf',archive,'--strip-components=1','-C',dir]);
      assert.deepEqual(await inventory(dir),p.files,'Exact archive inventory');
      const m=await json(path.join(dir,'package.json')); validateManifest(m,name,i===0?'packages/core':'packages/openclaw'); assert.equal(m.version,p.version);
      const core=i===0?dir:path.join(dir,'node_modules',coreName);
      if(i===1) assert.equal(m.dependencies[coreName],result.packages[0].version);
      const native=await inventory(path.join(core,'native'));
      assert.deepEqual(native.map(f=>f.path).sort(),targets.map(t=>`${t}/om-node.node`).sort(),'Exactly three native members');
      for(const f of native) assert.equal(f.sha256,result.targets[f.path.split('/')[0]].sha256);
      const licenses=await json(path.join(core,'licenses/cargo-inventory.json'));
      assert.ok(licenses.length>=54);
      for(const l of licenses) { assert.ok(l.files.length); for(const f of l.files) assert.ok((await readFile(path.join(core,'licenses/cargo',`${l.name}-${l.version}`,f))).length); }
      assert.ok((await readFile(path.join(core,'licenses/rust-1.95.0/COPYRIGHT-library.html'))).length>10000);
      trees.push(await inventory(core));
    }
    assert.deepEqual(trees[1],trees[0],'Bundled core must be byte-identical');
  } finally { await rm(scratch,{recursive:true,force:true}); }
}
