import assert from 'node:assert/strict';
export const targets = Object.freeze(['darwin-arm64','linux-x64-gnu','linux-arm64-gnu']);
export function nativeTarget(platform = process.platform, arch = process.arch) {
  const target = platform === 'darwin' && arch === 'arm64' ? 'darwin-arm64'
    : platform === 'linux' && ['x64','arm64'].includes(arch) ? `linux-${arch}-gnu` : undefined;
  assert.ok(target, 'Unsupported native build target'); return target;
}
export function validateBuilds(builds, source) {
  assert.equal(builds.length, targets.length, 'All three native builds required');
  const map = {};
  for (const b of builds) {
    assert.equal(b.schemaVersion,2);
    assert.ok(targets.includes(b.target), 'Unknown native target');
    assert.ok(!Object.hasOwn(map,b.target), 'Duplicate native target');
    assert.equal(b.sourceSha256, source.sourceSha256, 'Mixed/stale source build');
    assert.equal(b.commit, source.commit, 'Mixed commit build');
    assert.match(b.sha256, /^[a-f0-9]{64}$/);
    assert.equal(b.info.apiVersion,36); assert.equal(b.info.storeSchemaVersion,23); assert.equal(b.info.runtimeStoreWireVersion,3); assert.equal(b.info.stageWireVersion,3); assert.equal(b.info.historicalFragmentWireVersion,1);
    assert.equal(b.privatePathScan,'passed'); assert.equal(b.unicodeOperation,'passed');
    if (Object.keys(map).length) assert.deepEqual(b.info,Object.values(map)[0].info,'Binding info must match across targets');
    map[b.target] = b;
  }
  assert.deepEqual(Object.keys(map).sort(), [...targets].sort());
  return map;
}
export const packageIdentities = result => result.packages.map(({name,version,sha256})=>({name,version,sha256}));
export const criterionStatuses = Object.freeze({A1:'passed',A2:'connected_publication_passed',A3:'manual_compact_delivery_and_preservation_passed',A4:'exact_recall_and_foreign_passed',A5:'passed',A6:'native_fallback_and_raw_preservation_passed',A7:'install_config_disable_remove_passed'});
export function validateReceipt(receipt, result, target) {
  assert.equal(receipt.schemaVersion,2); assert.equal(receipt.target,target);
  assert.ok(targets.includes(target)); assert.deepEqual(receipt.packages,packageIdentities(result));
  assert.equal(receipt.nativeSha256,result.targets[target].sha256);
  assert.deepEqual(receipt.smoke,{default:'passed',development:'passed',standalone:'passed',bundled:'passed',unicode:'passed'});
  assert.deepEqual(receipt.criteria,criterionStatuses);
  assert.deepEqual(receipt.cleanup,{forced:false,childrenClosed:true,groupsEmpty:true,serverClosed:true});
}
export function validateReceipts(receipts,result) {
  assert.equal(receipts.length,targets.length,'All three platform receipts required');
  const seen = new Set();
  for (const r of receipts) { assert.ok(!seen.has(r.target),'Duplicate receipt target'); seen.add(r.target); validateReceipt(r,result,r.target); }
  assert.deepEqual([...seen].sort(),[...targets].sort());
}
