// Read-only gate. Structural mode cannot authorize publication.
import assert from 'node:assert/strict';
import path from 'node:path';
import { root, json } from './package-common.mjs';
import { targets, validateReceipts } from './native-contract.mjs';
import { validateArchives } from './release-archives.mjs';
const args=process.argv.slice(2);
assert.ok(args.length===0 || (args.length===1 && args[0]==='--structural-only'));
const out=path.join(root,'artifacts'), result=await json(path.join(out,'pack-result.json'));
await validateArchives(out,result);
if(args[0]==='--structural-only') console.log('Structural archive checks passed. Platform acceptance NOT established.');
else {
  validateReceipts(await Promise.all(targets.map(t=>json(path.join(out,`acceptance-${t}.json`)))),result);
  console.log('Both immutable archives and all three native smoke/journey receipts validated. No registry mutation performed.');
}
