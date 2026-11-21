// Invoked only by the approved main-branch manual workflow, never by pack/smoke.
import assert from 'node:assert/strict';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { root, json } from './package-common.mjs';
assert.equal(process.env.GITHUB_ACTIONS,'true');
assert.equal(process.env.GITHUB_EVENT_NAME,'workflow_dispatch');
assert.equal(process.env.GITHUB_REF,'refs/heads/main');
assert.equal(process.env.GITHUB_REPOSITORY,'efpiva/observational-memory');
execFileSync(process.execPath,['scripts/validate-release.mjs'],{cwd:root,stdio:'inherit'});
const result=await json(path.join(root,'artifacts/pack-result.json'));
const npm=path.join(path.dirname(process.execPath),'npm');
for(const p of result.packages) {
  console.log(`Publishing verified ${p.name}@${p.version}. A failure or uncertain result requires human reconciliation, not a retry.`);
  execFileSync(npm,['publish',path.join(root,'artifacts',p.filename),'--access','public','--tag','alpha','--registry=https://registry.npmjs.org/','--provenance','--ignore-scripts','--fetch-retries=0'],{cwd:root,stdio:'inherit'});
  console.log(`npm reported success for ${p.name}@${p.version}; independent registry readback remains required.`);
}
