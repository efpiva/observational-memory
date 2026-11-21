import { readdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
const walk = dir => readdirSync(dir, { withFileTypes: true }).flatMap(e => e.isDirectory() ? walk(`${dir}/${e.name}`) : e.name.endsWith('.test.ts') ? [`${dir}/${e.name}`] : []);
const result = spawnSync(process.execPath, ['--conditions=development', '--test', ...walk('packages/core/src'), ...walk('packages/openclaw/src'), 'tests/host/alpha/fixture.test.mjs', 'scripts/native-contract.test.mjs'], { stdio: 'inherit' });
if (result.error) throw result.error;
process.exitCode = result.status ?? 1;
