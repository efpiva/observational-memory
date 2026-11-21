import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, readdir, mkdir, cp, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
export const root = fileURLToPath(new URL('../', import.meta.url));
export const coreName = '@efpiva/observational-memory', adapterName = '@efpiva/observational-memory-openclaw';
export const sha = b => createHash('sha256').update(b).digest('hex');
export const json = async p => JSON.parse(await readFile(p, 'utf8'));
export const run = (cmd, args, cwd = root) => execFileSync(cmd, args, { cwd, encoding: 'utf8', maxBuffer: 32 * 1048576 });
export async function inventory(dir, base = dir) {
  const rows = [];
  for (const e of (await readdir(dir, { withFileTypes: true })).sort((a,b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0)) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) rows.push(...await inventory(p, base));
    else { assert.ok(e.isFile(), `No packaged symlink: ${p}`); rows.push({ path: path.relative(base, p).split(path.sep).join('/'), sha256: sha(await readFile(p)) }); }
  }
  return rows;
}
export function validateManifest(m, name, directory) {
  assert.equal(m.name, name); assert.match(m.version, /^0\.1\.0-alpha\.[1-9]\d*$/); assert.ok(!m.private);
  assert.equal(m.license, 'MIT'); assert.equal(m.repository.url, 'https://github.com/efpiva/observational-memory.git'); assert.equal(m.repository.directory, directory);
  assert.deepEqual(m.publishConfig, { registry: 'https://registry.npmjs.org/', access: 'public', tag: 'alpha' });
  assert.equal(m.engines.node, '24.22.2'); assert.deepEqual(m.os, ['darwin','linux']); assert.deepEqual(m.cpu, ['arm64','x64']);
  assert.ok(!m.scripts, 'Shipped manifests must not have lifecycle scripts');
  if (name === coreName) {
    const validateTarget = target => {
      if (typeof target === 'string') assert.ok(target === './package.json' || (target.startsWith('./dist/') && !target.split('/').includes('..')), `Invalid shipped export: ${target}`);
      else {
        assert.ok(target && typeof target === 'object' && !Array.isArray(target));
        assert.ok(!Object.hasOwn(target,'development'), 'Shipped exports must omit workspace development conditions');
        for (const value of Object.values(target)) validateTarget(value);
      }
    };
    assert.ok(m.exports && Object.keys(m.exports).length);
    for (const target of Object.values(m.exports)) validateTarget(target);
  }
}
export async function collectNativeLicenses(target) {
  const metadata = JSON.parse(run('cargo', ['+1.95.0','metadata','--locked','--offline','--format-version','1']));
  const supplemental = await json(path.join(root, 'scripts/licenses/provenance.json'));
  const entries = [];
  for (const p of metadata.packages.filter(p => p.source).sort((a,b) => a.name.localeCompare(b.name))) {
    assert.ok(p.source.startsWith('registry+https://github.com/rust-lang/crates.io-index'), 'Public crates.io source only');
    const source = path.dirname(p.manifest_path), out = path.join(target, 'cargo', `${p.name}-${p.version}`);
    await mkdir(out, { recursive: true });
    const files = [];
    for (const e of await readdir(source, { withFileTypes: true })) if (e.isFile() && /^(?:licen[sc]e|copying|copyright|notice|unlicense)(?:[._-]|$)/i.test(e.name)) {
      await cp(path.join(source,e.name), path.join(out,e.name)); files.push(e.name);
    }
    if (p.license_file && !files.includes(p.license_file)) { assert.ok(!p.license_file.includes('..')); await cp(path.join(source,p.license_file), path.join(out,path.basename(p.license_file))); files.push(path.basename(p.license_file)); }
    const supplement = supplemental.find(s => s.name === p.name && s.version === p.version);
    if (supplement) {
      const vcs = await json(path.join(source,'.cargo_vcs_info.json')); assert.equal(vcs.git.sha1, supplement.revision);
      await cp(path.join(root,'scripts/licenses',supplement.file),path.join(out,'LICENSE')); files.push('LICENSE');
    }
    assert.ok(files.length, `Missing full license: ${p.name}@${p.version}`);
    if (p.name === 'unicode-ident') assert.ok(files.includes('LICENSE-UNICODE'));
    if (p.name === 'libsqlite3-sys') {
      const sqlite = await readFile(path.join(source,'sqlite3/sqlite3.c'),'utf8');
      const beginning = sqlite.indexOf('/*\n** 2001 September 15');
      const end = sqlite.indexOf('*/', beginning); assert.ok(beginning > 0 && end > beginning && end < 10000);
      const notice = sqlite.slice(beginning,end+2); assert.match(notice,/author disclaims copyright/); assert.match(notice,/May you do good and not evil/);
      await writeFile(path.join(out,'SQLITE-NOTICE'),notice+'\n'); files.push('SQLITE-NOTICE');
    }
    entries.push({name:p.name,version:p.version,license:p.license,source:p.source,files,...(supplement ? {supplement:supplement.url} : {})});
  }
  const sysroot = run('rustc',['+1.95.0','--print','sysroot']).trim();
  const copyright = await readFile(path.join(sysroot,'share/doc/rust/COPYRIGHT-library.html'));
  assert.ok(copyright.length > 10000, 'Install rust-docs for Rust 1.95.0');
  await mkdir(path.join(target,'rust-1.95.0'),{recursive:true}); await writeFile(path.join(target,'rust-1.95.0/COPYRIGHT-library.html'),copyright);
  await writeFile(path.join(target,'cargo-inventory.json'),JSON.stringify(entries,null,2)+'\n');
  return entries;
}

export async function sourceIdentity() {
const sourceFiles = [];
for (const dir of ['crates','scripts','packages/core/src','packages/openclaw/src','tests','.github/workflows','docs']) for (const f of await inventory(path.join(root,dir))) sourceFiles.push({...f,path:`${dir}/${f.path}`});
for(const f of ['Cargo.lock','Cargo.toml','rust-toolchain.toml','pnpm-lock.yaml','pnpm-workspace.yaml','package.json','.gitignore','README.md','LICENSE','THIRD_PARTY_NOTICES','packages/core/package.json','packages/core/README.md','packages/core/tsconfig.json','packages/core/tsconfig.build.json','packages/openclaw/package.json','packages/openclaw/README.md','packages/openclaw/openclaw.plugin.json','packages/openclaw/tsconfig.json','packages/openclaw/tsconfig.build.json'])sourceFiles.push({path:f,sha256:sha(await readFile(path.join(root,f)))});
return { sourceFiles, sourceSha256: sha(JSON.stringify(sourceFiles)), commit: run("git", ["rev-parse", "HEAD"]).trim() };
}
