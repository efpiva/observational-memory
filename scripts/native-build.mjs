// Build-time only. Runtime loading never downloads or compiles an addon.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdirSync, readFileSync, writeFileSync, realpathSync } from 'node:fs';
import { createRequire } from 'node:module';
import { homedir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { sha, sourceIdentity } from './package-common.mjs';
import { nativeTarget } from './native-contract.mjs';
const root = realpathSync(fileURLToPath(new URL('../', import.meta.url)));
const target = nativeTarget();
assert.equal(process.version, 'v24.22.2');
const run = (cmd, args, extra = {}) => execFileSync(cmd, args, { cwd: root, encoding: 'utf8', ...extra });
assert.match(run('rustc', ['+1.95.0', '--version']), /^rustc 1\.95\.0 /);
// This is an actual host build, never a cross-target compilation.
const hostTriple = run('rustc',['+1.95.0','-vV']).match(/^host: (.+)$/m)?.[1];
assert.equal(hostTriple, {'darwin-arm64':'aarch64-apple-darwin','linux-x64-gnu':'x86_64-unknown-linux-gnu','linux-arm64-gnu':'aarch64-unknown-linux-gnu'}[target]);
assert.ok(!process.env.CARGO_BUILD_TARGET || process.env.CARGO_BUILD_TARGET === hostTriple, 'No cross compilation');
const cargoHomeInput = path.resolve(process.env.CARGO_HOME ?? path.join(homedir(), '.cargo'));
const cargoHome = realpathSync(cargoHomeInput);
const sysroot = run('rustc', ['+1.95.0', '--print', 'sysroot']).trim();
// Cargo may pass the lexical home path even when that home is a symlink.
const remaps = [[root, '/build/observational-memory'], [cargoHomeInput, '/build/cargo'], [cargoHome, '/build/cargo'], [sysroot, '/build/rust'], [realpathSync(sysroot), '/build/rust']];
const flags = [...(process.env.CARGO_ENCODED_RUSTFLAGS?.split('\x1f') ?? []), ...remaps.map(([from,to]) => `--remap-path-prefix=${from}=${to}`)];
// Release provenance must not inherit compiler-wrapper path rewrites or cached
// objects produced before these remaps. These settings affect this child only.
const env = { ...process.env, CARGO_ENCODED_RUSTFLAGS: flags.join('\x1f'),
  RUSTC_WRAPPER: '', RUSTC_WORKSPACE_WRAPPER: '', CARGO_TARGET_DIR: path.join(root,'.native/build',target) };
const before = await sourceIdentity();
const messages = run('cargo', ['+1.95.0', 'build', '--locked', '--release', '-p', 'om-node', '--message-format=json-render-diagnostics'], { env, stdio: ['inherit','pipe','inherit'], maxBuffer: 16 * 1048576 });
const artifact = messages.trim().split('\n').map(l => JSON.parse(l)).find(m => m.reason === 'compiler-artifact' && m.target.name === 'om_node' && m.target.crate_types.includes('cdylib'))?.filenames.find(f => f.endsWith(process.platform === 'darwin' ? '.dylib' : '.so'));
assert.ok(artifact, 'Cargo addon output missing');
const dir = path.join(root,'artifacts/native',target);
mkdirSync(dir,{recursive:true}); mkdirSync(path.join(root,'.native'),{recursive:true});
const addon = path.join(dir,'om-node.node'); copyFileSync(artifact,addon);
let linkage;
if (process.platform === 'darwin') {
  run('install_name_tool',['-id','@rpath/om-node.node',addon]); run('codesign',['--force','--sign','-',addon]);
  run('codesign',['--verify','--strict',addon]);
  const lines=run('otool',['-L',addon]).trim().split('\n').slice(1).map(l=>l.trim());
  assert.ok(lines.some(l=>l.startsWith('@rpath/om-node.node ')));
  for(const l of lines) assert.ok(/^(@rpath\/om-node\.node|\/usr\/lib\/|\/System\/Library\/)/.test(l),'Unexpected Mach-O linkage');
  linkage={format:'Mach-O',architecture:run('lipo',['-archs',addon]).trim(),dependencies:lines};
  assert.equal(linkage.architecture,'arm64');
} else {
  const header=run('readelf',['-h',addon]);
  const machine=header.match(/^\s*Machine:\s*(.+)$/m)?.[1];
  assert.equal(machine,target==='linux-x64-gnu'?'Advanced Micro Devices X86-64':'AArch64');
  assert.match(header,/Class:\s+ELF64/); assert.match(header,/Type:\s+DYN/);
  const dynamic=run('readelf',['-d',addon]);
  const needed=[...dynamic.matchAll(/\(NEEDED\).*\[([^\]]+)\]/g)].map(m=>m[1]);
  for(const lib of needed) assert.ok(/^(?:lib(?:c|m|dl|pthread|rt)\.so\.[0-9]+|libgcc_s\.so\.1|ld-linux-(?:x86-64|aarch64)\.so\.[0-9]+)$/.test(lib),'Unexpected ELF dependency');
  assert.ok(!/\((?:RPATH|RUNPATH)\)/.test(dynamic),'No ELF RPATH/RUNPATH');
  const versions=[...new Set([...run('readelf',['--version-info',addon]).matchAll(/\bGLIBC_([0-9]+\.[0-9]+(?:\.[0-9]+)?)/g)].map(m=>m[1]))].sort();
  assert.ok(versions.length,'Missing glibc symbol evidence');
  for(const v of versions) { const [major,minor,patch=0]=v.split('.').map(Number); assert.ok(major<2 || (major===2 && (minor<35 || (minor===35 && patch===0))),'ELF requires glibc newer than 2.35'); }
  linkage={format:'ELF',architecture:machine,needed,rpath:[],glibcSymbols:versions};
}
const strings=run('strings',['-a',addon],{maxBuffer:32*1048576});
for(const prefix of [root,cargoHome,homedir(),'/Users/','/opt/','/home/','/private/tmp/','/private/var/']) assert.ok(!strings.includes(prefix),`Private native path: ${prefix}`);
const binding=createRequire(import.meta.url)(addon), info=binding.getBindingInfo();
assert.equal(info.apiVersion,36); assert.equal(info.storeSchemaVersion,23); assert.equal(info.runtimeStoreWireVersion,3); assert.equal(info.historicalFragmentWireVersion,1); assert.equal(info.stageWireVersion,3);
assert.equal(typeof binding.historicalFragmentCommand,'function');
const inspected=JSON.parse(await binding.inspectJson(JSON.stringify({wireVersion:1,capturedJson:'{"hello":"雪🌿"}',objectPaths:[],valuePaths:[['hello']]})));
assert.equal(inspected.status,'ok'); assert.deepEqual(inspected.values,['"雪🌿"']);
copyFileSync(addon,path.join(root,'.native/om-node.node'));
run('cargo',['+1.95.0','build','--locked','-p','om-core','--example','native_admission_fixture'],{stdio:'inherit'});
const after=await sourceIdentity(); assert.equal(after.sourceSha256,before.sourceSha256,'Source changed during build'); assert.equal(after.commit,before.commit);
const evidence={schemaVersion:2,target,sha256:sha(readFileSync(addon)),info,linkage,privatePathScan:'passed',unicodeOperation:'passed',rust:'1.95.0',sourceSha256:before.sourceSha256,commit:before.commit};
writeFileSync(path.join(dir,'build.json'),JSON.stringify(evidence,null,2)+'\n');
console.log(JSON.stringify(evidence,null,2));
