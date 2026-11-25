import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { accessSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import type { AdmissionReadRequest, AdmissionReadResult } from "./bridge.ts";

const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const fixturePath = fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture", import.meta.url));
try { accessSync(fixturePath); } catch { throw new Error("Explicitly build om-core --example native_admission_fixture before these tests"); }
const raw = createRequire(import.meta.url)(addonPath) as { readAdmission(input: unknown): Promise<string> };
const binding = loadNativeBinding(addonPath);
function request(databasePath: string): AdmissionReadRequest {
  return { databasePath, advancementId: "full", scope: {
    hostNamespace: "fixture-host", persistenceDomain: "fixture-domain", agentId: "fixture-agent",
    nativeStoreId: "fixture-store", sessionKey: "fixture-key", sessionId: "fixture-session",
    lineageId: "fixture-lineage", nativeGeneration: "fixture-generation", pluginScopeEpoch: "fixture-epoch",
  } };
}
function wire(r: AdmissionReadRequest): string {
  return JSON.stringify({ wireVersion: 1, ...r, scope: { ...r.scope, nativeGeneration: r.scope.nativeGeneration ?? null } });
}
function seed() {
  const dir = mkdtempSync(join(tmpdir(), "om-admission-")); const path = join(dir, "memory.sqlite");
  const child = spawnSync(fixturePath, ["seed", path], { encoding: "utf8" });
  if (child.status !== 0 || child.stdout.trim() !== "SEEDED") {
    rmSync(dir, { recursive: true, force: true }); throw new Error("real core fixture seed failed");
  }
  return { dir, path, clean() { rmSync(dir, { recursive: true, force: true }); } };
}
function ok(value: AdmissionReadResult) {
  assert.equal(value.status, "ok"); if (value.status !== "ok") throw new Error("expected real read"); return value;
}
async function lock(path: string) {
  const child = spawn(fixturePath, ["lock", path], { stdio: ["pipe", "pipe", "pipe"] });
  // Attach all listeners before awaiting readiness, and reap on every path.
  const closed = new Promise<number | null>(resolve => { child.once("close", resolve); child.once("error", () => resolve(-1)); });
  const lines = createInterface({ input: child.stdout });
  const ready = new Promise<void>((resolve, reject) => {
    lines.on("line", line => { if (line === "LOCKED") resolve(); });
    child.once("error", () => reject(new Error("fixture start failed")));
    child.once("close", () => reject(new Error("fixture closed before readiness")));
  });
  child.stdin.on("error", () => { /* Close status below remains authoritative. */ });
  let released = false;
  async function release() {
    if (!released) { released = true; child.stdin.end("release\n"); }
    const code = await closed; lines.close(); assert.equal(code, 0, "exclusive lock fixture must exit cleanly");
  }
  try { await ready; return { release }; }
  catch (error) { child.stdin.end(); await closed; lines.close(); throw error; }
}

test("real core-produced SQLite round-trips complete metadata, optional nulls and lossless counters", async () => {
  const f = seed();
  try {
    const before = readFileSync(f.path); const entries = readdirSync(f.dir);
    const result = ok(await binding.readAdmission(request(f.path)));
    assert.equal(result.revision, "9007199254740994"); assert.ok(result.target);
    assert.equal(result.target.recordedRevision, "9007199254740993");
    assert.deepEqual(result.target.target, {
      advancementId: "full", owner: { engineId: "fixture-engine", pluginId: "fixture-plugin" },
      admission: { logicalTurnId: "logical-turn", role: "user", anchor: {
        agentId: "fixture-agent", nativeStoreId: "fixture-store", sessionKey: "fixture-key", sessionId: "fixture-session",
        nativeGeneration: "fixture-generation", entryId: "user-entry", sequence: "0", effectiveParentId: "prior-entry",
        messagePosition: "0", idempotencyKey: "user-key",
      } },
      terminal: { agentId: "fixture-agent", nativeStoreId: "fixture-store", sessionKey: "fixture-key", sessionId: "fixture-session",
        nativeGeneration: "fixture-generation", entryId: "terminal-entry", sequence: "18446744073709551615",
        effectiveParentId: "user-entry", messagePosition: "9007199254740993", idempotencyKey: "terminal-key" },
      deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: "0123456789abcdef".repeat(4) },
    });
    const nullable = ok(await binding.readAdmission({ ...request(f.path), advancementId: "nullable", scope: { ...request(f.path).scope, nativeGeneration: undefined } }));
    assert.ok(nullable.target); assert.equal(nullable.target.recordedRevision, "9007199254740994");
    assert.equal(nullable.target.target.owner.pluginId, null);
    for (const a of [nullable.target.target.admission.anchor, nullable.target.target.terminal]) {
      for (const key of ["nativeGeneration", "sequence", "messagePosition", "effectiveParentId", "idempotencyKey"] as const) assert.equal(a[key], null);
    }
    const missing = ok(await binding.readAdmission({ ...request(f.path), advancementId: "absent" }));
    assert.equal(missing.revision, "9007199254740994"); assert.equal(missing.target, null);
    for (const key of Object.keys(request(f.path).scope)) {
      assert.deepEqual(await binding.readAdmission({ ...request(f.path), scope: { ...request(f.path).scope, [key]: "wrong" } }),
        { wireVersion: 1, status: "error", code: "SCOPE_NOT_FOUND" });
    }
    assert.deepEqual(readFileSync(f.path), before); assert.deepEqual(readdirSync(f.dir), entries);
    const overwrite = spawnSync(fixturePath, ["seed", f.path], { encoding: "utf8" });
    assert.equal(overwrite.status, 1); assert.equal(overwrite.stderr.trim(), "FIXTURE_FAILURE"); assert.deepEqual(readFileSync(f.path), before);
  } finally { f.clean(); }
});

test("native parsing refuses strict-wire violations, malformed Unicode and bounded input with fixed codes", async () => {
  const f = seed();
  try {
    const r = JSON.parse(wire(request(f.path)));
    const cases: unknown[] = [null, [], { ...r, extra: true }, { ...r, scope: { ...r.scope, extra: true } },
      { ...r, advancementId: null }, { ...r, advancementId: "x".repeat(1025) },
      { ...r, databasePath: "/" + "x".repeat(4096) }, { ...r, databasePath: "relative" },
      { ...r, databasePath: "/bad\0path" }, { ...r, scope: { ...r.scope, nativeGeneration: 1 } },
      { ...r, scope: { ...r.scope, nativeGeneration: "\ud800" } },
      { ...r, scope: Object.fromEntries(Object.entries(r.scope).filter(([key]) => key !== "nativeGeneration")) },
    ];
    for (const input of cases) assert.deepEqual(JSON.parse(await raw.readAdmission(JSON.stringify(input))), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
    assert.deepEqual(JSON.parse(await raw.readAdmission("{")), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
    assert.deepEqual(JSON.parse(await raw.readAdmission(JSON.stringify({ ...r, wireVersion: 2 }))), { wireVersion: 1, status: "error", code: "INCOMPATIBLE_WIRE" });
    for (const input of [42, {}, "x".repeat(32769), "\ud800", "é".repeat(16385)]) {
      assert.throws(() => raw.readAdmission(input), error => error instanceof Error && error.message === "INVALID_REQUEST");
    }
    assert.equal(ok(await binding.readAdmission(request(f.path))).target?.target.advancementId, "full");
  } finally { f.clean(); }
});

test("missing database and unrelated file are failures, never empty success or creation", async () => {
  const f = seed();
  try {
    const missing = join(f.dir, "missing.sqlite"); const before = readdirSync(f.dir);
    assert.deepEqual(await binding.readAdmission(request(missing)), { wireVersion: 1, status: "error", code: "STORAGE_FAILURE" });
    assert.deepEqual(readdirSync(f.dir), before);
    const empty = join(f.dir, "empty.sqlite"); writeFileSync(empty, "");
    assert.deepEqual(await binding.readAdmission(request(empty)), { wireVersion: 1, status: "error", code: "UNRELATED_DATABASE" });
    assert.equal(readFileSync(empty).length, 0);
  } finally { f.clean(); }
});

test("busy admission read refuses while the external lock remains held, without relying on JS unlock", async () => {
  const f = seed(); let held: Awaited<ReturnType<typeof lock>> | undefined;
  try {
    held = await lock(f.path);
    assert.deepEqual(await binding.readAdmission(request(f.path)), { wireVersion: 1, status: "error", code: "STORAGE_FAILURE" });
    await held.release();
    assert.ok(ok(await binding.readAdmission(request(f.path))).target);
  } finally { await held?.release(); f.clean(); }
});

test("more than four owned admission calls have no shared capacity guard or automatic busy retry", async () => {
  const f = seed(); let held: Awaited<ReturnType<typeof lock>> | undefined; const pending: Promise<string>[] = [];
  try {
    held = await lock(f.path);
    for (let i = 0; i < 8; i++) pending.push(raw.readAdmission(wire(request(f.path))));
    for (const reply of await Promise.all(pending)) assert.deepEqual(JSON.parse(reply), { wireVersion: 1, status: "error", code: "STORAGE_FAILURE" });
    await held.release();
    const replies = await Promise.all(Array.from({ length: 8 }, () => raw.readAdmission(wire(request(f.path)))));
    for (const reply of replies) assert.equal(JSON.parse(reply).status, "ok");
    const rejected = await Promise.all(Array.from({ length: 8 }, () => raw.readAdmission("{}")));
    for (const reply of rejected) assert.equal(JSON.parse(reply).code, "INVALID_REQUEST");
    assert.ok(ok(await binding.readAdmission(request(f.path))).target);
  } finally { await held?.release(); await Promise.allSettled(pending); f.clean(); }
});

test("typed wrapper snapshots plain requests, rejects getters/toJSON/classes/Unicode without invoking them", async () => {
  const f = seed();
  try {
    let called = false;
    const getter = { ...request(f.path), get advancementId() { called = true; return "full"; } };
    const toJSON = { ...request(f.path), toJSON() { called = true; return {}; } };
    class Custom { databasePath = f.path; scope = request(f.path).scope; advancementId = "full"; }
    const proxy = new Proxy(request(f.path), { getPrototypeOf() { called = true; return Object.prototype; } });
    for (const invalid of [getter, toJSON, proxy, new Custom(), { ...request(f.path), advancementId: "\ud800" },
      { ...request(f.path), databasePath: "/" + "x".repeat(4096) }, { ...request(f.path), scope: { ...request(f.path).scope, nativeGeneration: null } }]) {
      assert.deepEqual(await binding.readAdmission(invalid as AdmissionReadRequest), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
    }
    assert.equal(called, false);
    const r = request(f.path); const pending = binding.readAdmission(r);
    (r.scope as { agentId: string }).agentId = "changed-after-call";
    assert.ok(ok(await pending).target);
  } finally { f.clean(); }
});

test("reply validation rejects forged binding, bounds, enums, nullability and arbitrary exceptions without leaking", async () => {
  const f = seed();
  try {
    const real = ok(await binding.readAdmission(request(f.path))); assert.ok(real.target);
    const mutate = (change: (r: any) => void) => { const r = structuredClone(real); change(r); return JSON.stringify(r); };
    const replies = ["not JSON", "x".repeat(65537), JSON.stringify({ ...real, wireVersion: 2 }),
      JSON.stringify({ ...real, extra: true }), JSON.stringify({ wireVersion: 1, status: "ok", revision: "0", target: null, code: "oops" }),
      ...["01", "-1", "9223372036854775808", 1].map(revision => JSON.stringify({ ...real, revision })),
      mutate(r => { r.target.recordedRevision = "0"; }), mutate(r => { r.target.recordedRevision = "9223372036854775807"; }),
      mutate(r => { r.target.target.advancementId = "foreign"; }), mutate(r => { r.target.target.admission.role = "assistant"; }),
      mutate(r => { delete r.target.target.owner.pluginId; }), mutate(r => { r.target.target.owner.extra = 1; }),
      mutate(r => { r.target.target.terminal.agentId = "foreign"; }), mutate(r => { r.target.target.terminal.sequence = "18446744073709551616"; }),
      mutate(r => { r.target.target.terminal.sequence = 4; }), mutate(r => { r.target.target.terminal.nativeGeneration = null; }),
      mutate(r => { r.target.target.admission.anchor.sequence = "5"; r.target.target.terminal.sequence = "4"; }),
      mutate(r => { r.target.target.deliveredMessagesDigest.scheme = "sha256"; }),
      mutate(r => { r.target.target.owner.engineId = "\ud800"; }),
      JSON.stringify({ wireVersion: 1, status: "error", code: "protected SQL/path" }),
      JSON.stringify({ wireVersion: 1, status: "error", code: "STORAGE_FAILURE", detail: "protected" }),
    ];
    for (const [index, reply] of replies.entries()) {
      const path = join(f.dir, `reply-${index}.cjs`);
      writeFileSync(path, `module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, createRecorder() {}, getBindingInfo: () => ({apiVersion:36,historicalFragmentWireVersion:1,memoryViewWireVersion:1,workWireVersion:1,runtimeStoreWireVersion:3,stageWireVersion:3,sourceWireVersion:1,coreVersion:'0.1.0',storeSchemaVersion:23,admissionWireVersion:1,recordingWireVersion:1,jsonWireVersion:1}), readAdmission: async () => ${JSON.stringify(reply)} }`);
      assert.deepEqual(await loadNativeBinding(path).readAdmission(request(f.path)), { wireVersion: 1, status: "error", code: "INVALID_REPLY" }, `invalid reply ${index}`);
    }
    for (const [index, expression] of ["throw new Error('protected exception/path')", "throw { get message() { throw new Error('protected getter') } }", "throw new Error('CAPACITY')"].entries()) {
      const path = join(f.dir, `throw-${index}.cjs`);
      writeFileSync(path, `module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, createRecorder() {}, getBindingInfo: () => ({apiVersion:36,historicalFragmentWireVersion:1,memoryViewWireVersion:1,workWireVersion:1,runtimeStoreWireVersion:3,stageWireVersion:3,sourceWireVersion:1,coreVersion:'0.1.0',storeSchemaVersion:23,admissionWireVersion:1,recordingWireVersion:1,jsonWireVersion:1}), readAdmission() { ${expression} } }`);
      assert.deepEqual(await loadNativeBinding(path).readAdmission(request(f.path)), { wireVersion: 1, status: "error", code: index === 2 ? "CAPACITY" : "NATIVE_FAILURE" });
    }
  } finally { f.clean(); }
});
