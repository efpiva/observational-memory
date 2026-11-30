import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import type { BindingInfo, NativeBinding } from "./bridge.ts";

const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const info = { apiVersion: 36, historicalFragmentWireVersion: 1, memoryViewWireVersion: 1, workWireVersion: 1, runtimeStoreWireVersion: 3, stageWireVersion: 3, sourceWireVersion: 1, coreVersion: "0.1.0", storeSchemaVersion: 23, admissionWireVersion: 1, recordingWireVersion: 1, jsonWireVersion: 1 };

test("real addon reports API 36, schema 23 and runtime wire 3 and stage wire 3 through the typed loader", () => {
  const manifest = readFileSync(new URL("../../../Cargo.toml", import.meta.url), "utf8");
  const coreVersion = /^version = "([^"]+)"$/m.exec(manifest)?.[1];
  assert.ok(coreVersion);
  const binding: NativeBinding = loadNativeBinding(addonPath);
  const actual: BindingInfo = binding.getBindingInfo();
  assert.deepEqual(actual, { ...info, coreVersion });
  assert.deepEqual(Object.keys(binding), ["runtimeStore", "getBindingInfo", "createWorkCoordinator", "createRecorder", "createMaintenanceRecorder", "planHistoricalFragments", "renderHistoricalFragment", "inspectJson", "prepareSourceFields", "prepareStageCandidate", "prepareInstalledObserverCandidate", "prepareInstalledReflectorCandidate", "prepareInstalledMaintenanceCandidate", "prepareMaintenanceCandidate", "renderCurrentMemory", "renderOwnerCurrentMemory", "selectOwnerMemoryOrientation", "compareOwnerMaintenance", "compareMaintenance", "compareProjectionCost", "selectMemoryOrientation", "readAdmission"]);
});
test("loader rejects relative, absent and unloadable addons without leaking paths or exceptions", () => {
  assert.throws(() => loadNativeBinding("relative.node"), /^Error: NATIVE_LOAD_FAILURE$/);
  const dir = mkdtempSync(join(tmpdir(), "om-binding-load-"));
  try {
    assert.throws(() => loadNativeBinding(join(dir, "missing.node")), /^Error: NATIVE_LOAD_FAILURE$/);
    const path = join(dir, "invalid.node"); writeFileSync(path, "not an addon");
    assert.throws(() => loadNativeBinding(path), /^Error: NATIVE_LOAD_FAILURE$/);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
test("loader binds the work factory and returned synchronous method to their actual receivers", () => {
  const dir = mkdtempSync(join(tmpdir(), "om-work-loader-"));
  try {
    const path = join(dir, "work.cjs");
    writeFileSync(path, `const addon = module.exports = {
      prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {},
      getBindingInfo: () => (${JSON.stringify(info)}),
      createWorkCoordinator(wire) {
        if (this !== addon || wire !== '{"wireVersion":1,"maxWorkers":"6"}') throw new Error('wrong factory receiver/input');
        const owner = { command(request) {
          if (this !== owner || JSON.parse(request).operation !== 'close') throw new Error('wrong command receiver/input');
          return '{"wireVersion":1,"status":"ok","operation":"close","liveCount":0,"pendingCount":0,"attempts":[]}';
        } }; return owner;
      }
    };`);
    const result = loadNativeBinding(path).createWorkCoordinator(6);
    assert.equal(result.status, "ok");
    if (result.status === "ok") assert.deepEqual(result.coordinator.close(), { wireVersion: 1, status: "ok", operation: "close", liveCount: 0, pendingCount: 0, attempts: [] });
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
test("loader uses one captured recorder factory and receiver for extraction and maintenance", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-recorder-loader-"));
  try {
    const path = join(dir, "recorder.cjs");
    writeFileSync(path, `const addon = module.exports = {
      prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createWorkCoordinator() {},
      getBindingInfo: () => (${JSON.stringify(info)}), calls: [],
      createRecorder(wire) {
        if (this !== addon) throw new Error('wrong receiver');
        this.calls.push(JSON.parse(wire));
        return { abandon() {}, registerFullReads() {}, preflight() {}, submit() {}, finish: async () => ({reply:'{"wireVersion":1,"status":"no_submission"}',recorder:null}) };
      }
    };`);
    const binding = loadNativeBinding(path);
    const scope = { hostNamespace: "host", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", pluginScopeEpoch: "epoch" };
    const { createRequire } = await import("node:module");
    const control = createRequire(import.meta.url)(path);
    control.createRecorder = () => { throw new Error("must use captured factory"); };
    const extraction = await binding.createRecorder({ scope, stage: "observer", references: [] });
    const maintenance = await binding.createMaintenanceRecorder({ scope, stage: "reflection_maintenance", references: [] });
    assert.equal(extraction.status, "created"); assert.equal(maintenance.status, "created");
    if (extraction.status === "created") { assert.equal("registerFullReads" in extraction.recorder, false); extraction.recorder.abandon(); }
    if (maintenance.status === "created") maintenance.recorder.abandon();
    assert.deepEqual(control.calls.map((r: any) => r.stage), ["observer", "reflection_maintenance"]);
    assert.equal(control.calls[1].wireVersion, 1);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
test("maintenance candidates use captured legacy/installed receivers without a caller-owned recorder factory", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-maintenance-loader-"));
  try {
    const path = join(dir, "candidate.cjs");
    writeFileSync(path, `const addon = module.exports = {
      prepareMemoryView(wire) {
        if (this !== addon || JSON.parse(wire).operation !== 'maintenance_candidate') throw Error('wrong receiver/operation');
        return '{"wireVersion":1,"status":"error","code":"CANNOT_FIT"}';
      },
      prepareInstalledMaintenanceCandidate(wire) { if (this !== addon || JSON.parse(wire).stage !== 'installed_maintenance') throw Error('wrong receiver/stage'); throw Error('CANNOT_FIT'); },
      prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, runtimeStoreCommand() { throw Error('no store'); }, createRecorder() { throw Error('no retained recorder'); },
      prepareStageCandidate() { throw Error('not extraction'); }, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createWorkCoordinator() {},
      getBindingInfo: () => (${JSON.stringify(info)})
    };`);
    const binding = loadNativeBinding(path), { createRequire } = await import("node:module");
    createRequire(import.meta.url)(path).prepareMemoryView = () => { throw Error("must use captured method"); };
    createRequire(import.meta.url)(path).prepareInstalledMaintenanceCandidate = () => { throw Error("must use captured constructor"); };
    const scope = { hostNamespace: "host", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
    assert.deepEqual(await binding.prepareMaintenanceCandidate({ snapshot: { scope, processingStart: "0", cut: "0", viewVersion: "0", active: [] }, bodies: [], recordKind: "observation", classificationMode: "not_configured", pressureTokens: "2", targetTokens: "1", maxCandidates: 0, maxCandidateTextBytes: 0, maxOrientationRecords: 0, maxOrientationTextBytes: 0, maxOutputBytes: 2097152 }), { wireVersion: 1, status: "error", code: "CANNOT_FIT" });
    const { nativeGeneration: _generation, ...owner } = scope;
    assert.deepEqual(await binding.prepareInstalledMaintenanceCandidate({ stage: "installed_maintenance", snapshot: { owner, window: "1", cut: "0", viewVersion: "0", active: [] }, bodies: [], recordKind: "observation", classificationMode: "not_configured", pressureTokens: "2", targetTokens: "1", maxCandidates: 0, maxCandidateTextBytes: 0, maxOrientationRecords: 0, maxOrientationTextBytes: 0, maxOutputBytes: 2097152 }), { wireVersion: 1, status: "error", code: "CANNOT_FIT" });
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
test("loader refuses worker-only API 33 with otherwise compatible metadata and callable exports", () => {
  const dir = mkdtempSync(join(tmpdir(), "om-worker-only-loader-"));
  try {
    const path = join(dir, "worker-only.cjs");
    writeFileSync(path, `module.exports = {
      prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate(){},historicalFragmentCommand(){},prepareMemoryView(){},createWorkCoordinator(){},runtimeStoreCommand(){},prepareStageCandidate(){},prepareSourceFields(){},inspectJson(){},readAdmission(){},createRecorder(){},
      getBindingInfo: () => (${JSON.stringify({ ...info, apiVersion: 33 })})
    };`);
    assert.throws(() => loadNativeBinding(path), /^Error: INCOMPATIBLE_BINDING$/);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
test("loader refuses missing functions, extra fields, malformed versions and thrown calls using fixed errors", () => {
  const dir = mkdtempSync(join(tmpdir(), "om-binding-invalid-"));
  const cases: [string, string][] = [
    ["module.exports = {}", "NATIVE_LOAD_FAILURE"],
    ["module.exports = { getBindingInfo: () => ({}), readAdmission: 1 }", "NATIVE_LOAD_FAILURE"],
    ["module.exports = { readAdmission() {} }", "NATIVE_LOAD_FAILURE"],
    ["throw new Error('protected module failure')", "NATIVE_LOAD_FAILURE"],
    ["module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo() { throw new Error('protected call failure') } }", "INCOMPATIBLE_BINDING"],
    [`module.exports = { prepareMemoryView() {}, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { prepareMemoryView: 1, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { get createWorkCoordinator() { throw new Error('must not invoke') }, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
    [`module.exports = { readAdmission() {}, getBindingInfo: () => (${JSON.stringify(info)}) }`, "NATIVE_LOAD_FAILURE"],
  ];
  const required = `historicalFragmentCommand(){},prepareMemoryView(){},createWorkCoordinator(){},runtimeStoreCommand(){},prepareStageCandidate(){},prepareSourceFields(){},inspectJson(){},readAdmission(){},createRecorder(){},getBindingInfo:()=>(${JSON.stringify(info)})`;
  cases.push([`module.exports={${required}}`,"NATIVE_LOAD_FAILURE"],
    [`module.exports={${required},prepareInstalledReflectorCandidate(){}}`,"NATIVE_LOAD_FAILURE"],
    [`module.exports={${required},prepareInstalledReflectorCandidate(){},get prepareInstalledMaintenanceCandidate(){throw Error('must not invoke')}}`,"NATIVE_LOAD_FAILURE"],
    [`module.exports={${required},prepareInstalledMaintenanceCandidate(){},get prepareInstalledReflectorCandidate(){throw Error('must not invoke')}}`,"NATIVE_LOAD_FAILURE"]);
  for (const value of [null, {}, { ...info, apiVersion: 35 }, { ...info, apiVersion: 34 }, { ...info, apiVersion: 32 }, { ...info, apiVersion: 31 }, { ...info, apiVersion: 29 }, { ...info, apiVersion: 28 }, { ...info, runtimeStoreWireVersion: 2 }, ...[15, 16, 17, 18, 19, 20, 21, 22, 24, "23", undefined].map(storeSchemaVersion => ({ ...info, storeSchemaVersion })), { ...info, memoryViewWireVersion: undefined }, { ...info, memoryViewWireVersion: 2 }, { ...info, apiVersion: 16 }, { ...info, apiVersion: 17 }, { ...info, apiVersion: 18 }, { ...info, apiVersion: 19 }, { ...info, apiVersion: 20 }, { ...info, apiVersion: 21 }, { ...info, apiVersion: 22 }, { ...info, apiVersion: 23 }, { ...info, apiVersion: 24 }, { ...info, apiVersion: 25 }, { ...info, apiVersion: 26 }, { ...info, apiVersion: 27 }, { ...info, storeSchemaVersion: 14 }, { ...info, historicalFragmentWireVersion: undefined }, { ...info, historicalFragmentWireVersion: 2 }, { ...info, storeSchemaVersion: 12 }, { ...info, storeSchemaVersion: 13 }, { ...info, storeSchemaVersion: 11 }, { ...info, workWireVersion: undefined }, { ...info, workWireVersion: 2 }, { ...info, apiVersion: 1 }, { ...info, apiVersion: 2 }, { ...info, apiVersion: 3 }, { ...info, apiVersion: 4 }, { ...info, apiVersion: 5 }, { ...info, apiVersion: 6 }, { ...info, apiVersion: 7 }, { ...info, apiVersion: 8 }, { ...info, apiVersion: 9 }, { ...info, apiVersion: 10 }, { ...info, apiVersion: 11 }, { ...info, apiVersion: 12 }, { ...info, apiVersion: 12, storeSchemaVersion: 8 }, { ...info, apiVersion: 13 }, { ...info, apiVersion: 14 }, { ...info, apiVersion: 15, storeSchemaVersion: 10 }, { ...info, apiVersion: "16" }, { ...info, runtimeStoreWireVersion: undefined }, { ...info, runtimeStoreWireVersion: 1 }, { ...info, apiVersion: 30 }, { ...info, stageWireVersion: 1 }, { ...info, stageWireVersion: 2 }, { ...info, stageWireVersion: undefined }, { ...info, sourceWireVersion: 2 }, { ...info, sourceWireVersion: undefined }, { ...info, jsonWireVersion: 2 }, { ...info, jsonWireVersion: undefined },
    { ...info, storeSchemaVersion: 2 }, { ...info, storeSchemaVersion: 3 }, { ...info, storeSchemaVersion: 4 }, { ...info, storeSchemaVersion: 5 }, { ...info, storeSchemaVersion: 6 }, { ...info, storeSchemaVersion: 7 }, { ...info, storeSchemaVersion: 8 }, { ...info, storeSchemaVersion: 9 }, { ...info, storeSchemaVersion: 10 }, { ...info, admissionWireVersion: 2 },
    { ...info, recordingWireVersion: 2 }, { ...info, recordingWireVersion: undefined },
    { ...info, coreVersion: 1 }, { ...info, coreVersion: "garbage" },
    { ...info, coreVersion: "1.0.0-01" }, { ...info, coreVersion: "1.0.0\n" },
    { ...info, extra: true }]) {
    cases.push([`module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate() {}, historicalFragmentCommand() {}, prepareMemoryView() {}, createWorkCoordinator() {}, runtimeStoreCommand() {}, prepareStageCandidate() {}, prepareSourceFields() {}, inspectJson() {}, readAdmission() {}, createRecorder() {}, getBindingInfo: () => (${JSON.stringify(value)}) }`, "INCOMPATIBLE_BINDING"]);
  }
  try {
    for (const [index, [source, code]] of cases.entries()) {
      const path = join(dir, `${index}.cjs`); writeFileSync(path, source);
      assert.throws(() => loadNativeBinding(path), error => error instanceof Error && error.message === code && error.cause === undefined);
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
