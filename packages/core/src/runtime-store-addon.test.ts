import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "./test-fixtures/sqlite-subprocess.ts";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { createRuntimeStore } from "./runtime-store.ts";
import type { AcquireRequest, CaptureRequest, RuntimeResult, RuntimeScope, ObserverInput, MemoryRecord, RecordBoundRequest } from "./runtime-store.ts";

const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const fixturePath = fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture", import.meta.url));
const binding = loadNativeBinding(addonPath);
const raw = createRequire(import.meta.url)(addonPath) as { runtimeStoreCommand(input: unknown, diagnostic?: unknown): Promise<string> };
function ok<T>(r: RuntimeResult<T>) { assert.equal(r.status, "ok"); if (r.status !== "ok") throw new Error("expected persistence success"); return r; }
function error(code: string) { return { wireVersion: 3, status: "error", code }; }
function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "om-runtime-store-")); const databasePath = join(dir,"memory.sqlite");
  const acquire: AcquireRequest = { databasePath, locator: { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" }, nativeGeneration: null };
  return { dir, databasePath, acquire, clean() { rmSync(dir,{recursive:true,force:true}); } };
}
function capture(databasePath: string, scope: RuntimeScope, advancementId = "A", messagesJson = '[ {"role":"user","content":[{"type":"text","text":"exact é"}],"opaque":true} ]'): CaptureRequest {
  const anchor = { agentId: scope.agentId, nativeStoreId: scope.nativeStoreId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, nativeGeneration: scope.nativeGeneration, entryId: "entry", sequence: "18446744073709551615", effectiveParentId: null, messagePosition: "9007199254740993", idempotencyKey: null };
  return { databasePath, scope: { ...scope }, captureFormat: "delivered-messages-json-v1", messagesJson, target: { advancementId, owner: { engineId: "engine", pluginId: null }, admission: { anchor: { ...anchor }, logicalTurnId: "logical", role: "user" }, terminal: { ...anchor }, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex") } } };
}

test("actual addon acquire diagnostics allow existing scope under a reserved writer and retain creation refusal", { timeout: 15_000 }, async t => {
  const f = fixture();
  let child: ReturnType<typeof spawn> | undefined, closed: Promise<unknown> | undefined;
  let lines: ReturnType<typeof createInterface> | undefined;
  try {
    const events: unknown[] = [], store = loadNativeBinding(addonPath, event => events.push(event)).runtimeStore;
    const scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    const seed = capture(f.databasePath, scope, "seed"); ok(await store.capture(seed));
    const prior = ok(await store.read({ ...scoped, advancementId: "seed" })).result;
    const checkpoint = ok(await store.readCheckpoint(scoped)).result, bytes = readFileSync(f.databasePath);
    child = spawn(fixturePath, ["reserved", f.databasePath], { stdio: ["pipe", "pipe", "pipe"], signal: t.signal });
    closed = new Promise((resolve, reject) => { child!.once("close", (code, signal) => code === 0 && signal === null ? resolve(code) : reject(Error("obstruction fixture failed"))); child!.once("error", reject); });
    lines = createInterface({ input: child.stdout! });
    await Promise.race([new Promise<void>((resolve, reject) => { lines!.on("line", line => { if (line === "LOCKED") resolve(); }); child!.once("error", reject); }), closed.then(() => { throw Error("fixture closed before ready"); })]);
    const wire = JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: { operation: "acquire", locator: f.acquire.locator, nativeGeneration: null } });
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(wire)), { wireVersion: 3, status: "ok", operation: "acquire", scope, result: null });
    assert.deepEqual(ok(await store.acquire(f.acquire)).scope, scope);
    assert.deepEqual(events, [], "existing acquisition emits no refusal diagnostics");
    const creating = { ...f.acquire, nativeGeneration: "new" };
    assert.deepEqual(await store.acquire(creating), error("STORAGE_FAILURE"));
    const native = { version: 1, layer: "native", operation: "acquire", site: "acquire_execution", sqliteCode: 5, phase: "schema_begin" };
    assert.deepEqual(events, [native, { version: 1, layer: "typescript", operation: "acquire", site: "reply_refused", code: "STORAGE_FAILURE" }]);
    assert.deepEqual(readFileSync(f.databasePath), bytes);
    child.stdin!.end("release\n"); await closed; lines.close();
    assert.deepEqual(ok(await store.acquire(f.acquire)).scope, scope);
    assert.deepEqual(ok(await store.read({ ...scoped, advancementId: "seed" })).result, prior);
    assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, checkpoint);
    assert.equal(ok(await store.capture(seed)).result.outcome, "duplicate"); assert.equal(events.length, 2);
    const created = ok(await store.acquire(creating)).scope;
    assert.equal(created.persistenceDomain, scope.persistenceDomain); assert.equal(created.lineageId, scope.lineageId);
    assert.equal(created.pluginScopeEpoch, scope.pluginScopeEpoch); assert.equal(created.nativeGeneration, "new");
    assert.deepEqual(ok(await store.acquire(creating)).scope, created);
    assert.deepEqual(ok(await store.readCheckpoint({ databasePath: f.databasePath, scope: created })).result, { start: "0", current: "0" });
    assert.equal(events.length, 2, "explicit post-release creation and reacquire emit no diagnostics");
  } finally {
    if (child?.stdin && !child.stdin.writableEnded && !child.stdin.destroyed) child.stdin.end("release\n");
    try { await closed; } finally { lines?.close(); f.clean(); }
  }
});

test("actual addon checkpoint diagnostics preserve wire3 under reserved/exclusive writers and release callback references", async () => {
  const f = fixture();
  try {
    const events: unknown[] = [], store = loadNativeBinding(addonPath, event => events.push(event)).runtimeStore;
    const scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    const wire = JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: { operation: "read_checkpoint", scope } });
    const success = await raw.runtimeStoreCommand(wire);
    assert.equal(await raw.runtimeStoreCommand(wire, (event: unknown) => events.push(event)), success);
    assert.deepEqual(events, []);
    for (const mode of ["reserved", "lock"]) {
      const child = spawn(fixturePath, [mode, f.databasePath], { stdio: ["pipe", "pipe", "pipe"] });
      const closed = new Promise<void>((resolve, reject) => { child.once("close", code => code === 0 ? resolve() : reject(new Error("lock fixture failed"))); child.once("error", reject); });
      const lines = createInterface({ input: child.stdout! });
      try {
        await new Promise<void>((resolve, reject) => { lines.on("line", line => { if (line === "LOCKED") resolve(); }); child.once("error", reject); child.once("close", () => reject(new Error("closed before ready"))); });
        const baseline = await raw.runtimeStoreCommand(wire), direct: string[] = [];
        assert.equal(await raw.runtimeStoreCommand(wire, (event: string) => direct.push(event)), baseline);
        assert.deepEqual(await store.readCheckpoint(scoped), await binding.runtimeStore.readCheckpoint(scoped));
        const projection = await store.readProjectionState(scoped);
        if (mode === "reserved") {
          assert.deepEqual(ok(projection).result.checkpoint, { start: "0", current: "0" });
          assert.equal(baseline, success); assert.deepEqual(direct, []); assert.deepEqual(events, []);
        } else {
          assert.deepEqual(projection, error("STORAGE_FAILURE"));
          assert.equal(baseline, '{"wireVersion":3,"status":"error","code":"STORAGE_FAILURE"}');
          assert.equal(direct.length, 1); assert.ok(Buffer.byteLength(direct[0]) <= 512);
          const native = JSON.parse(direct[0]);
          assert.deepEqual(native, { version: 1, layer: "native", operation: "read_checkpoint", site: "reader_acquisition", sqliteCode: 5 });
          assert.deepEqual(events, [native, { version: 1, layer: "typescript", operation: "read_checkpoint", site: "reply_refused", code: "STORAGE_FAILURE" }]);
          let coerced = false;
          assert.equal(await raw.runtimeStoreCommand(wire, () => { throw { toString() { coerced = true; throw new Error("private"); } }; }), baseline);
          assert.equal(coerced, false, "discard the thrown value without inspecting it");
          for (const sink of [undefined, null, 1, "private", {}, new Proxy({}, { get() { assert.fail("sink property read"); } })]) {
            assert.equal(await raw.runtimeStoreCommand(wire, sink), baseline);
          }
          assert.deepEqual(await loadNativeBinding(addonPath, () => { throw new Error("private"); }).runtimeStore.readCheckpoint(scoped), error("STORAGE_FAILURE"));
          const probe = spawnSync(process.execPath, ["--expose-gc", "--input-type=module", "-e", `
            import assert from 'node:assert/strict';
            import { createRequire } from 'node:module';
            const raw = createRequire(import.meta.url)(${JSON.stringify(addonPath)});
            async function invoke(wire, throws) {
              const sink = () => { if (throws) throw new Error('private'); };
              const weak = new WeakRef(sink);
              await raw.runtimeStoreCommand(wire, sink);
              return weak;
            }
            const failed = ${JSON.stringify(wire)};
            const invalid = JSON.stringify({wireVersion: 3});
            const refs = [await invoke(failed, true), await invoke(failed, false), await invoke(invalid, false)];
            for (let attempt = 0; attempt < 40; attempt++) {
              await new Promise(resolve => setImmediate(resolve)); global.gc();
              if (refs.every(ref => ref.deref() === undefined)) process.exit(0);
            }
            assert.fail('native callback reference retained after completed calls');
          `], { encoding: "utf8", timeout: 15000 });
          assert.equal(probe.status, 0, probe.stderr);
        }
      } finally { child.stdin!.end("release\n"); await closed; lines.close(); }
      assert.equal(await raw.runtimeStoreCommand(wire), success, "post-release read control, not worker recovery");
    }
  } finally { f.clean(); }
});

test("actual addon capture diagnostics classify reserved/shared obstruction after acquire and identical redelivery preserves seed", { timeout: 15_000 }, async t => {
  for (const mode of ["reserved", "shared"] as const) {
    const f = fixture();
    let child: ReturnType<typeof spawn> | undefined, closed: Promise<unknown> | undefined;
    let lines: ReturnType<typeof createInterface> | undefined;
    try {
      const events: unknown[] = [], store = loadNativeBinding(addonPath, event => events.push(event)).runtimeStore;
      const scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
      const seed = capture(f.databasePath, scope, "seed"); ok(await store.capture(seed));
      const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
      ok(await store.commitObserver({ ...scoped, batchId: "seed", input, records: [observed("seed-observation", input)] }));
      const prior = ok(await store.read({ ...scoped, advancementId: "seed" })).result;
      const checkpoint = ok(await store.readCheckpoint(scoped)).result;
      const orientationRequest = { ...scoped, processingStart: "0", maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 };
      const orientation = ok(await store.readWindowMemory(orientationRequest)).result;
      const bytes = readFileSync(f.databasePath), request = capture(f.databasePath, scope, "contended");
      child = spawn(fixturePath, [mode, f.databasePath], { stdio: ["pipe", "pipe", "pipe"], signal: t.signal });
      closed = new Promise((resolve, reject) => { child!.once("close", (code, signal) => code === 0 && signal === null ? resolve(code) : reject(new Error("obstruction fixture failed"))); child!.once("error", reject); });
      lines = createInterface({ input: child.stdout! });
      await Promise.race([
        new Promise<void>((resolve, reject) => { lines!.on("line", line => { if (line === "LOCKED") resolve(); }); child!.once("error", reject); }),
        closed.then(() => { throw new Error("fixture closed before ready"); }),
      ]);
      // One actual capture, with scope acquisition already complete. No retry.
      assert.deepEqual(await store.capture(request), error("STORAGE_FAILURE"));
      // Both real obstruction modes were observed at open_managed's whole
      // call boundary. This does not identify a particular SQL statement.
      const native = { version: 1, layer: "native", operation: "capture", site: "capture_store_acquisition", sqliteCode: 5 };
      assert.deepEqual(events, [native, { version: 1, layer: "typescript", operation: "capture", site: "reply_refused", code: "STORAGE_FAILURE" }]);
      assert.ok(Buffer.byteLength(JSON.stringify(native)) <= 512);
      assert.deepEqual(readFileSync(f.databasePath), bytes, "failed capture preserves stored bytes");
      assert.equal(ok(await store.read({ ...scoped, advancementId: "contended" })).result.target, null);
      assert.deepEqual(ok(await store.read({ ...scoped, advancementId: "seed" })).result, prior);
      assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, checkpoint);
      assert.equal(child.exitCode, null); assert.equal(child.signalCode, null);
      child.stdin!.end("release\n"); await closed; lines.close();
      assert.deepEqual(ok(await store.capture(request)).result, { advancementId: "contended", outcome: "committed", recordedRevision: "3" });
      assert.deepEqual(ok(await store.read({ ...scoped, advancementId: "contended" })).result.target, { recordedRevision: "3", target: request.target, captureFormat: request.captureFormat, messagesJson: request.messagesJson });
      assert.deepEqual(ok(await store.read({ ...scoped, advancementId: "seed" })).result, { ...prior, revision: "3" });
      assert.deepEqual(ok(await store.readWindowMemory(orientationRequest)).result.records, orientation.records);
      assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, checkpoint);
      assert.equal(events.length, 2, "successful explicit redelivery adds no diagnostic");
    } finally {
      if (child?.stdin && !child.stdin.writableEnded && !child.stdin.destroyed) child.stdin.end("release\n");
      try { await closed; } finally { lines?.close(); f.clean(); }
    }
  }
});

test("actual addon reset retains all archive tables, identity and revision; reopen and captures keep the saved pair", async () => {
  const f = fixture();
  try {
    const store = binding.runtimeStore, request = { databasePath: f.databasePath, locator: f.acquire.locator };
    assert.deepEqual(await store.resetLocator(request), { wireVersion: 3, status: "ok", locator: request.locator, outcome: "not_found" });
    assert.throws(() => readFileSync(f.databasePath), { code: "ENOENT" });
    const scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    const c = capture(f.databasePath, scope); ok(await store.capture(c));
    assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, { start: "0", current: "0" });
    // Real schema11 stage publication supplies protected archive and provenance.
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
    const observation = observed("observation", input);
    ok(await store.commitObserver({ ...scoped, batchId: "observation", input, records: [observation] }));
    const reflected = nonnull(ok(await store.prepareReflector({ ...scoped, processingStart: "0", limit: 64, maxBytes: 2097152 })).result);
    ok(await store.commitReflector({ ...scoped, batchId: "reflection", input: reflected, records: [{ ...observation, id: "reflection", derivation: { kind: "reflection", observationIds: [observation.id] } }] }));
    const db = new DatabaseSync(f.databasePath);
    const tables = ["records", "sources", "edges", "admission_targets", "managed_sessions", "persistence_identity"];
    const snapshot = () => tables.map(t => db.prepare(`SELECT * FROM ${t}`).all());
    const before = snapshot(), revision = db.prepare("SELECT revision FROM scopes").get()!.revision;
    const absent = { ...request, locator: { ...request.locator, sessionId: "absent" } };
    assert.equal((await store.resetLocator(absent)).status, "ok"); assert.deepEqual(snapshot(), before);
    assert.deepEqual(await store.resetLocator({ ...request, locator: { ...request.locator, agentId: "foreign" } }), error("UNRELATED_DATABASE"));
    assert.deepEqual(await store.resetLocator(request), { wireVersion: 3, status: "ok", locator: request.locator, outcome: "reset" });
    assert.deepEqual(snapshot(), before); assert.equal(db.prepare("SELECT revision FROM scopes").get()!.revision, revision);
    assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.acquire(f.acquire)).scope, scope);
    assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.readCheckpoint(scoped)).result, { start: "1", current: "1" });
    assert.equal(ok(await store.read({ ...scoped, advancementId: "A" })).result.target?.messagesJson, c.messagesJson);
    assert.equal(ok(await store.capture(c)).result.outcome, "duplicate");
    assert.equal(ok(await store.capture(capture(f.databasePath, scope, "B"))).result.recordedRevision, "4");
    assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, { start: "1", current: "1" });
    db.close();
    assert.equal((await store.retireLocator(request)).status, "ok");
    assert.equal((await store.resetLocator(request)).status, "ok");
    assert.deepEqual(await store.acquire(f.acquire), error("RETIRED_SCOPE"));
  } finally { f.clean(); }
});

test("reset and checkpoint wire validation rejects mismatched identity, outcomes and non-decimal pairs", async () => {
  const f = fixture();
  try {
    const scope = ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    const request = { databasePath: f.databasePath, locator: f.acquire.locator };
    const valid = { wireVersion: 3, status: "ok", operation: "reset_locator", locator: request.locator, outcome: "reset" };
    for (const change of [(r:any) => { r.locator.sessionId = "other"; }, (r:any) => { r.outcome = "retired"; }, (r:any) => { r.operation = "retire_locator"; }, (r:any) => { r.result = null; }]) {
      const reply = structuredClone(valid); change(reply);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(reply)).resetLocator(request), error("INVALID_REPLY"));
    }
    for (const pair of [{ start: "01", current: "1" }, { start: "2", current: "1" }, { start: 0, current: 0 }, { start: "0", current: "9223372036854775808" }]) {
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_checkpoint", scope, result: pair })).readCheckpoint({ databasePath: f.databasePath, scope }), error("INVALID_REPLY"));
    }
    const db = new DatabaseSync(f.databasePath); db.exec("PRAGMA user_version=6"); db.close();
    const bytes = readFileSync(f.databasePath);
    assert.deepEqual(await binding.runtimeStore.resetLocator(request), error("UNSUPPORTED_SCHEMA"));
    assert.deepEqual(readFileSync(f.databasePath), bytes);
  } finally { f.clean(); }
});

test("actual addon named calls acquire/reopen, capture exact bytes, duplicates and generation isolation", async () => {
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.acquire(f.acquire)).scope,scope);
    const c=capture(f.databasePath,scope);
    assert.deepEqual(ok(await binding.runtimeStore.capture(c)).result,{ advancementId:"A",outcome:"committed",recordedRevision:"1" });
    const before=readFileSync(f.databasePath);
    assert.deepEqual(ok(await binding.runtimeStore.capture(c)).result,{ advancementId:"A",outcome:"duplicate",recordedRevision:"1" });
    assert.deepEqual(before,readFileSync(f.databasePath));
    const read=ok(await loadNativeBinding(addonPath).runtimeStore.read({databasePath:f.databasePath,scope,advancementId:"A"})).result;
    assert.deepEqual(read,{ advancementId:"A",revision:"1",target:{recordedRevision:"1",target:c.target,captureFormat:c.captureFormat,messagesJson:c.messagesJson} });
    assert.deepEqual(await binding.runtimeStore.capture(capture(f.databasePath,scope,"A","[{}]")),error("CAPTURE_CONFLICT"));
    assert.deepEqual(await binding.runtimeStore.capture({...c,target:{...c.target,deliveredMessagesDigest:{...c.target.deliveredMessagesDigest,value:"0".repeat(64)}}}),error("INVALID_REQUEST"));
    const other=ok(await binding.runtimeStore.acquire({...f.acquire,nativeGeneration:"next"})).scope;
    assert.equal(other.lineageId,scope.lineageId); assert.equal(other.pluginScopeEpoch,scope.pluginScopeEpoch);
    assert.equal(ok(await binding.runtimeStore.read({databasePath:f.databasePath,scope:other,advancementId:"A"})).result.target,null);
    for (const key of Object.keys(scope)) {
      assert.equal((await binding.runtimeStore.read({databasePath:f.databasePath,scope:{...scope,[key]:"foreign"},advancementId:"A"})).status,"error");
    }
    assert.deepEqual(await binding.runtimeStore.acquire({...f.acquire,locator:{...f.acquire.locator,agentId:"foreign"}}),error("UNRELATED_DATABASE"));
  } finally { f.clean(); }
});

test("finite cut, byte-limited pages, large integer strings and later pending captures round-trip",async()=>{
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    const db=new DatabaseSync(f.databasePath); db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n); db.close();
    ok(await binding.runtimeStore.capture(capture(f.databasePath,scope,"A")));
    ok(await binding.runtimeStore.capture(capture(f.databasePath,scope,"A2")));
    const request={databasePath:f.databasePath,scope,afterRevision:"0",upperRevision:null,limit:1,maxBytes:8*1024*1024};
    const first=ok(await binding.runtimeStore.page(request)).result;
    assert.equal(first.afterRevision,"9007199254740993"); assert.equal(first.upperRevision,"9007199254740994"); assert.equal(first.hasMore,true);
    ok(await binding.runtimeStore.capture(capture(f.databasePath,scope,"B")));
    const next=ok(await binding.runtimeStore.page({...request,afterRevision:first.afterRevision,upperRevision:first.upperRevision})).result;
    assert.equal(next.targets[0].target.advancementId,"A2"); assert.equal(next.hasMore,false);
    const later=ok(await binding.runtimeStore.page({...request,afterRevision:next.afterRevision})).result;
    assert.equal(later.targets[0].target.advancementId,"B");
    assert.deepEqual(await binding.runtimeStore.page({...request,maxBytes:1}),error("TOO_LARGE"));
    const large=capture(f.databasePath,scope,"large",JSON.stringify([{role:"user",content:"é".repeat(1024*1024)}]));
    ok(await binding.runtimeStore.capture(large));
    assert.equal(ok(await binding.runtimeStore.read({databasePath:f.databasePath,scope,advancementId:"large"})).result.target?.messagesJson,large.messagesJson);
  } finally { f.clean(); }
});

test("retirement is permanent across generations, old commands and reopen, not disposal",async()=>{
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    const g=ok(await binding.runtimeStore.acquire({...f.acquire,nativeGeneration:"g"})).scope;
    const c=capture(f.databasePath,scope); ok(await binding.runtimeStore.capture(c)); ok(await binding.runtimeStore.capture(capture(f.databasePath,g)));
    ok(await binding.runtimeStore.retire({databasePath:f.databasePath,scope}));
    for (const r of [await binding.runtimeStore.capture(c),await binding.runtimeStore.read({databasePath:f.databasePath,scope:g,advancementId:"A"}),await loadNativeBinding(addonPath).runtimeStore.acquire(f.acquire)]) assert.deepEqual(r,error("RETIRED_SCOPE"));
    const db=new DatabaseSync(f.databasePath); for(const table of ["scopes","admission_targets","records","sources","edges"]) assert.equal(db.prepare(`SELECT count(*) AS n FROM ${table}`).get()?.n,0); db.close();
    const fresh=ok(await binding.runtimeStore.acquire({...f.acquire,locator:{...f.acquire.locator,sessionId:"new-incarnation"}}));
    assert.notEqual(fresh.scope.lineageId,scope.lineageId);
  } finally { f.clean(); }
});

test("exact locator retirement before acquire persists a tombstone without active identities",async()=>{
  const f=fixture();
  try {
    const request={databasePath:f.databasePath,locator:structuredClone(f.acquire.locator)};
    const saved=structuredClone(request);
    const pending=binding.runtimeStore.retireLocator(request);
    request.databasePath=join(f.dir,"wrong.sqlite"); request.locator.sessionId="mutated";
    assert.deepEqual(await pending,{wireVersion:3,status:"ok",locator:saved.locator,outcome:"retired"});
    assert.deepEqual(await loadNativeBinding(addonPath).runtimeStore.retireLocator(saved),{wireVersion:3,status:"ok",locator:saved.locator,outcome:"already_retired"});
    assert.deepEqual(await binding.runtimeStore.acquire(f.acquire),error("RETIRED_SCOPE"));
    const db=new DatabaseSync(f.databasePath);
    assert.deepEqual({...db.prepare("SELECT lineage_id,epoch,retired FROM managed_sessions").get()},{lineage_id:null,epoch:null,retired:1});
    assert.equal(db.prepare("SELECT count(*) AS n FROM scopes").get()?.n,0); db.close();
    let called=false;
    const getter={databasePath:f.databasePath,get locator(){called=true;return saved.locator;}};
    const proxy=new Proxy(saved,{ownKeys(){called=true;return [];}});
    for(const input of [getter,proxy,{...saved,extra:true},{...saved,locator:{...saved.locator,sessionId:"\ud800"}},{...saved,locator:{...saved.locator,sessionKey:"x".repeat(1025)}},{...saved,databasePath:"relative"}]) assert.deepEqual(await binding.runtimeStore.retireLocator(input),error("INVALID_REQUEST"));
    assert.equal(called,false);
  } finally {f.clean();}
});

test("locator retirement shares atomic multi-generation deletion and preserves other incarnations",async()=>{
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    const g=ok(await binding.runtimeStore.acquire({...f.acquire,nativeGeneration:"next"})).scope;
    const survivor=ok(await binding.runtimeStore.acquire({...f.acquire,locator:{...f.acquire.locator,sessionId:"replacement"}})).scope;
    for(const s of [scope,g,survivor]) ok(await binding.runtimeStore.capture(capture(f.databasePath,s)));
    const request={databasePath:f.databasePath,locator:f.acquire.locator};
    const db=new DatabaseSync(f.databasePath); db.exec("CREATE TRIGGER refuse_retire BEFORE UPDATE ON managed_sessions BEGIN SELECT RAISE(ABORT,'protected SQL'); END;"); db.close();
    assert.deepEqual(await binding.runtimeStore.retireLocator(request),error("STORAGE_FAILURE"));
    for(const s of [scope,g]) assert.ok(ok(await binding.runtimeStore.read({databasePath:f.databasePath,scope:s,advancementId:"A"})).result.target);
    const reset=new DatabaseSync(f.databasePath);reset.exec("DROP TRIGGER refuse_retire");reset.close();
    for(const field of ["hostNamespace","agentId"] as const) assert.deepEqual(await binding.runtimeStore.retireLocator({...request,locator:{...request.locator,[field]:"foreign"}}),error("UNRELATED_DATABASE"));
    assert.deepEqual(await binding.runtimeStore.retireLocator(request),{wireVersion:3,status:"ok",locator:request.locator,outcome:"retired"});
    for(const s of [scope,g]) assert.deepEqual(await binding.runtimeStore.capture(capture(f.databasePath,s)),error("RETIRED_SCOPE"));
    assert.deepEqual(await binding.runtimeStore.acquire(f.acquire),error("RETIRED_SCOPE"));
    assert.ok(ok(await binding.runtimeStore.read({databasePath:f.databasePath,scope:survivor,advancementId:"A"})).result.target);
  } finally {f.clean();}
});

test("locator request and replies are strict, owned and operation-bound without fabricated scopes",async()=>{
  const f=fixture();
  try {
    const request={databasePath:f.databasePath,locator:f.acquire.locator};
    const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"retire_locator",locator:request.locator}};
    const valid=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire)));
    assert.deepEqual(valid,{wireVersion:3,status:"ok",operation:"retire_locator",locator:request.locator,outcome:"retired"});
    const mutations=[(r:any)=>{r.wireVersion=1;},(r:any)=>{r.operation="retire";},(r:any)=>{r.outcome="unknown";},(r:any)=>{delete r.outcome;},(r:any)=>{r.scope={};},(r:any)=>{r.result=null;},(r:any)=>{r.locator.extra=true;},(r:any)=>{delete r.locator.sessionId;}];
    for(const key of Object.keys(request.locator)) mutations.push((r:any)=>{r.locator[key]="foreign";});
    for(const mutate of mutations){const r: unknown=structuredClone(valid);mutate(r);assert.deepEqual(await createRuntimeStore(async()=>JSON.stringify(r)).retireLocator(request),error("INVALID_REPLY"));}
    for(const reply of ["{","\ud800",JSON.stringify({wireVersion:3,status:"error",code:"protected SQL"}),JSON.stringify({wireVersion:3,status:"error",code:"INVALID_REPLY"})]) assert.deepEqual(await createRuntimeStore(()=>reply).retireLocator(request),error("INVALID_REPLY"));
    assert.deepEqual(await createRuntimeStore(()=>{throw new Error("protected SQL");}).retireLocator(request),error("NATIVE_FAILURE"));
    for(const command of [{...wire.command,nativeGeneration:null},{operation:"retire_locator"},{...wire.command,locator:{...request.locator,extra:true}},{...wire.command,locator:{...request.locator,sessionId:"\ud800"}}]) assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({...wire,command}))),error("INVALID_REQUEST"));
    for(let version=1;version<binding.getBindingInfo().storeSchemaVersion;version++) {
      const db=new DatabaseSync(f.databasePath);db.exec(`PRAGMA user_version=${version}`);db.close();const bytes=readFileSync(f.databasePath);
      assert.deepEqual(await binding.runtimeStore.retireLocator(request),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(readFileSync(f.databasePath),bytes);
    }
  } finally {f.clean();}
});

test("owned snapshots precede native work; strict facade never invokes caller accessors",async()=>{
  const f=fixture();
  try {
    const original=structuredClone(f.acquire); const pending=binding.runtimeStore.acquire(f.acquire);
    f.acquire.locator.agentId="mutated"; f.acquire.nativeGeneration="mutated";
    const scope=ok(await pending).scope; assert.equal(scope.agentId,original.locator.agentId); assert.equal(scope.nativeGeneration,null);
    const c=capture(f.databasePath,scope); const saved=structuredClone(c); const p=binding.runtimeStore.capture(c);
    c.scope.lineageId="mutated"; c.target.admission.anchor.entryId="mutated"; c.messagesJson="[]";
    ok(await p); assert.deepEqual(ok(await binding.runtimeStore.read({databasePath:f.databasePath,scope,advancementId:"A"})).result.target?.target,saved.target);
    let called=false;
    const getter={...saved,get messagesJson(){called=true;return saved.messagesJson;}};
    const proxy=new Proxy(saved,{ownKeys(){called=true;return [];}});
    for(const input of [getter,proxy,{...saved,toJSON(){called=true;return {}; }},{...saved,scope:{...scope,nativeGeneration:undefined}}]) assert.deepEqual(await binding.runtimeStore.capture(input as CaptureRequest),error("INVALID_REQUEST"));
    assert.equal(called,false);
  } finally { f.clean(); }
});

test("raw native wire is strict, bounded, explicitly nullable and lossless",async()=>{
  const f=fixture();
  try {
    const command={operation:"acquire",locator:f.acquire.locator,nativeGeneration:null};
    const r={wireVersion:3,databasePath:f.databasePath,command};
    for(const input of [{...r,extra:1},{...r,wireVersion:1},{...r,command:{...command,extra:1}},{...r,command:{operation:"acquire",locator:f.acquire.locator}},{...r,command:{...command,nativeGeneration:1}},{...r,databasePath:"relative"}]) {
      const reply=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(input))); assert.deepEqual(reply,error(input.wireVersion===1?"INCOMPATIBLE_WIRE":"INVALID_REQUEST"));
    }
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand('{"wireVersion":3,"wireVersion":3}')),error("INVALID_REQUEST"));
    assert.throws(()=>raw.runtimeStoreCommand({}),/^Error: INVALID_REQUEST$/);
    assert.throws(()=>raw.runtimeStoreCommand("x".repeat(12*1024*1024+1)),/^Error: TOO_LARGE$/);
    assert.throws(()=>raw.runtimeStoreCommand("\ud800"),/^Error: INVALID_REQUEST$/);
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope; const c=capture(f.databasePath,scope);
    for (const bad of ["01",1,"18446744073709551616"]) {
      const target=structuredClone(c.target) as any; target.terminal.sequence=bad;
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath:f.databasePath,command:{operation:"capture",scope,target,captureFormat:c.captureFormat,messagesJson:c.messagesJson}}))),error("INVALID_REQUEST"));
    }
  } finally { f.clean(); }
});

test("all older schema refusals preserve files, metadata-only collisions cannot become runnable, corrupt reads fail",async()=>{
  const schemaVersion=binding.getBindingInfo().storeSchemaVersion;
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    for(let version=1;version<schemaVersion;version++) {
      const db=new DatabaseSync(f.databasePath); db.exec(`PRAGMA user_version=${version}`);db.close(); const bytes=readFileSync(f.databasePath);
      assert.deepEqual(await binding.runtimeStore.acquire(f.acquire),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(bytes,readFileSync(f.databasePath));
    }
    const db=new DatabaseSync(f.databasePath);db.exec(`PRAGMA user_version=${schemaVersion}`);db.close();
    const legacy=join(f.dir,"legacy.sqlite"); assert.equal(spawnSync(fixturePath,["seed",legacy],{encoding:"utf8"}).status,0);
    const historical=new DatabaseSync(legacy); const descriptor=historical.prepare("SELECT payload FROM admission_targets LIMIT 1").get()?.payload; historical.close();assert.equal(typeof descriptor,"string");
    // Descriptor-only row at a managed advancement key. Never silently upgraded.
    const c=capture(f.databasePath,scope); const core=JSON.parse(descriptor as string); core.advancement_id="A";
    const corrupt=new DatabaseSync(f.databasePath); corrupt.prepare("UPDATE scopes SET revision=1").run(); corrupt.prepare("INSERT INTO admission_targets(scope,advancement_id,recorded_revision,payload) SELECT identity,'A',1,? FROM scopes").run(JSON.stringify(core));corrupt.close();
    assert.deepEqual(await binding.runtimeStore.capture(c),error("CAPTURE_CONFLICT"));
    assert.equal(ok(await binding.runtimeStore.page({databasePath:f.databasePath,scope,afterRevision:"0",upperRevision:null,limit:64,maxBytes:8388608})).result.targets.length,0);
    ok(await binding.runtimeStore.capture(capture(f.databasePath,scope,"B")));
    const db2=new DatabaseSync(f.databasePath);db2.exec("UPDATE admission_targets SET messages_json='[{}]' WHERE advancement_id='B'");db2.close();
    assert.deepEqual(await binding.runtimeStore.read({databasePath:f.databasePath,scope,advancementId:"B"}),error("INVALID_STORED_DATA"));
  } finally { f.clean(); }
});

test("busy reset fails promptly during database open; ordinary SQLite work leaves event loop and child is reaped",async()=>{
  const f=fixture(); let child: ReturnType<typeof spawn> | undefined; let closed: Promise<unknown> | undefined;
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;
    child=spawn(fixturePath,["lock",f.databasePath],{stdio:["pipe","pipe","pipe"]});
    closed=new Promise((resolve,reject)=>{child!.once("close",code=>code===0?resolve(code):reject(new Error("lock fixture failed")));child!.once("error",reject);});
    const lines=createInterface({input:child.stdout!});
    await new Promise<void>((resolve,reject)=>{lines.on("line",line=>{if(line==="LOCKED")resolve();});child!.once("error",reject);child!.once("close",()=>reject(new Error("closed before ready")));});
    // A real child owns the OS lock. Node's and Rust's separate SQLite builds
    // in the same process are not a credible cross-library contention witness.
    const start = performance.now();
    assert.deepEqual(await binding.runtimeStore.resetLocator({ databasePath: f.databasePath, locator: f.acquire.locator }), error("STORAGE_FAILURE"));
    assert.ok(performance.now() - start < 200, "reset must not use the ordinary 250ms busy timeout, including open");
    const pending=binding.runtimeStore.capture(capture(f.databasePath,scope));
    let eventLoopTurn = false;
    await new Promise<void>(resolve=>setImmediate(()=>{eventLoopTurn=true;resolve();}));
    assert.deepEqual(await pending,error("STORAGE_FAILURE")); assert.equal(eventLoopTurn,true);
    child!.stdin!.end("release\n"); await closed; lines.close();
    ok(await binding.runtimeStore.capture(capture(f.databasePath,scope)));
  } finally {child?.stdin?.end();await closed;f.clean();}
});

test("managed read commands remain read-only while a separate process holds a reserved writer", async () => {
  const f = fixture(); let child: ReturnType<typeof spawn> | undefined;
  let closed: Promise<unknown> | undefined; let lines: ReturnType<typeof createInterface> | undefined;
  try {
    const store = binding.runtimeStore, scope = ok(await store.acquire(f.acquire)).scope;
    const scoped = { databasePath: f.databasePath, scope };
    ok(await store.capture(capture(f.databasePath, scope, "A")));
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
    ok(await store.commitObserver({ ...scoped, batchId: "seed", input, records: [observed("read-parent", input)] }));
    ok(await store.capture(capture(f.databasePath, scope, "B")));
    child = spawn(fixturePath, ["reserved", f.databasePath], { stdio: ["pipe", "pipe", "pipe"] });
    closed = new Promise((resolve, reject) => { child!.once("close", code => code === 0 ? resolve(code) : reject(new Error("reserved fixture failed"))); child!.once("error", reject); });
    lines = createInterface({ input: child.stdout! });
    await new Promise<void>((resolve, reject) => { lines!.on("line", line => { if (line === "LOCKED") resolve(); }); child!.once("error", reject); child!.once("close", () => reject(new Error("closed before ready"))); });
    const discovery = await store.discoverScopes({ databasePath: f.databasePath, locator: f.acquire.locator, maxScopes: 64, maxBytes: 1048576 });
    assert.equal(discovery.status, "ok", "read-only discovery is the control witness");
    assert.deepEqual(ok(await store.readCheckpoint(scoped)).result, { start: "0", current: "1" });
    assert.equal(ok(await store.readStageProgress({ ...scoped, processingStart: "0", stage: "observer" })).result.revision, "1");
    assert.equal(nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result).target.advancementId, "B");
    assert.equal(nonnull(ok(await store.prepareReflector({ ...scoped, processingStart: "0", limit: 64, maxBytes: 2097152 })).result).observations[0].record.id, "read-parent");
    assert.equal(nonnull(ok(await store.readSourceBinding({ ...scoped, sourceId: input.messages[0].binding.source.entryId })).result).source.entryId, input.messages[0].binding.source.entryId);
    assert.equal(nonnull(ok(await store.readRecordPosition({ ...scoped, recordId: "read-parent" })).result).processingStart, "0");
    const exact = ok(await store.readRecordHeader({ ...scoped, recordId: "read-parent", upperRevision: null, maxBytes: 1048576 })).result;
    assert.equal(nonnull(ok(await store.readRecordBound({ ...scoped, header: nonnull(exact.header), upperRevision: exact.upperRevision, maxBytes: 2097152 })).result).record.id, "read-parent");
    assert.equal(ok(await store.readWindowMemory({ ...scoped, processingStart: "0", maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 })).result.records[0].record.id, "read-parent");
    assert.ok(ok(await store.read({ ...scoped, advancementId: "A" })).result.target);
    assert.equal(ok(await store.page({ ...scoped, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 8388608 })).result.targets.length, 2);
    assert.deepEqual(await store.capture(capture(f.databasePath, scope, "still-a-write")), error("STORAGE_FAILURE"));
  } finally { child?.stdin?.end("release\n"); await closed; lines?.close(); f.clean(); }
});

test("request-bound reply validation refuses wrong operation, scope, target, cut and cursor with fixed errors",async()=>{
  const f=fixture();
  try {
    const scope=ok(await binding.runtimeStore.acquire(f.acquire)).scope;ok(await binding.runtimeStore.capture(capture(f.databasePath,scope)));
    const request={databasePath:f.databasePath,scope,afterRevision:"0",upperRevision:null,limit:64,maxBytes:8388608};
    const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"page",scope,afterRevision:"0",upperRevision:null,limit:64,maxBytes:8388608}};
    const valid=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire)));
    const mutations=[(r:any)=>{r.operation="read";},(r:any)=>{r.scope.lineageId="foreign";},(r:any)=>{r.result.afterRevision="0";},(r:any)=>{r.result.upperRevision="0";},(r:any)=>{r.result.targets[0].target.terminal.sessionId="foreign";},(r:any)=>{r.result.targets[0].recordedRevision=1;},(r:any)=>{delete r.result.targets[0].target.owner.pluginId;},(r:any)=>{r.result.hasMore=true;},(r:any)=>{r.extra="protected";}];
    for(const mutation of mutations){const r=structuredClone(valid);mutation(r);assert.deepEqual(await createRuntimeStore(async()=>JSON.stringify(r)).page(request),error("INVALID_REPLY"));}
    assert.deepEqual(await createRuntimeStore(async()=>JSON.stringify({wireVersion:3,status:"error",code:"protected SQL"})).page(request),error("INVALID_REPLY"));
    assert.deepEqual(await createRuntimeStore(async()=>{throw new Error("protected SQL");}).page(request),error("NATIVE_FAILURE"));
    // The exact cut supplied by a continuation must be echoed, not advanced.
    assert.deepEqual(await createRuntimeStore(async()=>JSON.stringify({...valid,result:{...valid.result,upperRevision:"2"}})).page({...request,upperRevision:"1"}),error("INVALID_REPLY"));
  } finally { f.clean(); }
});

function observed(id: string, input: ObserverInput): MemoryRecord {
  return { id, text: "admitted observation", metadata: { sourceTime: input.messages[0].binding.source.timestamp, eventTime: { kind: "unix_millis", value: "-9007199254740993" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "policy-v1", explanation: null }, derivation: { kind: "observation", sources: [input.messages[0].binding.source] } };
}
function nonnull<T>(v: T | null): T { assert.notEqual(v,null);return v!; }

test("actual addon window orientation is complete, immutable, bounded, read-only and retained across reset", async()=>{
 const f=fixture();try{
  const store=binding.runtimeStore,scope=ok(await store.acquire(f.acquire)).scope,scoped={databasePath:f.databasePath,scope};
  const request={...scoped,processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152};
  assert.deepEqual(ok(await store.readWindowMemory(request)).result,{processingStart:"0",revision:"0",records:[]});
  assert.equal((await store.readWindowMemory({...request,processingStart:"1"})).status,"error");
  ok(await store.capture(capture(f.databasePath,scope,"A")));
  const input=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608})).result);
  const records=[observed("z",input),observed("a",input)];
  ok(await store.commitObserver({...scoped,batchId:"A",input,records}));
  const reflectionInput=nonnull(ok(await store.prepareReflector({...scoped,processingStart:"0",limit:64,maxBytes:2097152})).result);
  const reflection:MemoryRecord={...records[0],id:"r",text:"reflection",derivation:{kind:"reflection",observationIds:["z"]}};
  ok(await store.commitReflector({...scoped,batchId:"R",input:reflectionInput,records:[reflection]}));
  const db=new DatabaseSync(f.databasePath);
  const legacy = db.prepare("SELECT scope,kind,json_set(payload,'$.id','legacy') AS payload,created_revision,admitted_classification FROM records WHERE id='z'").get()!;
  const legacyDigest = `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(legacy.payload as string).digest("hex")}`;
  db.prepare("INSERT INTO records(scope,id,kind,payload,created_revision,append_ordinal,admitted_classification,payload_digest) VALUES (?,'legacy',?,?,?,10,?,?)").run(legacy.scope!, legacy.kind!, legacy.payload!, legacy.created_revision!, legacy.admitted_classification!, legacyDigest);db.close();
  const before=readFileSync(f.databasePath),orientation=ok(await store.readWindowMemory(request)).result;
  assert.deepEqual(readFileSync(f.databasePath),before);
  assert.deepEqual(orientation.records.map(r=>r.record),[...records,reflection]);
  assert.deepEqual(orientation.records.map(r=>r.coordinate),[{revision:"2",ordinal:"0"},{revision:"2",ordinal:"1"},{revision:"3",ordinal:"0"}]);
  assert.deepEqual(orientation.records[0].bounds,{start:input.messages[0].position,end:input.messages[0].position});
  assert.ok(orientation.records.every(r=>/^[a-f0-9]{64}$/.test(r.contentDigest)));
  for(const bounds of [{maxRecords:2},{maxTextBytes:1},{maxBytes:1}])assert.deepEqual(await store.readWindowMemory({...request,...bounds}),error("TOO_LARGE"));
  const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"read_window_memory",scope,processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152}};
  for(const bounds of [{processingStart:0},{processingStart:"01"},{maxRecords:65},{maxTextBytes:65537},{maxBytes:2097153},{extra:true}])assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({...wire,command:{...wire.command,...bounds}}))),error("INVALID_REQUEST"));
  await store.resetLocator({databasePath:f.databasePath,locator:f.acquire.locator});
  assert.deepEqual(ok(await store.readWindowMemory({...request,processingStart:"1"})).result.records,[]);
  ok(await store.capture(capture(f.databasePath,scope,"B")));
  const b=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"1",maxBytes:8388608})).result);
  ok(await store.commitObserver({...scoped,batchId:"B",input:b,records:[observed("new",b)]}));
  assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.readWindowMemory(request)).result.records,orientation.records);
  assert.equal(orientation.records.length,3,"later arrivals cannot alter returned data");
  assert.equal(ok(await store.readWindowMemory({...request,processingStart:"1"})).result.records[0].record.id,"new");
  const corrupt=new DatabaseSync(f.databasePath);corrupt.exec("UPDATE record_positions SET bounds='{}' WHERE id='new'");corrupt.close();
  assert.deepEqual(await store.readWindowMemory({...request,processingStart:"1"}),error("INVALID_STORED_DATA"));
  ok(await store.retire(scoped));assert.deepEqual(await store.readWindowMemory(request),error("RETIRED_SCOPE"));
 }finally{f.clean();}
});

test("actual addon stage bridge preserves exact inputs and independent frontiers across arrivals, failures and reopen", async()=>{
 const f=fixture();try{
  const store=binding.runtimeStore,scope=ok(await store.acquire(f.acquire)).scope,scoped={databasePath:f.databasePath,scope},window={...scoped,processingStart:"0"};
  assert.equal(ok(await store.prepareObserver({...window,maxBytes:8388608})).result,null);
  const db=new DatabaseSync(f.databasePath);db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n);db.close();
  const a=capture(f.databasePath,scope,"A",'[ {"role":"assistant","content":[],"timestamp":9007199254740993,"x":1,"x":2}, {"role":"toolResult","content":"opaque","timestamp":-9223372036854775808} ]');ok(await store.capture(a));
  const input=nonnull(ok(await store.prepareObserver({...window,maxBytes:8388608})).result);
  assert.equal(input.capturedRevision,"9007199254740993");assert.equal(input.messages[0].rawJson,'{"role":"assistant","content":[],"timestamp":9007199254740993,"x":1,"x":2}');
  assert.deepEqual(input.messages[0].binding.source.timestamp,{kind:"unix_millis",value:"9007199254740993"});
  assert.deepEqual(input.messages[1].binding.source.timestamp,{kind:"unix_millis",value:"-9223372036854775808"});
  assert.deepEqual(input.messages[0].position,{segment:"1",item:input.capturedRevision,message:"0",fragment:"0"});
  assert.equal(input.messages[0].binding.origin.kind,"accepted_delivery");assert.equal(input.messages[0].binding.origin.messageIndex,"0");assert.equal(input.messages[0].binding.source.parentEntryId,null);
  ok(await store.capture(capture(f.databasePath,scope,"B")));
  const records=[observed("o",input)],commit={...scoped,batchId:"observer-A",input,records};
  const saved=ok(await store.commitObserver(commit)).result;
  assert.equal(saved.scopeRevision,"9007199254740995");assert.deepEqual(saved.cursor,{stage:"observer",capturedRevision:input.capturedRevision});
  assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.commitObserver(commit)).result,saved);
  assert.deepEqual(await store.commitObserver({...commit,records:[]}),error("BATCH_CONFLICT"));
  assert.deepEqual(await store.commitObserver({...commit,batchId:"stale"}),error("STALE_PROGRESS"));
  assert.deepEqual(ok(await store.readSourceBinding({...scoped,sourceId:input.messages[0].binding.source.entryId})).result,input.messages[0].binding);
  assert.equal(ok(await store.readSourceBinding({...scoped,sourceId:"missing"})).result,null);
  assert.deepEqual(ok(await store.readRecordPosition({...scoped,recordId:"o"})).result,{processingStart:"0",bounds:{start:input.messages[0].position,end:input.messages[0].position}});
  assert.equal(nonnull(ok(await store.prepareObserver({...window,maxBytes:8388608})).result).target.advancementId,"B");
  const r=nonnull(ok(await store.prepareReflector({...window,limit:64,maxBytes:2097152})).result);
  assert.deepEqual(r.observations[0].record,records[0]);assert.deepEqual(r.observations[0].coordinate,{revision:saved.scopeRevision,ordinal:"0"});
  const before=ok(await store.readStageProgress({...window,stage:"observer"})).result;
  assert.deepEqual(await store.commitReflector({...scoped,batchId:"wrong-family",input:r,records}),error("INVALID_REQUEST"));
  assert.deepEqual(ok(await store.readStageProgress({...window,stage:"observer"})).result,before);
  const reflected:MemoryRecord={...records[0],id:"r",text:"admitted reflection",derivation:{kind:"reflection",observationIds:["o"]}};
  const reflectedResult=ok(await store.commitReflector({...scoped,batchId:"reflector-A",input:r,records:[reflected]})).result;
  assert.deepEqual(reflectedResult.cursor,{stage:"reflector",after:r.observations[0].coordinate});
  const b=nonnull(ok(await store.prepareObserver({...window,maxBytes:8388608})).result);
  const empty=ok(await store.commitObserver({...scoped,batchId:"observer-B-empty",input:b,records:[]})).result;assert.deepEqual(empty.recordIds,[]);
  assert.equal(ok(await store.prepareObserver({...window,maxBytes:8388608})).result,null);
  assert.equal(ok(await store.prepareReflector({...window,limit:64,maxBytes:2097152})).result,null);
  assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.readStageProgress({...window,stage:"observer"})).result.lastResult,empty);
  const orientation=ok(await store.readWindowMemory({...window,maxRecords:64,maxTextBytes:65536,maxBytes:2097152})).result;
  assert.deepEqual(orientation.records.map(o=>o.record),[records[0],reflected]);
  assert.equal(orientation.records[0].coordinate.revision,saved.scopeRevision);assert.equal(orientation.records[1].coordinate.revision,reflectedResult.scopeRevision);
 }finally{f.clean();}
});

test("actual addon late old-window stage save remains archived after reset and explicit deletion removes all stage state",async()=>{
 const f=fixture();try{
  const store=binding.runtimeStore,scope=ok(await store.acquire(f.acquire)).scope,scoped={databasePath:f.databasePath,scope};ok(await store.capture(capture(f.databasePath,scope)));
  const a=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608})).result);
  await store.resetLocator({databasePath:f.databasePath,locator:f.acquire.locator});
  ok(await store.capture(capture(f.databasePath,scope,"B")));
  const b=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"1",maxBytes:8388608})).result);ok(await store.commitObserver({...scoped,batchId:"B",input:b,records:[]}));
  const before=ok(await store.readCheckpoint(scoped)).result;ok(await store.commitObserver({...scoped,batchId:"late-A",input:a,records:[observed("old-o",a)]}));
  assert.deepEqual(ok(await store.readCheckpoint(scoped)).result,before);assert.equal(ok(await store.readRecordPosition({...scoped,recordId:"old-o"})).result?.processingStart,"0");
  assert.equal(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608})).result,null);
  ok(await store.retire(scoped));const db=new DatabaseSync(f.databasePath);for(const t of ["stage_progress","record_positions","source_bindings"])assert.equal(db.prepare(`SELECT count(*) AS n FROM ${t}`).get()?.n,0);db.close();
  assert.deepEqual(await store.readStageProgress({...scoped,processingStart:"1",stage:"observer"}),error("RETIRED_SCOPE"));
 }finally{f.clean();}
});

test("actual addon stage requests are owned and lossless; reply correlation rejects forged scope, window, cursor and sources",async()=>{
 const f=fixture();try{
  const store=binding.runtimeStore,scope=ok(await store.acquire(f.acquire)).scope,scoped={databasePath:f.databasePath,scope},request={...scoped,processingStart:"0",maxBytes:8388608};ok(await store.capture(capture(f.databasePath,scope)));
  const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"prepare_observer",scope,processingStart:"0",maxBytes:8388608}};
  const valid=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire)));
  assert.equal(valid.status,"ok");
  const mutations=[(r:any)=>{r.scope.nativeGeneration="foreign";},(r:any)=>{r.result.processingStart="1";},(r:any)=>{r.result.scope.lineageId="foreign";},(r:any)=>{r.result.messages[0].rawJson="{}";},(r:any)=>{r.result.messages[0].binding.origin.messageIndex="1";},(r:any)=>{delete r.result.messages[0].binding.source.sequence;},(r:any)=>{r.result.capturedRevision=1;},(r:any)=>{r.result.maxBytes=1;},(r:any)=>{r.result.messages[0].position.message="1";}];
  for(const change of mutations){const reply=structuredClone(valid);change(reply);assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(reply)).prepareObserver(request),error("INVALID_REPLY"));}
  const a=nonnull(ok(await store.prepareObserver(request)).result),records=[observed("o",a)],owned={...scoped,scope:{...scope},batchId:"owned",input:structuredClone(a),records:structuredClone(records)};
  const pending=store.commitObserver(owned);owned.scope.sessionId="foreign";(owned.records[0].metadata as any).explanation="mutated";(owned.input.messages[0].binding.source as any).timestamp={kind:"unknown"};ok(await pending);
  const r=nonnull(ok(await store.prepareReflector({...request,limit:64,maxBytes:2097152})).result);assert.deepEqual(r.observations[0].record,records[0]);
  const tampered=structuredClone(r);(tampered.observations[0] as any).contentDigest="0".repeat(64);assert.deepEqual(await store.commitReflector({...scoped,batchId:"tampered",input:tampered,records:[]}),error("INVALID_CURSOR"));
  let accessed=false;const getter={...request,get processingStart(){accessed=true;return"0";}};assert.deepEqual(await store.prepareObserver(getter),error("INVALID_REQUEST"));assert.equal(accessed,false);
  const command={operation:"commit_observer",scope,batchId:"bad",input:a,records};
  for(const mutate of [(c:any)=>{delete c.input.scope.nativeGeneration;},(c:any)=>{c.input.messages[0].position.item=1;},(c:any)=>{delete c.records[0].metadata.explanation;},(c:any)=>{c.records[0].metadata.eventTime.value="-0";},(c:any)=>{c.records[0].metadata.extra=true;}]){const bad=structuredClone(command);mutate(bad);assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({...wire,command:bad}))),error("INVALID_REQUEST"));}
 }finally{f.clean();}
});

test("actual addon discovery recovers exact locator generations and reset windows with lossless checkpoints and no writes", async () => {
  const f = fixture();
  try {
    const store = binding.runtimeStore;
    const request = { databasePath: f.databasePath, locator: f.acquire.locator, maxScopes: 64, maxBytes: 1048576 };
    assert.deepEqual(await store.discoverScopes(request), { wireVersion: 3, status: "ok", locator: request.locator, result: { status: "not_found" } });
    assert.throws(() => readFileSync(f.databasePath), { code: "ENOENT" });
    const a = ok(await store.acquire({ ...f.acquire, nativeGeneration: "a" })).scope;
    const b = ok(await store.acquire(f.acquire)).scope;
    ok(await store.capture(capture(f.databasePath, a)));
    await store.resetLocator({ databasePath: f.databasePath, locator: request.locator });
    const db = new DatabaseSync(f.databasePath);
    // Seed a synthetic revision gap, then use real capture/examination APIs so
    // both active and stage checkpoints remain internally consistent.
    db.prepare("UPDATE scopes SET revision=? WHERE json_extract(identity,'$.native_generation')='a'").run(9007199254740992n);
    db.close();
    ok(await store.capture(capture(f.databasePath, a, "large-counter")));
    const input = nonnull(ok(await store.prepareObserver({ databasePath: f.databasePath, scope: a, processingStart: "1", maxBytes: 8388608 })).result);
    ok(await store.commitObserver({ databasePath: f.databasePath, scope: a, batchId: "large-empty-examination", input, records: [] }));
    const before = readFileSync(f.databasePath);
    const expected = { wireVersion: 3, status: "ok", locator: request.locator, result: { status: "found", scopes: [
      { scope: a, checkpoint: { start: "1", current: "9007199254740993" } },
      { scope: b, checkpoint: { start: "0", current: "0" } },
    ] } };
    assert.deepEqual(await loadNativeBinding(addonPath).runtimeStore.discoverScopes(request), expected);
    assert.deepEqual(readFileSync(f.databasePath), before);
    assert.deepEqual(await store.discoverScopes({ ...request, maxScopes: 1 }), error("TOO_LARGE"));
    assert.deepEqual(await store.discoverScopes({ ...request, maxBytes: 1 }), error("TOO_LARGE"));
    assert.deepEqual(await store.discoverScopes({ ...request, locator: { ...request.locator, agentId: "foreign" } }), error("UNRELATED_DATABASE"));
    const wire = { wireVersion: 3, databasePath: f.databasePath, command: { operation: "discover_scopes", locator: request.locator, maxScopes: 64, maxBytes: 1048576 } };
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire))), { ...expected, operation: "discover_scopes" });
    for (const command of [{ ...wire.command, extra: true }, { ...wire.command, maxScopes: 65 }, { ...wire.command, maxBytes: 1048577 }, { ...wire.command, locator: { ...request.locator, extra: true } }]) {
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ ...wire, command }))), error("INVALID_REQUEST"));
    }
    assert.deepEqual(readFileSync(f.databasePath), before);
    await store.retireLocator({ databasePath: f.databasePath, locator: request.locator });
    assert.deepEqual(await store.discoverScopes(request), error("RETIRED_SCOPE"));
  } finally { f.clean(); }
});

test("exact-record actual addon preserves observation/reflection metadata, finite cuts, lossless counters and pre-reset archive reads", async () => {
  const f = fixture();
  try {
    const store = binding.runtimeStore, scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    const db = new DatabaseSync(f.databasePath); db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n); db.close();
    ok(await store.capture(capture(f.databasePath, scope, "exact-A", '[{"role":"user","content":"evidence é \\u0000 \\u2028","timestamp":9007199254740993}]')));
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
    const record: MemoryRecord = { ...observed("exact-o", input), text: "evidence é \"quoted\" \\sequence ", metadata: { ...observed("unused", input).metadata, eventTime: { kind: "unix_millis", value: "-9223372036854775808" }, proposedClassification: { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "unresolved" }, admittedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "mixed", explanation: "accepted" } } };
    ok(await store.commitObserver({ ...scoped, batchId: "exact-O", input, records: [record] }));
    const lookup = { ...scoped, recordId: record.id, upperRevision: null, maxBytes: 1048576 };
    const found = ok(await store.readRecordHeader(lookup)).result, header = nonnull(found.header);
    assert.equal(header.createdRevision, "9007199254740994"); assert.equal(header.appendOrdinal, "0");
    assert.equal(header.scope.nativeGeneration, null); assert.deepEqual(header.admittedClassification, record.metadata.admittedClassification);
    assert.match(header.payloadDigest, /^om-record-payload-v1-sha256:[a-f0-9]{64}$/);
    const bound = { ...scoped, header, upperRevision: found.upperRevision, maxBytes: 2097152 };
    const bytes = readFileSync(f.databasePath);
    assert.deepEqual(ok(await store.readRecordBound(bound)).result, { header, record });
    assert.deepEqual(ok(await store.readRecordHeader(lookup)).result, found);
    assert.deepEqual(readFileSync(f.databasePath), bytes);
    assert.equal(ok(await store.readRecordHeader({ ...lookup, upperRevision: "9007199254740993" })).result.header, null);
    assert.equal(ok(await store.readRecordBound({ ...bound, upperRevision: "9007199254740993" })).result, null);
    assert.equal(ok(await store.readRecordHeader({ ...lookup, recordId: "missing" })).result.header, null);
    assert.equal(ok(await store.readRecordBound({ ...bound, header: { ...header, id: "missing" } })).result, null);
    assert.deepEqual(await store.readRecordHeader({ ...lookup, upperRevision: "9223372036854775807" }), error("INVALID_REQUEST"));
    for (const [field, value] of [["payloadDigest", `om-record-payload-v1-sha256:${"0".repeat(64)}`], ["appendOrdinal", "1"], ["kind", "reflection"], ["admittedClassification", { kind: "not_configured" }]] as const) {
      assert.deepEqual(await store.readRecordBound({ ...bound, header: { ...header, [field]: value } }), error("READ_BINDING_MISMATCH"));
    }
    const reflected = nonnull(ok(await store.prepareReflector({ ...scoped, processingStart: "0", limit: 64, maxBytes: 2097152 })).result);
    const reflection: MemoryRecord = { ...record, id: "exact-r", text: "reflection", derivation: { kind: "reflection", observationIds: [record.id] } };
    ok(await store.commitReflector({ ...scoped, batchId: "exact-R", input: reflected, records: [reflection] }));
    const reflectionLookup = ok(await store.readRecordHeader({ ...lookup, recordId: reflection.id })).result;
    assert.equal(reflectionLookup.header?.kind, "reflection");
    assert.deepEqual(ok(await store.readRecordBound({ ...bound, header: nonnull(reflectionLookup.header), upperRevision: reflectionLookup.upperRevision })).result?.record, reflection);
    assert.equal(ok(await store.readRecordHeader({ ...lookup, recordId: reflection.id, upperRevision: found.upperRevision })).result.header, null);
    await store.resetLocator({ databasePath: f.databasePath, locator: f.acquire.locator });
    ok(await store.capture(capture(f.databasePath, scope, "exact-B")));
    assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.readRecordBound(bound)).result, { header, record });
    assert.deepEqual(ok(await store.readRecordHeader({ ...lookup, upperRevision: found.upperRevision })).result, found);
    assert.deepEqual(await store.readRecordHeader({ ...lookup, maxBytes: 1 }), error("TOO_LARGE"));
    assert.deepEqual(await store.readRecordBound({ ...bound, maxBytes: 1 }), error("TOO_LARGE"));
    // Header lookup remains payload-free through the actual Node-API path.
    const corrupt = new DatabaseSync(f.databasePath); corrupt.prepare("UPDATE records SET payload='invalid payload' WHERE id=?").run(record.id); corrupt.close();
    assert.deepEqual(ok(await store.readRecordHeader({ ...lookup, upperRevision: found.upperRevision })).result, found);
    assert.deepEqual(await store.readRecordBound(bound), error("INVALID_STORED_DATA"));
    // Child verification does not hydrate the corrupted parent's body.
    assert.deepEqual(ok(await store.readRecordBound({ ...bound, header: nonnull(reflectionLookup.header), upperRevision: reflectionLookup.upperRevision })).result?.record, reflection);
    ok(await store.retire(scoped));
    assert.deepEqual(await store.readRecordHeader(lookup), error("RETIRED_SCOPE"));
    assert.deepEqual(await store.readRecordBound(bound), error("RETIRED_SCOPE"));
  } finally { f.clean(); }
});

test("exact-record wire binds every scope dimension before native SQL and owns requests without invoking accessors", async () => {
  const f = fixture();
  try {
    const store = binding.runtimeStore, scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    ok(await store.capture(capture(f.databasePath, scope)));
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
    ok(await store.commitObserver({ ...scoped, batchId: "exact", input, records: [observed("o", input)] }));
    const found = ok(await store.readRecordHeader({ ...scoped, recordId: "o", upperRevision: null, maxBytes: 1048576 })).result;
    const header = nonnull(found.header), request = { ...scoped, header, upperRevision: found.upperRevision, maxBytes: 2097152 };
    const absent = join(f.dir, "must-not-open.sqlite"); let calls = 0;
    const never = createRuntimeStore(() => { calls++; throw new Error("must not call"); });
    for (const key of Object.keys(scope) as (keyof RuntimeScope)[]) {
      const foreign = { ...header, scope: { ...scope, [key]: "foreign" } };
      assert.deepEqual(await never.readRecordBound({ ...request, header: foreign }), error("INVALID_REQUEST"));
      const command = { operation: "read_record_bound", scope, header: foreign, upperRevision: found.upperRevision, maxBytes: 2097152 };
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: absent, command }))), error("INVALID_REQUEST"));
      assert.equal((await store.readRecordHeader({ ...scoped, scope: { ...scope, [key]: "foreign" }, recordId: "o", upperRevision: null, maxBytes: 1048576 })).status, "error");
    }
    let accessed = false;
    for (const header of [{ ...request.header, get id() { accessed = true; return "o"; } }, new Proxy(request.header, { ownKeys() { accessed = true; return []; } }), { ...request.header, scope: { ...scope, nativeGeneration: undefined } }]) {
      assert.deepEqual(await never.readRecordBound({ ...request, header } as RecordBoundRequest), error("INVALID_REQUEST"));
    }
    for (const upperRevision of [undefined, 1, "01", "9223372036854775808"]) assert.deepEqual(await never.readRecordHeader({ ...scoped, recordId: "o", upperRevision, maxBytes: 1048576 } as any), error("INVALID_REQUEST"));
    for (const maxBytes of [0, 1048577, 1.5]) assert.deepEqual(await never.readRecordHeader({ ...scoped, recordId: "o", upperRevision: null, maxBytes }), error("INVALID_REQUEST"));
    assert.equal(calls, 0); assert.equal(accessed, false);
    const missingHeader = { ...scoped, databasePath: absent, recordId: "o", upperRevision: null, maxBytes: 1048576 };
    assert.deepEqual(await store.readRecordHeader(missingHeader), error("STORAGE_FAILURE"));
    assert.deepEqual(await store.readRecordBound({ ...request, databasePath: absent }), error("STORAGE_FAILURE"));
    assert.throws(() => readFileSync(absent), { code: "ENOENT" });
    const owned = structuredClone(request), saved = structuredClone(request);
    const pending = store.readRecordBound(owned); owned.scope.sessionId = "mutated"; (owned.header as any).id = "mutated";
    assert.deepEqual(ok(await pending).result?.header, saved.header);
    const command = { operation: "read_record_bound", scope, header, upperRevision: found.upperRevision, maxBytes: 2097152 };
    for (const mutate of [(r: any) => { delete r.header.scope.nativeGeneration; }, (r: any) => { r.header.appendOrdinal = 0; }, (r: any) => { r.header.extra = true; }, (r: any) => { delete r.upperRevision; }, (r: any) => { r.header.admittedClassification.extra = true; }]) {
      const bad = structuredClone(command); mutate(bad);
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: bad }))), error("INVALID_REQUEST"));
    }
    const db = new DatabaseSync(f.databasePath); db.exec("PRAGMA user_version=8"); db.close(); const bytes = readFileSync(f.databasePath);
    assert.deepEqual(await store.readRecordHeader({ ...scoped, recordId: "o", upperRevision: null, maxBytes: 1048576 }), error("UNSUPPORTED_SCHEMA"));
    assert.deepEqual(await store.readRecordBound(request), error("UNSUPPORTED_SCHEMA"));
    assert.deepEqual(readFileSync(f.databasePath), bytes);
  } finally { f.clean(); }
});

test("exact-record strict consumers reject forged headers, bodies, cuts, scope, metadata, provenance and output bounds", async () => {
  const f = fixture();
  try {
    const store = binding.runtimeStore, scope = ok(await store.acquire(f.acquire)).scope, scoped = { databasePath: f.databasePath, scope };
    ok(await store.capture(capture(f.databasePath, scope)));
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })).result);
    ok(await store.commitObserver({ ...scoped, batchId: "exact", input, records: [observed("o", input)] }));
    const lookup = { ...scoped, recordId: "o", upperRevision: "2", maxBytes: 1048576 };
    const headerCommand = { operation: "read_record_header", scope, recordId: "o", upperRevision: "2", maxBytes: 1048576 };
    const rawHeader = JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: headerCommand })));
    const header = nonnull(ok(await store.readRecordHeader(lookup)).result.header);
    const request = { ...scoped, header, upperRevision: "2", maxBytes: 2097152 };
    const boundCommand = { operation: "read_record_bound", scope, header, upperRevision: "2", maxBytes: 2097152 };
    const rawBound = JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: boundCommand })));
    const common = [(r: any) => { r.operation = "read"; }, (r: any) => { r.extra = true; }, (r: any) => { r.result.header.id = "foreign"; }, (r: any) => { r.result.header.kind = "unsupported"; }, (r: any) => { r.result.header.createdRevision = "3"; }, (r: any) => { r.result.header.appendOrdinal = "64"; }, (r: any) => { r.result.header.payloadDigest = "0".repeat(64); }, (r: any) => { r.result.header.admittedClassification.extra = true; }];
    for (const key of Object.keys(scope)) {
      common.push((r: any) => { r.scope[key] = "foreign"; }, (r: any) => { r.result.header.scope[key] = "foreign"; });
    }
    for (const mutate of [...common, (r: any) => { r.result.upperRevision = "3"; }, (r: any) => { r.result.upperRevision = 2; }, (r: any) => { delete r.result.header.scope.nativeGeneration; }]) {
      const reply = structuredClone(rawHeader); mutate(reply);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(reply)).readRecordHeader(lookup), error("INVALID_REPLY"));
    }
    const bodyChanges = [(r: any) => { r.result.header.kind = "reflection"; }, (r: any) => { r.result.header.payloadDigest = `om-record-payload-v1-sha256:${"0".repeat(64)}`; }, (r: any) => { r.result.header.appendOrdinal = "1"; }, (r: any) => { r.result.record.id = "foreign"; }, (r: any) => { r.result.record.text = "forged"; }, (r: any) => { r.result.record.metadata.policyRevision = "forged"; }, (r: any) => { r.result.record.metadata.admittedClassification = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "forged" }; }, (r: any) => { r.result.record.derivation.sources[0].contentDigest = "forged"; }, (r: any) => { r.result.record.metadata.eventTime.value = "-9007199254740992"; }, (r: any) => { delete r.result.record.metadata.explanation; }];
    for (const mutate of [...common, ...bodyChanges]) {
      const reply = structuredClone(rawBound); mutate(reply);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(reply)).readRecordBound(request), error("INVALID_REPLY"));
    }
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify(rawHeader)).readRecordHeader({ ...lookup, maxBytes: 1 }), error("INVALID_REPLY"));
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify(rawBound)).readRecordBound({ ...request, maxBytes: 1 }), error("INVALID_REPLY"));
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify({ ...rawBound, result: null })).readRecordBound({ ...request, maxBytes: 3 }), error("INVALID_REPLY"));
    // A matching body/header must also satisfy the caller's exact finite cut.
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify(rawBound)).readRecordBound({ ...request, upperRevision: "1" }), error("INVALID_REPLY"));
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify(error("READ_BINDING_MISMATCH"))).readRecordBound(request), error("READ_BINDING_MISMATCH"));
    for (const reply of ["{", JSON.stringify(error("protected failure")), JSON.stringify(error("INVALID_REPLY"))]) assert.deepEqual(await createRuntimeStore(() => reply).readRecordBound(request), error("INVALID_REPLY"));
  } finally { f.clean(); }
});
