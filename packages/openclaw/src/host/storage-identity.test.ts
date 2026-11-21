import assert from "node:assert/strict";
import { chmod, mkdir, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { captureFixture } from "./capture-test-fixture.ts";
import { establishStorageIdentity, readStorageIdentity } from "./storage-identity.ts";

test("atomic private metadata publishers converge and immutable binding survives restart", async () => {
  const f = await captureFixture();
  try {
    const p = { stateRoot: f.stateRoot, agentId: "main", nativeStoreId: f.nativeStore };
    const identities = await Promise.all(Array.from({ length: 8 }, () => establishStorageIdentity(p)));
    for (const identity of identities) assert.deepEqual(identity, identities[0]);
    assert.deepEqual(await readStorageIdentity(p), identities[0]);
    const plugin = join(f.stateRoot, "observational-memory"), agent = join(plugin, "main");
    for (const path of [plugin, agent]) assert.equal((await stat(path)).mode & 0o777, 0o700);
    for (const path of [join(plugin, "host-namespace.json"), join(agent, "source-store-binding.json")]) assert.equal((await stat(path)).mode & 0o777, 0o600);
    assert.deepEqual((await readdir(agent)).sort(), ["source-store-binding.json"]);
    await assert.rejects(establishStorageIdentity({ ...p, nativeStoreId: join(f.root, "moved.sqlite") }));
    assert.deepEqual(await readStorageIdentity(p), identities[0]);
  } finally { await f.clean(); }
});
test("missing/malformed namespace or binding beside state never regenerates identity", async () => {
  for (const kind of ["marker-missing", "marker-malformed", "binding-missing", "binding-malformed"] as const) {
    const f = await captureFixture();
    try {
      const p = { stateRoot: f.stateRoot, agentId: "main", nativeStoreId: f.nativeStore };
      const identity = await establishStorageIdentity(p);
      await writeFile(identity.databasePath, "owned database sentinel", { mode: 0o600 });
      const marker = join(f.stateRoot, "observational-memory", "host-namespace.json"), binding = join(f.stateRoot, "observational-memory", "main", "source-store-binding.json");
      const path = kind.startsWith("marker") ? marker : binding;
      if (kind.endsWith("missing")) await rm(path); else await writeFile(path, "{}");
      await assert.rejects(establishStorageIdentity(p), kind);
      assert.equal(await readFile(identity.databasePath, "utf8"), "owned database sentinel");
    } finally { await f.clean(); }
  }
});
test("preexisting unbound state, oversized metadata and weak directories hold without alternate paths", async () => {
  const f = await captureFixture();
  try {
    const p = { stateRoot: f.stateRoot, agentId: "main", nativeStoreId: f.nativeStore };
    const plugin = join(f.stateRoot, "observational-memory");
    await mkdir(plugin, { mode: 0o755 }); await assert.rejects(establishStorageIdentity(p));
    await chmod(plugin, 0o700); await mkdir(join(plugin, "main"), { mode: 0o700 });
    await assert.rejects(establishStorageIdentity(p));
    await rm(plugin, { recursive: true }); await establishStorageIdentity(p);
    await writeFile(join(plugin, "host-namespace.json"), "x".repeat(4097)); await assert.rejects(establishStorageIdentity(p));
    assert.deepEqual(await readdir(f.stateRoot), ["observational-memory"]);
  } finally { await f.clean(); }
});
