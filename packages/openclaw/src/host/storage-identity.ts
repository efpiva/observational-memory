import { constants } from "node:fs";
import { lstat, mkdir, open, link, unlink, readdir, realpath } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { isAbsolute, join } from "node:path";
import { plainData, id, text } from "@efpiva/observational-memory/admission-wire";
import { refuse } from "./capture-data.ts";

export interface Placement { readonly stateRoot: string; readonly agentId: string; readonly nativeStoreId: string }
export interface StorageIdentity extends Placement { readonly hostNamespace: string; readonly databasePath: string }
const missing = (e: unknown) => (e as NodeJS.ErrnoException)?.code === "ENOENT";
async function exists(path: string): Promise<boolean> {
  try { await lstat(path); return true; } catch (e) { if (missing(e)) return false; throw e; }
}
export async function existingPath(path: unknown): Promise<string> {
  const p = text(path, 4096);
  if (!isAbsolute(p) || p.includes("\0")) return refuse();
  return realpath(p);
}
async function directory(path: string, create: boolean): Promise<boolean> {
  try { if (create) await mkdir(path, { mode: 0o700 }); } catch (e) { if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e; }
  let stat;
  try { stat = await lstat(path); } catch (e) { if (!create && missing(e)) return false; throw e; }
  if (!stat.isDirectory() || stat.isSymbolicLink() || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid?.()) return refuse();
  return true;
}
async function syncDirectory(path: string): Promise<void> {
  const f = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try { await f.sync(); } finally { await f.close(); }
}
async function readMetadata(path: string): Promise<unknown | undefined> {
  let f;
  try { f = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW); } catch (e) { if (missing(e)) return undefined; throw e; }
  try {
    const s = await f.stat();
    if (!s.isFile() || s.size > 4096 || (s.mode & 0o077) !== 0 || s.uid !== process.getuid?.()) return refuse();
    const buffer = Buffer.alloc(4097);
    const { bytesRead } = await f.read(buffer, 0, buffer.length, 0);
    if (bytesRead > 4096) return refuse();
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(buffer.subarray(0, bytesRead)));
  } finally { await f.close(); }
}
/** Publish by hard link, never rename-overwrite another runtime's immutable identity. */
async function publish(directory: string, name: string, value: unknown): Promise<void> {
  const temporary = join(directory, `.identity-${randomUUID()}.tmp`);
  const f = await open(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try { await f.writeFile(JSON.stringify(value)); await f.sync(); } finally { await f.close(); }
  try {
    try { await link(temporary, join(directory, name)); } catch (e) { if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e; }
  } finally { await unlink(temporary); }
  await syncDirectory(directory);
}
function namespace(value: unknown): string {
  const v = plainData(value, ["version", "hostNamespace"]);
  if (v.version !== 1 || typeof v.hostNamespace !== "string" || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(v.hostNamespace)) return refuse();
  return v.hostNamespace;
}
function binding(value: unknown, placement: Placement, hostNamespace: string): void {
  const v = plainData(value, ["version", "hostNamespace", "agentId", "nativeStoreId"]);
  if (v.version !== 1 || v.hostNamespace !== hostNamespace || v.agentId !== placement.agentId || v.nativeStoreId !== placement.nativeStoreId) refuse();
}
function locations(p: Placement) {
  if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(p.agentId)) refuse();
  id(p.nativeStoreId);
  const plugin = join(p.stateRoot, "observational-memory"), agent = join(plugin, p.agentId);
  return { plugin, agent, databasePath: join(agent, "om.sqlite") };
}
/** Caller must already hold metadata-only standalone placement approval. */
export async function establishStorageIdentity(p: Placement): Promise<StorageIdentity> {
  if (await existingPath(p.stateRoot) !== p.stateRoot) return refuse();
  const { plugin, agent, databasePath } = locations(p);
  await directory(plugin, true);
  let marker = await readMetadata(join(plugin, "host-namespace.json"));
  if (marker === undefined) {
    // Never regenerate an identity over existing agent state. Concurrent publishers
    // can leave only private, exclusive temporary metadata files at this point.
    const names = await readdir(plugin);
    if (names.some(n => !/^\.identity-[0-9a-f-]+\.tmp$/.test(n))) {
      marker = await readMetadata(join(plugin, "host-namespace.json"));
      if (marker === undefined) return refuse();
    } else {
      await publish(plugin, "host-namespace.json", { version: 1, hostNamespace: randomUUID() });
      marker = await readMetadata(join(plugin, "host-namespace.json"));
    }
  }
  const hostNamespace = namespace(marker);
  // Publication must be durable even when another process won the link.
  await syncDirectory(plugin); await syncDirectory(p.stateRoot);
  await directory(agent, true);
  let adapter = await readMetadata(join(agent, "source-store-binding.json"));
  if (adapter === undefined) {
    const names = await readdir(agent);
    if (names.some(n => !/^\.identity-[0-9a-f-]+\.tmp$/.test(n))) {
      adapter = await readMetadata(join(agent, "source-store-binding.json"));
      if (adapter === undefined) return refuse();
    } else {
      await publish(agent, "source-store-binding.json", { version: 1, hostNamespace, agentId: p.agentId, nativeStoreId: p.nativeStoreId });
      adapter = await readMetadata(join(agent, "source-store-binding.json"));
    }
  }
  binding(adapter, p, hostNamespace);
  await syncDirectory(agent); await syncDirectory(plugin);
  const identity = Object.freeze({ ...p, hostNamespace, databasePath });
  await assertStorageIdentity(identity); return identity;
}
/** Read-only reopen for cleanup. Never adopt current configuration as old identity. */
export async function readStorageIdentity(p: Placement): Promise<StorageIdentity | undefined> {
  const { plugin, agent, databasePath } = locations(p);
  if (!await directory(plugin, false)) return undefined;
  const marker = await readMetadata(join(plugin, "host-namespace.json"));
  if (marker === undefined) return refuse();
  const hostNamespace = namespace(marker);
  if (!await directory(agent, false)) return undefined;
  const adapter = await readMetadata(join(agent, "source-store-binding.json"));
  if (adapter === undefined) return refuse();
  binding(adapter, p, hostNamespace);
  const result = Object.freeze({ ...p, hostNamespace, databasePath });
  await assertStorageIdentity(result); return result;
}
/** Create only an empty private database inode at the already approved path.
 * SQLite otherwise creates 0666 masked by the process umask. Do not change the
 * process-global umask, adopt weak files or race cancellation against this effect.
 */
export async function preparePrivateDatabase(identity: StorageIdentity): Promise<void> {
  await assertStorageIdentity(identity);
  let file;
  try { file = await open(identity.databasePath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600); }
  catch (e) { if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e; }
  if (file) { try { await file.sync(); } finally { await file.close(); } }
  await syncDirectory(join(identity.stateRoot, "observational-memory", identity.agentId));
  await assertStorageIdentity(identity);
}
/** Load the immutable store association without guessing from current session IDs. */
export async function readBoundStore(stateRoot: string, agentId: string): Promise<string | undefined> {
  const plugin = join(stateRoot, "observational-memory"), agent = join(plugin, agentId);
  if (!await directory(plugin, false)) return undefined;
  namespace(await readMetadata(join(plugin, "host-namespace.json")));
  if (!await directory(agent, false)) return undefined;
  const raw = await readMetadata(join(agent, "source-store-binding.json"));
  const v = plainData(raw, ["version", "hostNamespace", "agentId", "nativeStoreId"]);
  return id(v.nativeStoreId);
}
export async function assertStorageIdentity(identity: StorageIdentity): Promise<void> {
  if (await existingPath(identity.stateRoot) !== identity.stateRoot) return refuse();
  const { plugin, agent, databasePath } = locations(identity);
  if (!await directory(plugin, false) || !await directory(agent, false)) return refuse();
  if (namespace(await readMetadata(join(plugin, "host-namespace.json"))) !== identity.hostNamespace) return refuse();
  binding(await readMetadata(join(agent, "source-store-binding.json")), identity, identity.hostNamespace);
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    const path = databasePath + suffix;
    if (await exists(path)) {
      const s = await lstat(path);
      if (!s.isFile() || s.isSymbolicLink() || (s.mode & 0o077) !== 0 || s.uid !== process.getuid?.()) refuse();
    }
  }
}
