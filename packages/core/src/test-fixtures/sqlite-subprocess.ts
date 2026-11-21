/** Synthetic addon-test SQL only. Never load node:sqlite into the addon process:
 * independent SQLite builds must own file locks from independent processes. */
import { spawnSync } from "node:child_process";
import { deserialize, serialize } from "node:v8";
const script = `
  import { DatabaseSync } from 'node:sqlite';
  import { readFileSync, writeFileSync } from 'node:fs';
  import { deserialize, serialize } from 'node:v8';
  const r = deserialize(readFileSync(0));
  const db = new DatabaseSync(process.argv[1]);
  let result;
  try {
    if (r.operation === 'exec') result = db.exec(r.sql);
    else if (r.operation !== 'open') result = db.prepare(r.sql)[r.operation](...r.parameters);
  } finally { db.close(); }
  writeFileSync(1, serialize(result));
`;
/** Only synchronous, connection-independent SQL from synthetic tests is supported.
 * Transactions/locks use the existing native_admission_fixture child instead. */
export class DatabaseSync {
  private readonly path: string;
  constructor(path: string) { this.path = path; this.call("open"); }
  private call(operation: string, sql?: string, parameters: unknown[] = []): any {
    const input = serialize({ operation, sql, parameters });
    if (input.length > 12 * 1024 * 1024) throw Error("SQL_FIXTURE_TOO_LARGE");
    const child = spawnSync(process.execPath, ["--input-type=module", "-e", script, this.path], { input, maxBuffer: 16 * 1024 * 1024, timeout: 10000 });
    if (child.error || child.status !== 0) throw Error("SQL_FIXTURE_FAILURE");
    return deserialize(child.stdout);
  }
  exec(sql: string): void { this.call("exec", sql); }
  prepare(sql: string) {
    return {
      run: (...parameters: unknown[]) => this.call("run", sql, parameters),
      get: (...parameters: unknown[]) => this.call("get", sql, parameters),
      all: (...parameters: unknown[]) => this.call("all", sql, parameters),
    };
  }
  close(): void { /* Each fixed test operation has already closed its child DB. */ }
}
