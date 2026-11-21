import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import type { ServiceScheduler } from "./service.ts";

/** Test-only owner context. Dispatch may be held independently of source ACK. */
export const invocationContext = new AsyncLocalStorage<{ live: boolean; owner: string }>();
export function hostScheduler(automatic = true) {
  const controller = new AbortController();
  const context = { live: true, owner: "service" };
  const jobs: { id: string; canceled: boolean; started: boolean; promise?: Promise<unknown>; run(): Promise<unknown> }[] = [];
  let reject = false;
  const scheduler: ServiceScheduler = {
    version: 1, signal: controller.signal,
    schedule(options) {
      assert.equal(this, scheduler); assert.equal(options.delayMs, 0);
      if (reject || controller.signal.aborted) throw new Error("protected scheduler refusal");
      assert.ok(!jobs.some(j => j.id === options.id));
      const job = { id: options.id, canceled: false, started: false, promise: undefined as Promise<unknown> | undefined,
        run() {
          // Deliberately permit retained callbacks after cancel, to test local fences.
          job.started = true;
          return job.promise = invocationContext.run(context, () => Promise.resolve(options.run()));
        } };
      jobs.push(job);
      if (automatic) queueMicrotask(() => { if (!job.canceled) void job.run(); });
      return { cancel() { job.canceled = true; }, async stop() { job.canceled = true; await job.promise; } };
    },
  };
  return { scheduler, jobs, controller, setRefused(value: boolean) { reject = value; } };
}
