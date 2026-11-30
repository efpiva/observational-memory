import assert from "node:assert/strict";
import { test } from "node:test";
import { createInstalledExtractionDriver } from "./installed-extraction-driver.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { InstalledObserverPublicationResult, InstalledReflectorPublicationResult } from "./workers.ts";

function fixture(options: {
  observer?: InstalledObserverPublicationResult;
  reflectors?: InstalledReflectorPublicationResult[];
  route?: "history_first" | "live_only";
  intake?: "sealed" | "no_boundary";
  newerWake?: boolean;
} = {}) {
  const controller = new AbortController(), order: string[] = [];
  let wake = "1", reflected = 0;
  const context = {
    signal: controller.signal, dispatch: { scope: {}, wake },
    refresh() { order.push("refresh"); return { wake }; },
    binding: { signal: controller.signal,
      async verifyInstalledExtraction() { order.push("verify"); return options.route ?? "live_only"; },
      async intakeHistory() { order.push("intake"); return { status: options.intake ?? "sealed" }; },
      async publishInstalledReflector() { order.push("reflector"); return options.reflectors?.[reflected++] ?? { status: "no_work", reason: "empty" }; },
      async publishInstalledObserver() { order.push("observer"); if (options.newerWake) wake = "2"; return options.observer ?? { status: "no_work", reason: "drained" }; },
    },
  } as unknown as ServiceDriveContext;
  return { context, order, controller, run: () => createInstalledExtractionDriver()(context) };
}

test("installed extraction finite state mapping: only explicit drained plus empty is caught up", async () => {
  for (const reason of ["drained", "pending_history", "pending_reflector", "unsupported_pending_delivery", "no_binding", "end", "cannot_fit", "unknown"]) {
    const f = fixture({ observer: { status: "no_work", reason } });
    assert.equal(await f.run(), reason === "drained" ? "caught_up" : "failed", reason);
    assert.deepEqual(f.order.filter(v => v !== "refresh"), ["verify", "verify", "reflector", "verify", "observer"]);
  }
  assert.equal(await fixture({ newerWake: true }).run(), "yield");
  assert.equal(await fixture({ reflectors: [{ status: "no_work", reason: "blocked" }] }).run(), "failed");
});

test("installed extraction: confirmed progress yields, but refusal and unknown issuance never self-rearm", async () => {
  const progress = { status: "saved", records: 1, progress: {} } as InstalledReflectorPublicationResult;
  const observed = { status: "saved", records: 1, progress: {}, source: "historical" } as InstalledObserverPublicationResult;
  const prior = fixture({ reflectors: [progress] });
  assert.equal(await prior.run(), "yield"); assert.equal(prior.order.includes("observer"), false);
  for (const status of ["refused", "unconfirmed"] as const) {
    const before = fixture({ reflectors: [{ status }] });
    assert.equal(await before.run(), "failed"); assert.equal(before.order.includes("observer"), false);
    const observer = fixture({ observer: { status }, newerWake: true });
    assert.equal(await observer.run(), "failed"); assert.equal(observer.order.filter(v => v === "reflector").length, 1);
    const after = fixture({ observer: observed, reflectors: [{ status: "no_work", reason: "empty" }, { status }] });
    assert.equal(await after.run(), "failed");
  }
  for (const reason of ["empty", "blocked"] as const) {
    const f = fixture({ observer: observed, reflectors: [{ status: "no_work", reason: "blocked" }, { status: "no_work", reason }] });
    assert.equal(await f.run(), "yield"); assert.equal(f.order.filter(v => v === "observer").length, 1);
    assert.equal(f.order.filter(v => v === "reflector").length, 2);
  }
});

test("installed extraction requires confirmed intake seal and fresh activation checks before each effect", async () => {
  const failed = fixture({ route: "history_first", intake: "no_boundary" });
  assert.equal(await failed.run(), "failed"); assert.equal(failed.order.includes("reflector"), false);
  const sealed = fixture({ route: "history_first" });
  assert.equal(await sealed.run(), "caught_up");
  assert.deepEqual(sealed.order.filter(v => v !== "refresh"), ["verify", "intake", "verify", "reflector", "verify", "observer"]);
  const aborted = fixture(); aborted.controller.abort();
  assert.equal(await aborted.run(), "failed"); assert.deepEqual(aborted.order, []);
  const stale = fixture();
  stale.context.binding.verifyInstalledExtraction = async () => { throw Error("stale"); };
  assert.equal(await stale.run(), "failed"); assert.equal(stale.order.includes("reflector"), false);
});
