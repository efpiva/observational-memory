// Local synthetic policy/lifecycle doubles only. No host, store or provider.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { PolicyHost } from "@efpiva/observational-memory/policy/types";
import { createInstalledMaintenanceReadTool } from "./installed-maintenance-read-tool.ts";
import { candidate, worker } from "./installed-maintenance-test-fixture.ts";

test("maintenance handoff retains initial and delivered-owner fences until synchronous release", async () => {
  for (const mode of ["allowed", "initial-denied", "owner-denied", "earlier-revoked", "late-revoked", "disposed", "stale", "teardown-revoked", "unsubscribe-revoked"] as const) {
    const { c, scope } = await candidate("observation");
    let final = false, active = true, stopped = false, initialFence: (() => void) | undefined;
    const subscriptions = new Set<() => void>();
    const host: PolicyHost = {
      apiVersion: 3, installedMaintenanceDisclosureVersion: 1, installedMaintenanceToolDeliveryVersion: 1,
      resolvePolicyContext: bound => ({ scope: bound, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "observational-memory" }),
      authorizeAccess(binding) {
        if (final && binding.request.action === "installed_maintenance_disclosure") {
          initialFence = [...subscriptions][0];
          if (mode === "initial-denied") return { status: "denied" };
        }
        if (final && binding.request.action === "installed_maintenance_tool_delivery") {
          if (mode === "owner-denied") return { status: "denied" };
          if (mode === "earlier-revoked") initialFence!();
        }
        return { status: "allowed" };
      },
      subscribeInvalidation(_bound, invalidate) {
        subscriptions.add(invalidate);
        return () => { subscriptions.delete(invalidate); if (final && mode === "unsubscribe-revoked") initialFence?.(); };
      },
      attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
    };
    type Prepared = Parameters<typeof createInstalledMaintenanceReadTool>[0]["prepared"];
    const unused = async (): Promise<never> => { throw Error("unused synthetic operation"); };
    const prepared: Prepared = {
      status: "prepared", candidate: c,
      get request(): Prepared["request"] { throw Error("unused synthetic publication capture"); },
      pressure: { identity: c.recorderRequest.binding.identity, recordCount: 0, emittedBytes: 0, estimatedTokens: 0,
        rendererVersion: "om-owner-memory-jsonl-v1", estimatorVersion: "utf8-ceil-div4-v1", pressureTokens: 1, targetTokens: 1, underPressure: true },
      get attachment(): Prepared["attachment"] { throw Error("unused synthetic attachment"); },
      searchLimits: { maxCalls: 1, maxResults: 1 },
      async renew() { if (!active) throw Error("synthetic disposed"); },
      dispose() { active = false; c.recorder.abandon(); },
      async readNode() { return null; }, readKnown: unused, readSearchExcerpt: unused, readEdge: unused,
    };
    const tool = await createInstalledMaintenanceReadTool({ prepared, scope: { ...scope, nativeGeneration: scope.nativeGeneration! }, worker,
      invocationId: "synthetic-handoff", host, current() { if (stopped) throw Error("synthetic stale lifecycle"); },
      ledger: { claim() {}, fits: () => true, deliver() {} } });
    try {
      // A synthetic unavailable lookup still has a delivered-owner grant. The
      // worker integration control covers actual full-read and source evidence.
      await tool.execute("call_synthetic", { ids: ["synthetic-missing"] });
      final = true;
      if (mode === "initial-denied" || mode === "owner-denied") {
        await assert.rejects(tool.prepareHandoff(), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
        continue;
      }
      const handoff = await tool.prepareHandoff();
      try {
        if (mode === "late-revoked") initialFence!();
        if (mode === "disposed") tool.dispose();
        if (mode === "stale") stopped = true;
        const release = () => handoff.release("synthetic-finished", () => {
          tool.dispose();
          if (mode === "teardown-revoked") initialFence!();
        });
        if (mode === "allowed") assert.equal(release(), "synthetic-finished");
        else assert.throws(release);
        assert.throws(() => handoff.release("synthetic-replay", () => {}), "one-shot release");
      } finally { handoff.dispose(); }
    } finally { tool.dispose(); assert.equal(subscriptions.size, 0); }
  }
});
