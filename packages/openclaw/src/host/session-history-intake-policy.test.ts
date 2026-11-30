import assert from "node:assert/strict";
import { test } from "node:test";
import { createPolicyBoundary } from "../policy/boundary.ts";
import type { PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";

const scope: PolicyScope = { hostNamespace: "synthetic", persistenceDomain: "domain", agentId: "main", nativeStoreId: "native",
  sessionKey: "agent:main:main", sessionId: "session", lineageId: "lineage", pluginScopeEpoch: "epoch" };
test("v3 native-container request is closed and distinct from generic source access and requires current standalone caller", async () => {
  let approvals = 0, effects = 0;
  let trustedCaller = "observational-memory", classificationMode: "not_configured" | "required" = "not_configured";
  const host: PolicyHost = { apiVersion: 3,
    resolvePolicyContext: () => ({ scope, policyRevision: "rev", classificationMode, trustedCaller }),
    authorizeAccess() { approvals++; return { status: "allowed" }; },
    attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {},
  };
  const made = createPolicyBoundary(scope, host); if (made.status !== "allowed") assert.fail();
  const boundary = made.value, request = { action: "native_history_container_read" as const, manifest: [], container: { bindingDigest: "a".repeat(64) } };
  try {
    for (const bad of [{ action: request.action, manifest: [] }, { ...request, container: true }, { ...request, extra: true },
      { ...request, container: { ...request.container, path: "/caller-selected" } }, { ...request, container: { bindingDigest: "unbounded" } },
      { ...request, manifest: [{ kind: "read", id: "body", scope, contentDigest: "body", classification: { kind: "not_configured" } }] },
      { ...request, proposed: { kind: "not_configured" } }]) {
      assert.equal((await boundary.guard(bad as any, () => { effects++; })).status, "invalid");
    }
    assert.equal(approvals, 0); assert.equal(effects, 0);
    trustedCaller = "foreground-tool";
    assert.equal((await boundary.guard(request, () => { effects++; })).status, "denied");
    trustedCaller = "observational-memory"; classificationMode = "required";
    assert.equal((await boundary.guard(request, () => { effects++; })).status, "denied");
    classificationMode = "not_configured";
    assert.equal((await boundary.guard(request, () => { effects++; })).status, "allowed"); assert.equal(effects, 1);
    for (const version of [undefined, 1, 2]) assert.equal(createPolicyBoundary(scope, { ...host, apiVersion: version }).status, "invalid");
  } finally { boundary.dispose(); }
});
