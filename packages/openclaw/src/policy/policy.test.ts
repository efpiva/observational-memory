import assert from "node:assert/strict";
import { test } from "node:test";
import { createPolicyBoundary } from "./boundary.ts";
import { standalonePolicyFactory } from "./standalone.ts";
import { canonical } from "../worker-input.ts";
import type { InstalledReflectorDisclosureRequest, InstalledObserverDisclosureRequest } from "@efpiva/observational-memory/policy/types";
import { prepareEmbedding } from "../host/embeddings.ts";
import { POLICY_LIMITS } from "@efpiva/observational-memory/policy/types";
import type {
  AccessBinding, Classification, ClassificationBasis, ExposureBinding, ExposureRequest, GuardAction, InputManifest,
  ManifestItem, Outcome, Policy, PolicyBoundary, PolicyContext, PolicyFactory, PolicyHost, PolicyScope,
} from "@efpiva/observational-memory/policy/types";

const scope: PolicyScope = {
  hostNamespace: "synthetic-host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store",
  sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: undefined, pluginScopeEpoch: "epoch",
};
const nc: Classification = { kind: "not_configured" };
const embeddingConfig = { protocol: "openai-compatible", provider: "synthetic", baseUrl: "http://127.0.0.1/v1", model: "fixture", profileVersion: "space-1", dimensions: 2, auth: "host-api-key" } as const;
const embeddingRequest = () => prepareEmbedding(embeddingConfig, [item("observation")], ["verified text"], "documents").request;
const label = (id: string): Extract<Classification, { kind: "classified" }> => ({
  kind: "classified", catalogId: "fixture-v1", labelIds: [id], basis: "mixed", explanation: null,
});
const uncertain = (): Extract<Classification, { kind: "uncertain" }> => ({
  kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "Unverified fixture classification",
});
function item(kind: ManifestItem["kind"] = "source", classification: Classification = nc, id = "input"): ManifestItem {
  return { kind, id, scope: { ...scope }, contentDigest: "digest", classification };
}
function allowed<T>(result: Outcome<T>): T {
  assert.equal(result.status, "allowed", JSON.stringify(result));
  if (result.status !== "allowed") throw new Error("expected approval");
  return result.value;
}
function denied(result: Outcome<unknown>, status = "denied", code?: string) {
  assert.equal(result.status, status, JSON.stringify(result));
  if (result.status === "allowed") assert.fail("unexpected approval");
  if (code) assert.equal(result.code, code);
  assert.deepEqual(Object.keys(result).sort(), ["code", "status"]);
}
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}
function fixture(factory: unknown = standalonePolicyFactory, overrides: Partial<PolicyHost> = {}) {
  let current: PolicyContext = { scope: { ...scope }, policyRevision: "revision", classificationMode: "not_configured", trustedCaller: "caller" };
  let invalidate = () => {};
  let unsubscribed = 0;
  const accesses: AccessBinding[] = [];
  const attached: ExposureBinding[] = [];
  const host: PolicyHost = {
    apiVersion: 3,
    resolvePolicyContext: () => current,
    authorizeAccess(binding) { accesses.push(binding); return { status: "allowed" }; },
    attachExposure(binding) { attached.push(binding); return { status: "allowed", value: binding }; },
    resolveStorage(context) { return { status: "allowed", value: { context, mode: "local_database", databasePath: "/synthetic/om.sqlite" } }; },
    subscribeInvalidation(_scope, callback) { invalidate = callback; return () => { unsubscribed++; }; },
    ...overrides,
  };
  const boundary = allowed(createPolicyBoundary(scope, host, factory));
  return { boundary, host, accesses, attached, invalidate: () => invalidate(),
    current: () => current, set: (context: PolicyContext) => { current = context; }, unsubscribed: () => unsubscribed };
}
const guard = (boundary: PolicyBoundary, manifest: InputManifest = [item()], effect = () => "done") =>
  boundary.guard({ action: "model_request", manifest }, effect);
const exposure = (use: ExposureRequest["use"] = "projection"): ExposureRequest => ({
  manifest: [item()], proposed: nc, contentDigest: "output-digest", use,
});

/** Synthetic catalog only: fixture inheritance is not a universal label ordering. */
function requiredFactory(retainLower = false): PolicyFactory {
  const known = (c: Classification | undefined) => c?.kind === "classified" && c.catalogId === "fixture-v1" &&
    c.labelIds.every((id) => id === "low" || id === "high");
  const yes = { status: "allowed" };
  const no = { status: "denied" };
  return {
    apiVersion: 3,
    create(): Policy {
      return {
        apiVersion: 3,
        authorizeAccess({ request }) {
          return request.manifest.every((i) => known(i.classification)) &&
            (!("proposed" in request) || known(request.proposed)) ? yes : no;
        },
        admitClassification(_context, request) {
          if (!known(request.proposed) || !request.manifest.every((i) => known(i.classification))) return no;
          const hasHigh = request.manifest.some((i) => i.classification.kind === "classified" && i.classification.labelIds.includes("high"));
          const proposedHigh = request.proposed.kind === "classified" && request.proposed.labelIds.includes("high");
          return { status: "allowed", value: label(proposedHigh || (hasHigh && !retainLower) ? "high" : "low") };
        },
        authorizeExposure: () => yes,
        authorizeStorage: () => yes,
      };
    },
  };
}
function permissivePolicy(overrides: Partial<Policy> = {}): PolicyFactory {
  return { apiVersion: 3, create: () => ({ apiVersion: 3,
    authorizeAccess: () => ({ status: "allowed" }),
    admitClassification: (_c, r) => ({ status: "allowed", value: r.proposed }),
    authorizeExposure: () => ({ status: "allowed" }), authorizeStorage: () => ({ status: "allowed" }), ...overrides }) };
}

test("installed disclosure codec binds synthetic metadata without exposing a service ticket grant", async () => {
  const { nativeGeneration: _generation, ...owner } = scope;
  const request: InstalledObserverDisclosureRequest = { action: "installed_observer_disclosure", manifest: [item("source", nc, "source-1"), item("source", nc, "source-2")],
    disclosure: { version: 1, promptVersion: "om-observer-v5", candidateDigest: "a".repeat(64), sourceAuthorityDigest: "b".repeat(64),
      worker: { agentId: "om-worker", provider: "synthetic", model: "synthetic", api: "openai-responses" },
      ownerOrientation: { purpose: "bounded_orientation", identity: { owner, window: "1", cut: "2", viewVersion: "2", snapshotDigest: "c".repeat(64) },
        selected: [0, 1].map(n => ({ role: "owner_orientation", citable: false, id: `owner-${n}`, recordKind: "observation", classification: nc,
          headerBinding: { integrityDigest: "d".repeat(64), payloadDigest: "om-record-payload-v1-sha256:" + "e".repeat(64), birthWindow: "1", createdRevision: "2", appendOrdinal: String(n) } })) } } };
  // Synthetic metadata-only host seam, not a production disclosure capability.
  const expected = canonical(request);
  const host: PolicyHost = { apiVersion: 3, installedObserverDisclosureVersion: 1,
    resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "observational-memory" }),
    authorizeAccess: binding => ({ status: canonical(binding.request) === expected ? "allowed" : "denied" }),
    attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
  const boundary = allowed(createPolicyBoundary(scope, host)); let effects = 0;
  try {
    allowed(await boundary.guard(request, () => { effects++; }));
    for (const mutate of [
      (r: any) => { delete r.disclosure.ownerOrientation; },
      (r: any) => { r.disclosure.ownerOrientation.selected = []; },
      (r: any) => { r.disclosure.ownerOrientation.selected.reverse(); },
      (r: any) => { r.disclosure.ownerOrientation.selected[0].headerBinding.integrityDigest = "0".repeat(64); },
      (r: any) => { r.manifest = []; }, (r: any) => { r.manifest.reverse(); },
      (r: any) => { r.manifest[0].contentDigest = "substituted"; },
      (r: any) => { r.disclosure.candidateDigest = "0".repeat(64); },
      (r: any) => { r.disclosure.sourceAuthorityDigest = "0".repeat(64); },
      (r: any) => { r.disclosure.worker.model = "other"; },
      (r: any) => { r.disclosure.ownerOrientation.identity.owner.sessionId = "foreign"; },
      (r: any) => { r.disclosure.ownerOrientation.selected[0].classification = { kind: "not_configured", labelIds: [] }; },
      (r: any) => { r.disclosure.worker.api = "openai-completions"; },
    ]) {
      const changed = structuredClone(request); mutate(changed);
      assert.notEqual((await boundary.guard(changed, () => { effects++; })).status, "allowed");
    }
    denied(await boundary.guard({ action: "model_request", manifest: request.manifest }, () => { effects++; }));
    const empty = { ...request, disclosure: { ...request.disclosure, ownerOrientation: { ...request.disclosure.ownerOrientation, selected: [] } } };
    const emptyBoundary = allowed(createPolicyBoundary(scope, { ...host, authorizeAccess: (binding: AccessBinding) => ({ status: canonical(binding.request) === canonical(empty) ? "allowed" : "denied" }) }));
    try {
      allowed(await emptyBoundary.guard(empty, () => { effects++; }));
      denied(await emptyBoundary.guard({ action: "model_request", manifest: empty.manifest }, () => { effects++; }));
    } finally { emptyBoundary.dispose(); }
    const generic = permissivePolicy();
    for (const [h, p] of [[{ ...host, installedObserverDisclosureVersion: undefined }, standalonePolicyFactory], [host, generic]] as const) {
      const old = allowed(createPolicyBoundary(scope, h, p));
      try { denied(await old.guard(request, () => { effects++; })); } finally { old.dispose(); }
    }
    assert.equal(effects, 2);
  } finally { boundary.dispose(); }
});

test("owner Reflector disclosure is exact, stage-distinct and additive default-deny on both API-3 sides", async () => {
  const { nativeGeneration: _generation, ...owner } = scope;
  const request: InstalledReflectorDisclosureRequest = { action: "installed_reflector_disclosure",
    manifest: [{ ...item("read", nc, "om-installed-reflector-inventory-v1"), contentDigest: "b".repeat(64) }],
    disclosure: { version: 1, owner: { owner, activeWindow: "1" }, pageDigest: "a".repeat(64), inventoryDigest: "b".repeat(64), candidateDigest: "c".repeat(64),
      promptVersion: "om-reflector-v5", worker: { agentId: "om-worker", provider: "synthetic", model: "synthetic", api: "openai-responses" } } };
  const host: PolicyHost = { apiVersion: 3, installedReflectorDisclosureVersion: 1,
    resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "observational-memory" }),
    authorizeAccess: binding => ({ status: canonical(binding.request) === canonical(request) ? "allowed" : "denied" }),
    attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
  let effects = 0;
  const boundary = allowed(createPolicyBoundary(scope, host));
  try {
    allowed(await boundary.guard(request, () => { effects++; }));
    for (const change of [
      (r: any) => { r.manifest = []; }, (r: any) => { r.manifest[0].kind = "observation"; },
      (r: any) => { r.disclosure.owner.owner.nativeGeneration = "fabricated"; }, (r: any) => { r.disclosure.owner.activeWindow = "2"; },
      (r: any) => { r.disclosure.owner.owner.sessionId = "other"; }, (r: any) => { r.disclosure.pageDigest = "d".repeat(64); },
      (r: any) => { r.disclosure.inventoryDigest = "d".repeat(64); }, (r: any) => { r.disclosure.candidateDigest = "d".repeat(64); },
      (r: any) => { r.disclosure.worker.api = "openai-completions"; }, (r: any) => { r.disclosure.worker.model = "other"; },
      (r: any) => { r.disclosure.promptVersion = "om-observer-v5"; }, (r: any) => { r.disclosure.extra = true; },
      (r: any) => { r.disclosure.sourceAuthorityDigest = "e".repeat(64); },
    ]) {
      const changed = structuredClone(request); change(changed);
      assert.notEqual((await boundary.guard(changed, () => { effects++; })).status, "allowed");
    }
    for (const action of ["model_request", "source_access", "installed_observer_disclosure"] as const)
      assert.notEqual((await boundary.guard({ ...request, action } as any, () => { effects++; })).status, "allowed");
    for (const [h, p] of [[{ ...host, installedReflectorDisclosureVersion: undefined }, standalonePolicyFactory], [host, permissivePolicy()],
      [{ ...host, installedReflectorDisclosureVersion: undefined, installedObserverDisclosureVersion: 1 }, permissivePolicy({ installedObserverDisclosureVersion: 1 })]] as const) {
      const old = allowed(createPolicyBoundary(scope, h, p));
      try { denied(await old.guard(request, () => { effects++; })); } finally { old.dispose(); }
    }
    assert.equal(effects, 1);
  } finally { boundary.dispose(); }
});

test("embedding binding is required, closed, correspondence-exact and owned before authority awaits", async () => {
  const valid = embeddingRequest(), entered = deferred<void>(), release = deferred<void>();
  const f = fixture(standalonePolicyFactory, { async authorizeAccess(binding) {
    assert.deepEqual(binding.request, valid); entered.resolve(); await release.promise; return { status: "allowed" };
  } });
  const input = structuredClone(valid), work = f.boundary.guard(input, binding => binding.request);
  await entered.promise;
  (input.embedding.destination as any).url = "http://127.0.0.1/changed";
  (input.embedding.inputs[0] as any).serializedBytes = 1;
  release.resolve(); assert.deepEqual(allowed(await work), valid);
  const invalid = [
    { action: "embedding_request", manifest: valid.manifest }, { ...valid, proposed: nc },
    { ...valid, embedding: { ...valid.embedding, extra: true } },
    { ...valid, embedding: { ...valid.embedding, destination: { ...valid.embedding.destination, method: "GET" } } },
    { ...valid, embedding: { ...valid.embedding, profile: { ...valid.embedding.profile, owner: "other" } } },
    { ...valid, embedding: { ...valid.embedding, profile: { ...valid.embedding.profile, dimensions: 4097 } } },
    { ...valid, embedding: { ...valid.embedding, inputs: [{ ...valid.embedding.inputs[0], id: "wrong" }] } },
    { ...valid, embedding: { ...valid.embedding, purpose: "query" } },
    { ...valid, embedding: { ...valid.embedding, bodyDigest: "caller-assertion" } },
    { ...valid, manifest: [{ ...valid.manifest[0], id: "\ud800" }] },
  ];
  const checked = fixture();
  for (const request of invalid) denied(await checked.boundary.guard(request as any, () => assert.fail("invalid embedding effect")), "invalid");
  assert.equal(checked.accesses.length, 0);
});

test("construction requires compatible complete factory, policy and host capabilities", () => {
  const good = fixture();
  for (const host of [null, {}, ...[1, 2, 4, undefined].map((apiVersion) => ({ ...good.host, apiVersion })), ...["authorizeAccess", "resolvePolicyContext", "attachExposure", "resolveStorage", "subscribeInvalidation"].map((key) => ({ ...good.host, [key]: undefined }))]) {
    denied(createPolicyBoundary(scope, host), "invalid", "invalid_configuration");
  }
  for (const factory of [{}, { apiVersion: 1, create() { assert.fail("v1 factory invoked"); } },
    { apiVersion: 2, create() { assert.fail("stale factory invoked"); } },
    { apiVersion: 3, create: () => ({ apiVersion: 3 }) },
    { apiVersion: 3, create() { throw new Error("protected"); } },
    ...[1, 2, 4, undefined].map((apiVersion) => ({ apiVersion: 3, create: () => ({ ...permissivePolicy().create(), apiVersion }) }))]) {
    denied(createPolicyBoundary(scope, good.host, factory), "invalid", "invalid_configuration");
  }
  // Version refusal precedes factory construction and host subscription/effects.
  for (const version of [1, 2, 4, undefined]) {
    let creates = 0; let subscriptions = 0; let effects = 0;
    const host = { ...good.host, subscribeInvalidation() { subscriptions++; return () => {}; },
      authorizeAccess() { effects++; return { status: "allowed" }; } };
    const factory = { apiVersion: 3, create() { creates++; return permissivePolicy().create(); } };
    denied(createPolicyBoundary(scope, { ...host, apiVersion: version }, factory), "invalid");
    assert.equal(creates, 0);
    denied(createPolicyBoundary(scope, host, { ...factory, apiVersion: version }), "invalid");
    assert.equal(creates, 0);
    denied(createPolicyBoundary(scope, host, { apiVersion: 3, create: () => ({ ...factory.create(), apiVersion: version }) }), "invalid");
    assert.equal(creates, 1);
    assert.equal(subscriptions, 0); assert.equal(effects, 0);
  }
  denied(createPolicyBoundary(scope, { ...good.host, subscribeInvalidation: () => null }), "invalid");
  denied(createPolicyBoundary({ ...scope, hostNamespace: " " }, good.host), "invalid");
  good.boundary.dispose();
});

test("default guard covers non-exposure actions with explicit fresh host approval", async () => {
  const f = fixture();
  for (const action of ["source_access", "record_access", "search_rank", "model_request", "embedding_request", "commit"] as const) {
    const request = action === "embedding_request" ? embeddingRequest() : { action, manifest: [item()] };
    assert.equal(allowed(await f.boundary.guard(request, () => action)), action);
  }
  assert.equal(f.accesses.length, 6);
  // Projection/recall cannot bypass attachment through the generic callback path.
  for (const action of ["projection", "recall", "unknown"]) {
    denied(await f.boundary.guard({ action, manifest: [] } as any, () => assert.fail()), "invalid");
  }
});

test("denied, partial, truthy and throwing access/current-context replies never start an effect", async () => {
  for (const value of [{ status: "denied" }, true, { allowed: true }, { status: "allowed-ish" }, null, {}]) {
    const f = fixture(permissivePolicy(), { authorizeAccess: () => value });
    const result = await guard(f.boundary, [item()], () => assert.fail("effect started"));
    denied(result, (value as { status?: string } | null)?.status === "denied" ? "denied" : "invalid");
  }
  for (const method of ["authorizeAccess", "resolvePolicyContext"] as const) {
    const f = fixture(permissivePolicy(), { [method]: () => { throw new Error("/protected/path secret-label rationale"); } });
    const result = await guard(f.boundary, [item()], () => assert.fail());
    denied(result, "unavailable", "authority_unavailable");
    assert.ok(!JSON.stringify(result).includes("protected"));
  }
  const malformed = fixture(permissivePolicy(), { resolvePolicyContext: () => ({ scope }) });
  denied(await guard(malformed.boundary, [item()], () => assert.fail()), "invalid", "invalid_authority_reply");
  const noPolicy = fixture(permissivePolicy({ authorizeAccess: () => ({ status: "denied" }) }));
  denied(await guard(noPolicy.boundary, [item()], () => assert.fail()), "denied", "policy_denied");
  const badPolicy = fixture(permissivePolicy({ authorizeAccess: () => true }));
  denied(await guard(badPolicy.boundary, [item()], () => assert.fail()), "invalid");
  const throwingPolicy = fixture(permissivePolicy({ authorizeAccess() { throw new Error("secret"); } }));
  denied(await guard(throwingPolicy.boundary, [item()], () => assert.fail()), "unavailable");
  denied(await guard(fixture().boundary, [item()], () => { throw new Error("secret"); }), "unavailable", "effect_failed");
});

test("manifest is complete, finite, scope-exact, kind-aware and never truncated", async () => {
  const f = fixture();
  const bad = [
    [item(), item()], new Array(1), [item("source", nc, " ")], [item("source", nc, "x".repeat(1025))],
    [{ ...item(), scope: { ...scope, hostNamespace: "other" } }],
    [{ ...item(), scope: { ...scope, nativeGeneration: "invented" } }],
    [{ ...item(), scope: { ...scope, pluginScopeEpoch: "other" } }],
    [{ ...item(), contentDigest: "" }], [{ ...item(), kind: "unknown" }],
    [{ ...item(), classification: { ...label("low"), labelIds: [] } }],
    [{ ...item(), classification: { ...label("low"), labelIds: new Array(1) } }],
    [{ ...item(), classification: { ...label("low"), labelIds: ["a", "a"] } }],
    [{ ...item(), classification: { ...label("low"), labelIds: Array.from({ length: POLICY_LIMITS.labels + 1 }, (_, i) => String(i)) } }],
    [{ ...item(), classification: { ...uncertain(), explanation: "r".repeat(POLICY_LIMITS.explanationBytes + 1) } }],
    [{ ...item(), classification: { kind: "not_configured", labelIds: ["hidden"] } }],
    [{ ...item(), classification: { kind: "invalid" } }],
    Array.from({ length: POLICY_LIMITS.manifestItems + 1 }, (_, i) => item("source", nc, String(i))),
    // Per-field valid, but combined protected metadata exceeds the total cap.
    Array.from({ length: 128 }, (_, i) => item("source", { ...uncertain(), explanation: "r".repeat(POLICY_LIMITS.explanationBytes) }, String(i))),
  ];
  for (const manifest of bad) {
    denied(await guard(f.boundary, manifest as InputManifest, () => assert.fail()), "invalid");
  }
  assert.equal(f.accesses.length, 0);
  assert.equal(allowed(await guard(f.boundary, [item("source"), item("observation")])), "done");
});

test("scope, context and complete requests are owned without freezing caller objects", async () => {
  const pending = deferred<unknown>();
  const entered = deferred<void>();
  let captured: AccessBinding | undefined;
  const f = fixture(standalonePolicyFactory, { authorizeAccess(binding) { captured = binding; entered.resolve(); return pending.promise; } });
  const originalScope = { ...scope };
  const source = { ...item(), scope: originalScope };
  const request = { action: "model_request" as const, manifest: [source] };
  let observed: AccessBinding | undefined;
  const work = f.boundary.guard(request, (binding) => { observed = binding; return "done"; });
  await entered.promise;
  source.contentDigest = "changed";
  originalScope.hostNamespace = "changed";
  request.manifest.push(item("orientation", label("high")));
  assert.ok(!Object.isFrozen(source));
  assert.ok(!Object.isFrozen(originalScope));
  assert.ok(!Object.isFrozen(f.current()));
  assert.throws(() => { (captured!.request.manifest as ManifestItem[]).push(item()); }, TypeError);
  assert.throws(() => { (captured!.context.scope as { hostNamespace: string }).hostNamespace = "tampered"; }, TypeError);
  pending.resolve({ status: "allowed" });
  assert.equal(allowed(await work), "done");
  assert.equal(observed!.request.manifest.length, 1);
  assert.equal(observed!.request.manifest[0].contentDigest, "digest");
  assert.equal(observed!.context.scope.hostNamespace, "synthetic-host");
});

test("classification arrays, proposals and construction identity remain owned across awaits", async () => {
  const gate = deferred<unknown>(); const entered = deferred<void>();
  let captured!: AccessBinding;
  const f = fixture(requiredFactory(), { authorizeAccess(binding) { captured = binding; entered.resolve(); return gate.promise; } });
  f.set({ ...f.current(), classificationMode: "required" });
  const proposed = { ...label("low"), basis: "inferred" as ClassificationBasis, explanation: "proposal" };
  const input = { ...label("high"), explanation: "input" };
  const work = f.boundary.admitClassification({ manifest: [item("orientation", input)], proposed });
  await entered.promise;
  (input.labelIds as string[])[0] = "low"; (proposed.labelIds as string[])[0] = "high";
  proposed.explanation = "changed"; input.explanation = "changed";
  proposed.catalogId = "changed"; proposed.basis = "inherited";
  input.catalogId = "changed"; input.basis = "inferred";
  const checked = captured.request.manifest[0].classification;
  assert.equal(checked.kind, "classified");
  if (checked.kind === "classified") {
    assert.deepEqual(checked, { ...label("high"), explanation: "input" });
    assert.throws(() => { (checked.labelIds as string[])[0] = "low"; }, TypeError);
    assert.throws(() => { (checked as { basis: string }).basis = "inferred"; }, TypeError);
    assert.throws(() => { (checked as { explanation: string | null }).explanation = null; }, TypeError);
  }
  gate.resolve({ status: "allowed" });
  const result = allowed(await work);
  assert.deepEqual(result.proposed, { ...label("low"), basis: "inferred", explanation: "proposal" });
  assert.deepEqual(result.admitted, label("high"));

  const callerScope = { ...scope };
  const boundary = allowed(createPolicyBoundary(callerScope, fixture().host));
  callerScope.hostNamespace = "changed";
  assert.equal(allowed(await guard(boundary)), "done");
  assert.ok(!Object.isFrozen(callerScope));
});

test("every context dimension is rechecked across pending host and policy operations", async () => {
  const changes = [
    (c: PolicyContext) => ({ ...c, policyRevision: "new" }),
    (c: PolicyContext) => ({ ...c, classificationMode: "required" as const }),
    (c: PolicyContext) => ({ ...c, trustedCaller: "new" }),
    ...Object.keys({ ...scope, nativeGeneration: undefined }).map((key) => (c: PolicyContext) => ({ ...c, scope: { ...c.scope, [key]: "new" } })),
  ];
  for (const change of changes) {
    const entered = deferred<void>(); const gate = deferred<unknown>();
    const f = fixture(permissivePolicy(), { authorizeAccess() { entered.resolve(); return gate.promise; } });
    const work = guard(f.boundary, [item()], () => assert.fail());
    await entered.promise;
    f.set(change(f.current())); gate.resolve({ status: "allowed" });
    denied(await work, "stale", "context_changed");
  }
  const entered = deferred<void>(); const gate = deferred<unknown>();
  const f = fixture(permissivePolicy({ authorizeAccess() { entered.resolve(); return gate.promise; } }));
  const work = guard(f.boundary, [item()], () => assert.fail());
  await entered.promise;
  f.set({ ...f.current(), policyRevision: "new" }); gate.resolve({ status: "allowed" });
  denied(await work, "stale");
});

test("invalidation and disposal irreversibly fence and withhold late output without undo claims", async () => {
  for (const dispose of [false, true]) {
    const f = fixture(); const gate = deferred<string>(); const entered = deferred<void>();
    let performed = 0;
    const work = f.boundary.guard({ action: "commit", manifest: [item()] }, () => {
      performed++; entered.resolve(); return gate.promise;
    });
    await entered.promise;
    if (dispose) f.boundary.dispose(); else f.invalidate();
    gate.resolve("late-result");
    denied(await work, "stale", dispose ? "boundary_disposed" : "boundary_invalidated");
    assert.equal(performed, 1); // Withholding does not roll back an already-started synthetic effect.
    denied(await guard(f.boundary, [], () => assert.fail()), "stale");
    f.boundary.dispose(); f.boundary.dispose();
    assert.equal(f.unsubscribed(), 1);
  }
  const entered = deferred<void>(); const gate = deferred<unknown>();
  const f = fixture(standalonePolicyFactory, { authorizeAccess() { entered.resolve(); return gate.promise; } });
  const work = guard(f.boundary, [], () => assert.fail());
  await entered.promise; f.invalidate(); gate.resolve({ status: "allowed" });
  denied(await work, "stale");
});

test("standalone refuses all encountered restrictions, uncited inputs and required mode", async () => {
  const f = fixture();
  for (const kind of ["source", "observation", "reflection", "orientation", "search", "read"] as const) {
    for (const c of [label("high"), uncertain()]) {
      denied(await guard(f.boundary, [item(), item(kind, c, "uncited")], () => assert.fail()));
    }
  }
  denied(await f.boundary.admitClassification({ manifest: [item()], proposed: label("low") }));
  denied(await f.boundary.guard({ action: "commit", manifest: [item()], proposed: label("high") }, () => assert.fail()));
  const proposal = { kind: "not_configured" } as const;
  const admission = allowed(await f.boundary.admitClassification({ manifest: [item()], proposed: proposal }));
  assert.deepEqual(admission, { proposed: nc, admitted: nc });
  assert.notEqual(admission.proposed, proposal);
  assert.notEqual(admission.proposed, admission.admitted);
  f.set({ ...f.current(), classificationMode: "required" });
  denied(await guard(f.boundary, [], () => assert.fail()));
  denied(await f.boundary.resolveStorage());
});

test("required-label extension inherits every input and lowers only with explicit fixture permission", async () => {
  for (const retain of [false, true]) {
    const f = fixture(requiredFactory(retain));
    f.set({ ...f.current(), classificationMode: "required" });
    for (const kind of ["source", "observation", "reflection", "orientation", "search", "read"] as const) {
      const proposed = label("low");
      const inputs = [item("source", label("low")), item(kind, label("high"), "uncited")];
      const admitted = allowed(await f.boundary.admitClassification({ manifest: inputs, proposed }));
      assert.deepEqual(admitted.proposed, label("low"));
      assert.deepEqual(admitted.admitted, label(retain ? "low" : "high"));
      assert.deepEqual(inputs[1].classification, label("high"));
      assert.deepEqual(proposed, label("low"));
    }
    for (const unknown of [{ ...label("low"), catalogId: "unknown" }, label("unknown"), nc, uncertain()]) {
      denied(await f.boundary.admitClassification({ manifest: [item("source", unknown as Classification)], proposed: label("low") }));
    }
  }
  const bypass = fixture(permissivePolicy());
  bypass.set({ ...bypass.current(), classificationMode: "required" });
  denied(await bypass.boundary.admitClassification({ manifest: [], proposed: nc }), "denied", "classification_mode");
  denied(await bypass.boundary.expose({ ...exposure(), manifest: [] }, () => assert.fail()), "denied", "classification_mode");
});

test("classification replies are structurally validated and captured before later awaits", async () => {
  for (const value of [true, {}, { status: "allowed" }, { status: "allowed", value: { kind: "classified", catalogId: "c" } }]) {
    const f = fixture(permissivePolicy({ admitClassification: () => value }));
    denied(await f.boundary.admitClassification({ manifest: [], proposed: nc }), "invalid");
  }
  const returned = { ...label("high"), labelIds: ["high"] };
  let returnedReply = false;
  const reading = deferred<void>(); const gate = deferred<unknown>();
  const f = fixture();
  const second = fixture(permissivePolicy({ admitClassification() { returnedReply = true; return { status: "allowed", value: returned }; } }), {
    resolvePolicyContext() {
      if (returnedReply) { reading.resolve(); return gate.promise; }
      return f.current();
    },
  });
  const work = second.boundary.admitClassification({ manifest: [], proposed: label("low") });
  await reading.promise;
  returned.labelIds[0] = "low"; returned.catalogId = "changed"; returned.basis = "inferred"; returned.explanation = "changed";
  gate.resolve(f.current());
  assert.deepEqual(allowed(await work).admitted, label("high"));
});

test("exposure attaches exact digest, caller, use, manifest and admitted restrictions before consuming; recall repeats", async () => {
  const f = fixture(requiredFactory());
  f.set({ ...f.current(), classificationMode: "required" });
  let calls = 0;
  for (const use of ["projection", "recall", "recall"] as const) {
    calls++;
    const request = { ...exposure(use), manifest: [item("orientation", label("high"))], proposed: label("low") };
    assert.equal(allowed(await f.boundary.expose(request, (binding) => {
      assert.equal(f.attached.length, calls);
      assert.equal(f.attached.at(-1), binding);
      assert.equal(binding.context.trustedCaller, "caller");
      assert.equal(binding.contentDigest, "output-digest");
      assert.equal(binding.use, use);
      assert.deepEqual(binding.admitted, label("high"));
      assert.equal(binding.manifest[0].kind, "orientation");
      return "consumed";
    })), "consumed");
  }
  assert.equal(f.attached.length, 3);
  assert.equal(f.accesses.filter((b) => b.request.action === "recall").length, 2);
});

test("denied, stale, malformed or altered exposure bindings never reach the consumer", async () => {
  const alterations: ((b: ExposureBinding) => unknown)[] = [
    (b) => ({ ...b, contentDigest: "other" }), (b) => ({ ...b, use: "recall" }),
    (b) => ({ ...b, context: { ...b.context, trustedCaller: "other" } }),
    (b) => ({ ...b, context: { ...b.context, scope: { ...scope, persistenceDomain: "other" } } }),
    (b) => ({ ...b, manifest: [] }), (b) => ({ ...b, proposed: label("high") }),
    (b) => ({ ...b, admitted: label("high") }),
  ];
  for (const alter of alterations) {
    const f = fixture(standalonePolicyFactory, { attachExposure: (binding) => ({ status: "allowed", value: alter(binding) }) });
    denied(await f.boundary.expose(exposure(), () => assert.fail()), "invalid");
  }
  for (const value of [{ status: "denied" }, true, { status: "allowed" }]) {
    const f = fixture(standalonePolicyFactory, { attachExposure: () => value });
    denied(await f.boundary.expose(exposure(), () => assert.fail()), typeof value === "object" && value.status === "denied" ? "denied" : "invalid");
  }
  const entered = deferred<void>(); const gate = deferred<unknown>();
  let binding!: ExposureBinding;
  const f = fixture(standalonePolicyFactory, { attachExposure(b) { binding = b; entered.resolve(); return gate.promise; } });
  const work = f.boundary.expose(exposure(), () => assert.fail());
  await entered.promise;
  f.set({ ...f.current(), trustedCaller: "new" }); gate.resolve({ status: "allowed", value: binding });
  denied(await work, "stale");
});

test("v2 classifications require every explicit field and reject legacy shapes before authority effects", async () => {
  const f = fixture(permissivePolicy());
  const malformed: unknown[] = [
    { kind: "classified", catalogId: "fixture-v1", labelIds: ["high"] },
    { kind: "uncertain", rationale: "legacy" },
    { kind: "not_configured", explanation: null },
    { ...label("high"), rationale: "legacy" }, { ...uncertain(), extra: true },
    { ...label("high"), basis: "trusted" }, { ...label("high"), basis: null },
    { ...uncertain(), explanation: null }, { ...uncertain(), explanation: " \n" },
    { ...uncertain(), labelIds: ["high"] }, { ...uncertain(), catalogId: " " },
    { ...label("high"), explanation: 1 }, { ...uncertain(), labelIds: [1] },
  ];
  for (const complete of [label("high"), uncertain()]) {
    for (const key of ["kind", "catalogId", "labelIds", "basis", "explanation"]) {
      const missing: Record<string, unknown> = { ...complete };
      delete missing[key]; malformed.push(missing);
      malformed.push({ ...complete, [key]: undefined });
    }
  }
  for (const value of malformed) {
    const c = value as Classification;
    denied(await f.boundary.guard({ action: "model_request", manifest: [item("source", c)] }, () => assert.fail()), "invalid", "invalid_request");
    denied(await f.boundary.admitClassification({ manifest: [], proposed: c }), "invalid", "invalid_request");
    denied(await f.boundary.expose({ ...exposure(), proposed: c }, () => assert.fail()), "invalid", "invalid_request");
  }
  assert.equal(f.accesses.length, 0); assert.equal(f.attached.length, 0);
  for (const value of malformed) {
    const broken = fixture(permissivePolicy({ admitClassification: () => ({ status: "allowed", value }) }));
    const reply = await broken.boundary.expose(exposure(), () => assert.fail());
    denied(reply, "invalid", "invalid_authority_reply");
    assert.equal(broken.attached.length, 0);
    assert.deepEqual(reply, { status: "invalid", code: "invalid_authority_reply" });
  }
});

test("complete classified and uncertain metadata is preserved without inferring admitted basis", async () => {
  const proposals: Classification[] = [nc];
  for (const basis of ["inherited", "inferred", "mixed"] as const) {
    for (const explanation of [null, "", " verbatim\nexplanation "]) {
      proposals.push({ ...label("high"), labelIds: ["high", "low"], basis, explanation });
    }
    proposals.push({ ...uncertain(), catalogId: "fixture-v1", labelIds: ["high", "low"], basis });
  }
  proposals.push(uncertain());
  for (const proposal of proposals) {
    const admitted: Classification = { ...uncertain(), catalogId: "fixture-v1", labelIds: ["low", "high"], basis: "mixed", explanation: "Trusted fixture decision" };
    const f = fixture(permissivePolicy({ admitClassification: () => ({ status: "allowed", value: admitted }) }));
    const result = allowed(await f.boundary.admitClassification({ manifest: [item("orientation", proposal)], proposed: proposal }));
    assert.deepEqual(result.proposed, proposal); assert.deepEqual(result.admitted, admitted);
    assert.notEqual(result.proposed, proposal); assert.notEqual(result.admitted, admitted);
    assert.notEqual(result.proposed, result.admitted);
    assert.deepEqual(f.accesses[0].request.manifest[0].classification, proposal);
  }
});

test("uncertain input, proposal and authority reply are captured independently across awaits", async () => {
  const entered = deferred<void>(); const accessGate = deferred<unknown>();
  const reading = deferred<void>(); const freshGate = deferred<unknown>();
  const input = { ...uncertain(), catalogId: "fixture-v1", labelIds: ["high", "low"], basis: "inherited" as ClassificationBasis };
  const proposed = { ...uncertain(), explanation: "Proposed uncertainty" };
  const returned = { ...uncertain(), catalogId: "fixture-v1", labelIds: ["low"], basis: "inferred" as ClassificationBasis };
  const expectedInput = structuredClone(input); const expectedProposed = structuredClone(proposed); const expectedAdmitted = structuredClone(returned);
  let didReply = false; let checked!: AccessBinding;
  const current: PolicyContext = { scope, policyRevision: "revision", classificationMode: "required", trustedCaller: "caller" };
  const f = fixture(permissivePolicy({ admitClassification() { didReply = true; return { status: "allowed", value: returned }; } }), {
    authorizeAccess(binding) { checked = binding; entered.resolve(); return accessGate.promise; },
    resolvePolicyContext() { if (didReply) { reading.resolve(); return freshGate.promise; } return current; },
  });
  const work = f.boundary.admitClassification({ manifest: [item("orientation", input)], proposed });
  await entered.promise;
  input.labelIds.reverse(); input.catalogId = "changed"; input.basis = "mixed"; input.explanation = "changed";
  proposed.catalogId = "changed"; proposed.basis = "mixed"; proposed.explanation = "changed";
  const captured = checked.request.manifest[0].classification;
  assert.deepEqual(captured, expectedInput); assert.ok(Object.isFrozen(captured));
  assert.ok(Object.isFrozen(captured.labelIds));
  assert.throws(() => { (captured as { explanation: string }).explanation = "mutated"; }, TypeError);
  accessGate.resolve({ status: "allowed" });
  await reading.promise;
  returned.labelIds.push("high"); returned.catalogId = "changed"; returned.basis = "mixed"; returned.explanation = "changed";
  assert.ok(!Object.isFrozen(returned)); assert.ok(!Object.isFrozen(input)); assert.ok(!Object.isFrozen(proposed));
  freshGate.resolve(current);
  const result = allowed(await work);
  assert.deepEqual(result.proposed, expectedProposed); assert.deepEqual(result.admitted, expectedAdmitted);
  assert.notEqual(result.proposed, result.admitted); assert.ok(Object.isFrozen(result.admitted));
});

test("v2 label and UTF-8 explanation caps preserve full values and keep the aggregate manifest bound", async () => {
  assert.equal(POLICY_LIMITS.labels, 128); assert.equal(POLICY_LIMITS.explanationBytes, 8192);
  assert.equal(POLICY_LIMITS.manifestBytes, 256 * 1024);
  const labels = Array.from({ length: POLICY_LIMITS.labels }, (_, i) => `label-${i}`);
  const explanation = "é".repeat(POLICY_LIMITS.explanationBytes / 2);
  const f = fixture(permissivePolicy());
  for (const kind of ["classified", "uncertain"] as const) {
    const c: Classification = { kind, catalogId: "fixture-v1", labelIds: labels, basis: "mixed", explanation };
    const result = allowed(await f.boundary.admitClassification({ manifest: [item("source", c)], proposed: c }));
    assert.deepEqual(result.proposed, c); assert.deepEqual(result.admitted, c);
    const negative = [
      { ...c, labelIds: [...labels, "overflow"] }, { ...c, labelIds: ["duplicate", "duplicate"] },
      { ...c, explanation: `${explanation}é` }, { ...c, catalogId: "x".repeat(POLICY_LIMITS.opaqueBytes + 1) },
      { ...c, labelIds: ["x".repeat(POLICY_LIMITS.opaqueBytes + 1)] },
    ];
    for (const invalid of negative) {
      const before = f.accesses.length;
      denied(await f.boundary.admitClassification({ manifest: [], proposed: invalid }), "invalid", "invalid_request");
      assert.equal(f.accesses.length, before);
    }
  }
  const c: Classification = { ...uncertain(), catalogId: "fixture-v1", labelIds: labels, explanation };
  // Every item is valid on its own. Complete-manifest metadata must still fit.
  const oversized = Array.from({ length: 40 }, (_, i) => item("source", c, `source-${i}`));
  const before = f.accesses.length;
  denied(await guard(f.boundary, oversized, () => assert.fail()), "invalid", "invalid_request");
  assert.equal(f.accesses.length, before);
  const full = Array.from({ length: POLICY_LIMITS.manifestItems }, (_, i) => item("source", nc, `source-${i}`));
  assert.equal(allowed(await guard(f.boundary, full)), "done");
  assert.equal(f.accesses.at(-1)!.request.manifest.length, POLICY_LIMITS.manifestItems);
});

test("exposure equality binds every classified and uncertain field in all classification positions", async () => {
  for (const kind of ["classified", "uncertain"] as const) {
    const c: Classification = { kind, catalogId: "fixture-v1", labelIds: ["high", "low"], basis: "inferred", explanation: "Original explanation" };
    for (const position of ["proposed", "admitted", "manifest"] as const) {
      for (const change of [{ catalogId: "other" }, { labelIds: ["low", "high"] }, { basis: "mixed" as const }, { explanation: "Changed explanation" }]) {
        const f = fixture(permissivePolicy(), { attachExposure(binding) {
          const altered = { ...c, ...change };
          return { status: "allowed", value: position === "manifest"
            ? { ...binding, manifest: [{ ...binding.manifest[0], classification: altered }] }
            : { ...binding, [position]: altered } };
        } });
        f.set({ ...f.current(), classificationMode: "required" });
        denied(await f.boundary.expose({ ...exposure(), manifest: [item("orientation", c)], proposed: c }, () => assert.fail()), "invalid", "binding_mismatch");
      }
    }
  }
  for (const [original, altered] of [
    [{ ...label("high"), explanation: null }, { ...label("high"), explanation: "" }],
    [uncertain(), { ...uncertain(), catalogId: "fixture-v1" }],
    [uncertain(), { ...uncertain(), basis: "inherited" as const }],
  ]) {
    const f = fixture(permissivePolicy(), { attachExposure: (binding) => ({ status: "allowed", value: { ...binding, admitted: altered } }) });
    denied(await f.boundary.expose({ ...exposure(), proposed: original }, () => assert.fail()), "invalid", "binding_mismatch");
  }
  const malformed = fixture(permissivePolicy(), { attachExposure: (binding) => ({ status: "allowed", value: { ...binding, admitted: { kind: "uncertain", rationale: "SECRET" } } }) });
  denied(await malformed.boundary.expose(exposure(), () => assert.fail()), "invalid", "invalid_authority_reply");
});

test("storage returns only exact-scope host-approved absolute local paths and creates nothing", async () => {
  const f = fixture();
  const result = allowed(await f.boundary.resolveStorage());
  assert.deepEqual(result, { context: f.current(), mode: "local_database", databasePath: "/synthetic/om.sqlite" });
  assert.ok(Object.isFrozen(result));
  assert.equal(f.accesses[0].request.action, "storage_resolution");
  for (const value of [
    { status: "denied" }, true, { status: "allowed" },
    ...["relative.sqlite", "", "x".repeat(4097), "/bad\0path"].map((databasePath) => ({ status: "allowed", value: { ...result, databasePath } })),
    { status: "allowed", value: { ...result, mode: "HOD" } },
    { status: "allowed", value: { ...result, context: { ...result.context, scope: { ...scope, persistenceDomain: "other" } } } },
    { status: "allowed", value: { ...result, context: { ...result.context, trustedCaller: "other" } } },
  ]) {
    const broken = fixture(permissivePolicy(), { resolveStorage: () => value });
    denied(await broken.boundary.resolveStorage(), typeof value === "object" && value.status === "denied" ? "denied" : "invalid");
  }
  const policyDenial = fixture(permissivePolicy({ authorizeStorage: () => ({ status: "denied" }) }));
  denied(await policyDenial.boundary.resolveStorage(), "denied", "policy_denied");
  const gate = deferred<unknown>(); const entered = deferred<void>();
  const stale = fixture(permissivePolicy(), { resolveStorage() { entered.resolve(); return gate.promise; } });
  const work = stale.boundary.resolveStorage();
  await entered.promise; stale.set({ ...stale.current(), policyRevision: "new" });
  gate.resolve({ status: "allowed", value: result });
  denied(await work, "stale");
});
