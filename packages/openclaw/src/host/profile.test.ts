import assert from "node:assert/strict";
import { test } from "node:test";
import { selectHostProfile } from "./profile.ts";

const target = { nodeVersion: "v24.22.2", platform: "darwin", arch: "arm64" };
const worker = () => ({ agentId: "om-worker", sourceAgentIds: ["main", "research"] });
function fixture() {
  const calls: string[] = [];
  const noCall = () => { calls.push("called"); assert.fail("profile selection must not call the host"); };
  return {
    calls,
    version: "0.1.0-plugin",
    config: { tools: { toolSearch: false }, agents: { entries: { main: {}, "om-worker": { contextInjection: "never" }, research: {} } } },
    registerContextEngine: noCall, registerService: noCall, registerTool: noCall, on: noCall,
    lifecycle: { onDispose: noCall, registerRuntimeLifecycle: noCall, signal: new AbortController().signal },
    runtime: {
      version: "2026.11.5", config: { current: noCall }, state: { resolveStateDir: noCall },
      agent: { resolveAgentDir: noCall, resolveAgentWorkspaceDir: noCall, runEmbeddedAgent: noCall,
        session: { getSessionEntryAsync: noCall, resolveStorePath: noCall } },
      modelConfig: { resolveDefaultModelForAgent: noCall, resolveAllowedModelRef: noCall },
      modelAuth: { resolveApiKeyForProvider: noCall },
    },
  };
}
const refused = (code: string) => ({ status: "refused", code });

test("selects exact runtime version independently of plugin version, without calling host methods", () => {
  const api = fixture();
  const result = selectHostProfile(api, worker(), target);
  assert.equal(result.status, "selected");
  if (result.status !== "selected") assert.fail();
  assert.equal(result.profile, "openclaw-2026.11.5");
  assert.deepEqual(result.target, { runtimeVersion: "2026.11.5", ...target });
  assert.equal(result.qualified, false);
  assert.ok(result.heldProductOperations.includes("policy_admission"));
  assert.ok(result.heldProductOperations.includes("model_selection_and_auth"));
  assert.ok(result.heldProductOperations.includes("packed_plugin_acceptance"));
  api.version = "2026.11.5";
  api.runtime.version = "2026.11.4";
  assert.deepEqual(selectHostProfile(api, worker(), target), refused("unsupported_target"));
  api.runtime.version = "";
  assert.deepEqual(selectHostProfile(api, worker(), target), refused("unsupported_target"));
  assert.deepEqual(selectHostProfile(null, worker(), target), refused("unsupported_target"));
});

test("accepts trusted proxied host facades while keeping config/worker snapshots strict", () => {
  const api = fixture();
  const runtime = api.runtime;
  runtime.agent.session = new Proxy(runtime.agent.session, {});
  runtime.agent = new Proxy(runtime.agent, {});
  runtime.config = new Proxy(runtime.config, {});
  runtime.state = new Proxy(runtime.state, {});
  runtime.modelConfig = new Proxy(runtime.modelConfig, {});
  runtime.modelAuth = new Proxy(runtime.modelAuth, {});
  api.runtime = new Proxy(runtime, { get: (owner, key, receiver) => Reflect.get(owner, key, receiver) });
  api.lifecycle = new Proxy(api.lifecycle, {});
  const host = new Proxy(api, {});
  assert.equal(selectHostProfile(host, worker(), target).status, "selected");
  assert.deepEqual(api.calls, []);
  api.runtime.version = "2026.11.4";
  assert.deepEqual(selectHostProfile(host, worker(), target), refused("unsupported_target"));
  api.runtime.version = "2026.11.5";
  Object.defineProperty(runtime.modelAuth, "resolveApiKeyForProvider", { value: undefined });
  assert.deepEqual(selectHostProfile(host, worker(), target), refused("missing_capability"));
  for (const mutate of [
    (value: ReturnType<typeof fixture>) => { value.config = new Proxy(value.config, {}); },
    (value: ReturnType<typeof fixture>) => { value.config.agents.entries = new Proxy(value.config.agents.entries, {}); },
  ]) {
    const value = fixture(); mutate(value);
    assert.deepEqual(selectHostProfile(value, worker(), target), refused("invalid_worker_config"));
  }
  assert.deepEqual(selectHostProfile(fixture(), new Proxy(worker(), {}), target), refused("invalid_worker_config"));
  const thrown = fixture();
  thrown.runtime = new Proxy(thrown.runtime, { get() { throw new Error("must-not-escape-host-secret"); } });
  assert.deepEqual(selectHostProfile(thrown, worker(), target), refused("missing_capability"));
});

test("refuses every absent or non-callable required method and absent lifecycle signal before calls", () => {
  const paths = [
    "registerContextEngine", "registerService", "registerTool", "on",
    "lifecycle.onDispose", "lifecycle.registerRuntimeLifecycle", "runtime.config.current",
    "runtime.state.resolveStateDir", "runtime.agent.resolveAgentDir", "runtime.agent.resolveAgentWorkspaceDir",
    "runtime.agent.runEmbeddedAgent", "runtime.agent.session.getSessionEntryAsync", "runtime.agent.session.resolveStorePath",
    "runtime.modelConfig.resolveDefaultModelForAgent", "runtime.modelConfig.resolveAllowedModelRef",
    "runtime.modelAuth.resolveApiKeyForProvider", "lifecycle.signal",
  ];
  for (const path of paths) {
    for (const value of [undefined, "not-callable"]) {
      const api = fixture();
      const keys = path.split(".");
      let owner: Record<string, unknown> = api;
      for (const key of keys.slice(0, -1)) owner = owner[key] as Record<string, unknown>;
      owner[keys.at(-1)!] = value;
      assert.deepEqual(selectHostProfile(api, worker(), target), refused("missing_capability"), path);
      assert.deepEqual(api.calls, [], path);
    }
  }
});

test("restricts Node, platform and architecture to the evidenced exact target", () => {
  for (const change of [{ nodeVersion: "v24.22.1" }, { nodeVersion: "v25.0.0" }, { platform: "win32" }, { arch: "x64" }, { platform: "linux", arch: "ia32" }]) {
    assert.deepEqual(selectHostProfile(fixture(), worker(), { ...target, ...change }), refused("unsupported_target"));
  }
  for (const arch of ["x64", "arm64"]) {
    const api = fixture();
    const selected = selectHostProfile(api, worker(), { ...target, platform: "linux", arch });
    assert.equal(selected.status, "selected");
    if (selected.status === "selected") assert.deepEqual(selected.target, { runtimeVersion: "2026.11.5", ...target, platform: "linux", arch });
    assert.deepEqual(api.calls, []);
  }
  assert.equal(selectHostProfile(fixture(), worker()).status,
    process.version === target.nodeVersion && ((process.platform === "darwin" && process.arch === "arm64")
      || (process.platform === "linux" && ["x64", "arm64"].includes(process.arch))) ? "selected" : "refused");
});

test("requires explicit never-injected worker and object sources in pinned agents.entries", () => {
  const entries = fixture().config.agents.entries;
  const malformedEntries = [
    undefined, null, [], "not-entries", {},
    { main: {}, research: {} },
    { ...entries, "om-worker": {} },
    { ...entries, "om-worker": { contextInjection: "always" } },
    ...[undefined, null, [], "not-an-agent", () => {}].flatMap(value => [
      { ...entries, "om-worker": value }, { ...entries, research: value },
    ]),
    { main: {}, "om-worker": { contextInjection: "never" } },
    Object.assign(Object.create({ research: {} }), { main: {}, "om-worker": { contextInjection: "never" } }),
  ];
  for (const value of malformedEntries) {
    const api = fixture();
    // A valid older list must not mask a malformed or missing entries object.
    Object.defineProperty(api, "config", { value: { agents: { entries: value,
      list: [{ id: "main" }, { id: "research" }, { id: "om-worker", contextInjection: "never" }] } } });
    assert.deepEqual(selectHostProfile(api, worker(), target), refused("invalid_worker_config"));
    assert.deepEqual(api.calls, []);
  }
  const legacy = fixture();
  Object.defineProperty(legacy, "config", { value: { agents: {
    list: [{ id: "main" }, { id: "research" }, { id: "om-worker", contextInjection: "never" }],
  } } });
  assert.deepEqual(selectHostProfile(legacy, worker(), target), refused("invalid_worker_config"));
  for (const intent of [
    { agentId: "bad/id", sourceAgentIds: ["main"] },
    { agentId: "om-worker", sourceAgentIds: [] },
    { agentId: "om-worker", sourceAgentIds: ["main", "main"] },
    { agentId: "om-worker", sourceAgentIds: ["om-worker"] },
    { agentId: "om-worker", sourceAgentIds: ["MAIN"] },
  ]) assert.deepEqual(selectHostProfile(fixture(), intent, target), refused("invalid_worker_config"));
});

test("requires preconfigured disabled Tool Search without changing config or executing getters", () => {
  for (const toolSearch of [false, { enabled: false }]) {
    const api = fixture();
    const config = { ...api.config, tools: { toolSearch } };
    const before = structuredClone(config);
    Object.defineProperty(api, "config", { value: config });
    assert.equal(selectHostProfile(api, worker(), target).status, "selected");
    assert.deepEqual(config, before);
    assert.equal(Object.isFrozen(config.tools), false);
    if (typeof toolSearch === "object") assert.equal(Object.isFrozen(toolSearch), false);
    assert.deepEqual(api.calls, []);
  }
  let getterCalls = 0;
  const getter = { get enabled() { getterCalls++; return false; } };
  const toolsGetter = { get toolSearch() { getterCalls++; return false; } };
  for (const tools of [undefined, {}, { toolSearch: undefined }, { toolSearch: true }, { toolSearch: {} },
    { toolSearch: { enabled: true } }, { toolSearch: { enabled: "false" } }, { toolSearch: "false" },
    { toolSearch: null }, { toolSearch: [] }, { toolSearch: Object.create({ enabled: false }) },
    { toolSearch: getter }, toolsGetter]) {
    const api = fixture();
    Object.defineProperty(api, "config", { value: { ...api.config, tools } });
    assert.deepEqual(selectHostProfile(api, worker(), target), refused("unsupported_tool_discovery"));
    assert.deepEqual(api.calls, []);
  }
  assert.equal(getterCalls, 0);
  const malformedWorker = fixture();
  Object.defineProperty(malformedWorker, "config", { value: { tools: { toolSearch: true } } });
  assert.deepEqual(selectHostProfile(malformedWorker, worker(), target), refused("invalid_worker_config"));
});

test("copies and freezes only descriptor data, without retaining or freezing caller objects", () => {
  const api = fixture();
  const intent = worker();
  const before = structuredClone(api.config);
  const result = selectHostProfile(api, intent, target);
  assert.equal(result.status, "selected");
  if (result.status !== "selected") assert.fail();
  assert.deepEqual(api.config, before);
  for (const value of [api, api.runtime, api.config, api.config.agents, api.config.agents.entries,
    api.config.agents.entries["om-worker"], intent, intent.sourceAgentIds]) assert.equal(Object.isFrozen(value), false);
  for (const value of [result, result.target, result.worker, result.worker.sourceAgentIds,
    result.heldProductOperations]) assert.equal(Object.isFrozen(value), true);
  assert.notEqual(result.worker, intent);
  assert.notEqual(result.worker.sourceAgentIds, intent.sourceAgentIds);
  intent.agentId = "changed";
  intent.sourceAgentIds[0] = "changed";
  api.config.agents.entries["om-worker"].contextInjection = "always";
  assert.deepEqual(result.worker, worker());
  assert.throws(() => { (result.worker.sourceAgentIds as string[]).push("extra"); }, TypeError);
  assert.deepEqual(Object.keys(result).sort(), ["heldProductOperations", "profile", "qualified", "status", "target", "worker"]);
});

test("does not execute config snapshot accessors or expose arbitrary error text", () => {
  const api = fixture();
  Object.defineProperty(api.config.agents.entries["om-worker"], "contextInjection", {
    get() { assert.fail("must not execute snapshot getter"); },
  });
  assert.deepEqual(selectHostProfile(api, worker(), target), refused("invalid_worker_config"));
  const sourceAccessor = fixture();
  Object.defineProperty(sourceAccessor.config.agents.entries, "research", {
    get() { assert.fail("must not execute source entry getter"); },
  });
  assert.deepEqual(selectHostProfile(sourceAccessor, worker(), target), refused("invalid_worker_config"));
  Object.defineProperty(api, "config", { get() { assert.fail("must not execute config getter"); } });
  assert.deepEqual(selectHostProfile(api, worker(), target), refused("invalid_worker_config"));
});
