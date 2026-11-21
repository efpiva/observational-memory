// Public passive hooks only. Production is independently installed and registered.
import assert from 'node:assert/strict';
import { appendFileSync } from 'node:fs';
const file = process.env.OM_ALPHA_RECEIPTS;
let count = 0;
function record(kind, fields = {}) {
  assert.ok(++count <= 2048, 'alpha_receipt_bound');
  const row = JSON.stringify({ kind, pid: process.pid, at: Date.now(), ...fields });
  assert.ok(Buffer.byteLength(row) <= 2 * 1048576, 'alpha_receipt_bytes');
  appendFileSync(file, row + '\n', { mode: 0o600 });
}
export default {
  id: 'om-alpha-observer', name: 'Passive alpha fixture observer',
  register(api) {
    record('observer-registered');
    api.on('gateway_start', e => record('gateway-ready', { port: e.port }));
    for (const kind of ['llm_input', 'llm_output', 'before_message_write', 'agent_end', 'session_end']) {
      api.on(kind, (event, context) => record(kind, { event, context: Object.fromEntries(['agentId','runId','sessionKey','sessionId'].filter(k => context[k] !== undefined).map(k => [k, context[k]])) }));
    }
    api.registerGatewayMethod('omAlpha.audit', async ({ params, client, sessionAccessAuthority: authority, respond }) => {
      function current() {
        const scopes = client?.connect?.scopes;
        assert.ok(Array.isArray(scopes) && [...scopes].every(scope => typeof scope === 'string') && scopes.includes('operator.admin'));
        assert.ok(authority && authority.sandboxRequired === false);
        assert.equal(typeof authority.assertCurrent, 'function'); authority.assertCurrent();
      }
      try {
        current();
        assert.deepEqual(Object.keys(params), ['sessionKey']);
        assert.equal(params.sessionKey, authority.target.sessionKey);
        assert.equal(authority.target.agentId, 'main');
        assert.ok(params.sessionKey.startsWith('agent:main:alpha-'));
        const sdkPath = 'openclaw/plugin-sdk/session-store-runtime';
        const sdk = await import(sdkPath); current();
        const cfg = api.runtime.config.current();
        const storePath = sdk.resolveStorePath(cfg.session?.store, { agentId: 'main' });
        current();
        const events = await sdk.loadTranscriptEvents({ agentId: 'main', sessionKey: params.sessionKey, sessionId: authority.target.sessionId, storePath });
        current(); assert.ok(Array.isArray(events) && events.length <= 256);
        assert.ok(Buffer.byteLength(JSON.stringify(events)) <= 2 * 1048576);
        current(); respond(true, { sessionKey: params.sessionKey, sessionId: authority.target.sessionId, events });
      } catch { respond(false, undefined, { code: 'UNAVAILABLE', message: 'Synthetic alpha audit refused' }); }
    }, { scope: 'operator.write', profileAccess: 'required', sessionAccess: { mode: 'write' } });
    api.lifecycle.onDispose(() => record('observer-disposed'));
  }
};
