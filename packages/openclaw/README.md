# Restricted standalone observational-memory alpha

The alpha.3 candidate targets **OpenClaw 2026.11.5**, **Node.js 24.22.2** and
**macOS arm64, Linux x64 or Linux arm64**. Linux requires **glibc 2.35 or newer**;
Intel Macs, Windows and musl Linux are not supported. Each target requires its own
exact-archive acceptance evidence before publication.
Use disposable sessions and nonsensitive synthetic data. To test retained history, seed the session before enabling `backfill.enabled`. Use a fresh OM database; older OM schemas do not upgrade automatically.
This is not broad production qualification or approval for live installation. Real-model
quality and real-provider behavior are untested. The finite loopback fixture
uses canned HTTP responses, not a production model evaluation.

The package contains the production JavaScript entry, matching native
API 36/schema 23/runtime-wire 3 addons for all three targets, plugin manifest and
pinned bundled runtime dependencies. There is no runtime build/download, development-addon lookup or
JavaScript storage fallback. Enablement defaults off.

## Existing behavior and limits

- Accepted-turn capture persists native delivery before acknowledging it.
- Dedicated native Observer and Reflector workers save exact cited records only
  after clean terminal completion. Earlier progress survives a later stage failure.
- Guarded compaction/context projection may replace only a verified processed
  prefix with selected saved memory. The complete unchanged `OM_CONTEXT_V2`
  carrier travels in one ordinary user-text message at the first selected index,
  in the same bounded snapshot that removes exactly the selected originals.
  Unmatched messages retain their content and order. The carrier is condensed
  evidence, not a new user instruction, authority or current external state.
  Native system guidance stays separate. Repeated projected input without
  original-source correspondence remains unchanged; carrier-looking text grants
  no authority. Any construction/exposure failure discards the new replacement.
  Later host bounding/transforms still need small-alpha final-wire qualification;
  this does not guarantee universal provider preservation.
- The source actor can call `om_recall` for exact same-session records and captured
  provenance. A record ID alone is not authority for another session. The actor
  requires the host's public `assertCompleteResult` capability and checks exact
  serialized text against its current direct-result budget. Fitting graph nodes
  paginate; an oversized individual source/record returns `too_large` with
  `complete:false`, never truncated JSON. Missing capability disables the tool;
  unknown/tiny budgets refuse safely. This delivery guard does not guarantee
  preservation through later provider or history transformations.
- State survives restart. Reset best-effort starts a new processing window while
  retaining authorized archive recall. Explicit session deletion retires evidence,
  invalidates matching authority and joins owned local effects.

Standalone classification is `not_configured`, **not** public/declassified.
Standalone OM source-data policy, storage identity, exact session and projection
guards still apply. Worker execution uses worker/global host policy, not source
sandbox inheritance. Unsupported input or unverified history must retain the
native/raw path. No private host APIs or cross-session memory authority are provided.

Existing maintenance, search and telemetry code is retained, not newly qualified
by packaging alone. Backfill is opt-in. Large-history behavior needs separate validation on the consuming host. Complete pressure/search qualification,
extra operator surfaces, additional providers or platforms beyond the matrix above,
and managed-host integration are outside acceptance. Explicit maintenance retry is not supported.
Status/inspection remain admin-only: the pinned host requires a registered
`operator.write` descriptor, while handlers require explicit admin client scopes
plus native session-authority currentness at admission and throughout each read.
Initial handshake scopes alone never grant authority.

## Disposable installation and configuration

The intended npm package is `@efpiva/observational-memory-openclaw`. Once the
alpha is published, its exact package can be downloaded with:

```sh
npm install --ignore-scripts @efpiva/observational-memory-openclaw@0.1.0-alpha.3
```

This npm command does not register or enable the OpenClaw plugin, and publication
is not established by this README. See the [public alpha status](https://github.com/efpiva/observational-memory/blob/main/docs/alpha-status.md)
for current qualification and availability.

Use the exact Node binary first on PATH. The fixture takes an absolute tarball,
creates fresh private HOME/config/state/cache/tmp/workspace directories and runs
these public CLI commands, without touching your normal profile:

```sh
export PATH=/ABSOLUTE/node-v24.22.2/bin:/usr/bin:/bin
# Define fresh isolated HOME, OPENCLAW_STATE_DIR and OPENCLAW_CONFIG_PATH first.
node /ABSOLUTE/openclaw/openclaw.mjs plugins install /ABSOLUTE/plugin.tgz \
  --no-enable --force --accept-capabilities
node /ABSOLUTE/openclaw/openclaw.mjs config validate
node /ABSOLUTE/openclaw/openclaw.mjs gateway run
```

The tested configuration and CLI transcripts are retained in the acceptance
fixture directory reported by `scripts/qualify-alpha.mjs`. Do not copy its
loopback provider addresses after the fixture server stops. For any separately
authorized real-model trial, configure the source and dedicated worker through
ordinary public host configuration. Such a trial is not established by alpha
acceptance and is not authorized by these instructions.

Required settings (merge into a fresh host configuration):

```json
{
  "agents": {
    "ownership": "explicit",
    "entries": {
      "main": { "workspace": "/ABSOLUTE/fresh-source-workspace" },
      "om-fixture-worker": {
        "workspace": "/ABSOLUTE/fresh-worker-workspace",
        "contextInjection": "never",
        "model": { "primary": "YOUR-PROVIDER/YOUR-MODEL", "fallbacks": [] }
      }
    }
  },
  "tools": { "toolSearch": false },
  "plugins": {
    "allow": ["observational-memory"],
    "slots": { "contextEngine": "observational-memory" },
    "entries": {
      "observational-memory": {
        "enabled": true,
        "hooks": { "allowConversationAccess": true },
        "config": {
          "enabled": true,
          "embeddings": null,
          "telemetry": { "enabled": false },
          "worker": { "agentId": "om-fixture-worker", "sourceAgentIds": ["main"] },
          "context": { "recentTokens": 2048 },
          "work": { "maxWorkers": 1, "maxModelTurns": 8 }
        }
      }
    }
  }
}
```

Keep the worker distinct from configured source agents. Grant the source actor
`om_recall` if actor recall is enabled. Source actors do not need stage recorder
tools to enable OM processing. Allow the dedicated native worker the four
existing stage tools (`validate_source_entry_ids`, `record_observations`,
`validate_supporting_observation_ids`, `record_reflections`); each invocation
exposes only its exact stage subset. Preserve ordinary host permissions; do not
broaden them to bypass a refusal. Do not select or replace the host
workspace-memory slot. No new model tools are added by alpha.

### Worker execution and source-data authorization

Observer, Reflector and maintenance calls use fresh random worker-scoped
identities with detached session persistence. They omit both `sandboxAgentId`
and `sandboxSessionKey`, so worker/global host tool, sandbox, model and admission
rules govern execution. Source tool allowlists and source sandbox settings no
longer select worker execution policy. Global `non-main` sandbox rules may still
sandbox the worker; unsupported workspace placement refuses without a weaker
policy fallback.

The original source-session OM scope still binds inputs, recorder validation,
provenance, checkpoints and post-model authorization. Worker identity does not
grant access to another source. This standalone source-data policy is not a
general managed-host sensitivity policy or proof of source-sandbox equivalence.

Workers are excluded from OM source capture, scheduling and automatic memory
projection. The adapter supplies no durable session target, file or manager and
disables trajectory recording. In-call tool-loop history is transient by design;
detached invocation settings alone do not prove host transcript cleanup after
success, failure, cancellation or finalization. That requires separate native
host qualification.

## Stop, restart, disable and remove

In the isolated foreground instance, stop with Ctrl-C/SIGTERM and wait for normal
exit before restarting `gateway run` with the **same** isolated environment/state.
A forced kill is not proof of local effect cleanup.

To disable, stop the Gateway, remove the `plugins.slots.contextEngine` assignment
(or select the host's supported native context engine), and set
`plugins.entries.observational-memory.enabled` to `false` in that instance's
configuration. Validate configuration and restart. Do not leave a disabled plugin
selected as the context engine.

For removal, stop the isolated Gateway and use the public command:

```sh
node /ABSOLUTE/openclaw/openclaw.mjs plugins uninstall observational-memory --force
```

Disable/uninstall does **not** erase private archive files. State is under the
selected host state root:

```text
observational-memory/host-namespace.json
observational-memory/<source-agent-id>/source-store-binding.json
observational-memory/<source-agent-id>/om.sqlite
```

Never point alpha at an existing development database, clear a retirement hold,
regenerate identity beside existing state or delete a database to make a refusal
look healthy. Best-effort reset adds no lock, cross-process barrier or guaranteed
in-flight fence. Missed lifecycle notifications and offline revocation are not
physical-erasure guarantees. Dedicated explicit deletion is separate from
removing the plugin or resetting a processing window.

## Local artifact acceptance

Release packaging requires same-source native builds for all three targets,
including their build evidence. A local single-platform build is insufficient.
With those artifacts available, use exact Node.js 24.22.2:

```sh
node scripts/pack-alpha.mjs --output /ABSOLUTE/artifacts
node scripts/qualify-alpha.mjs --host-root /ABSOLUTE/openclaw \
  --tarball /ABSOLUTE/artifacts/efpiva-observational-memory-openclaw-0.1.0-alpha.3.tgz
```

A successful package build alone is not alpha acceptance. Read the criterion-level
report, cleanup evidence and independent alpha review. Operational diagnostics,
fixture failures, functional checks and safety findings are reported separately.
No fixture result claims deployment, real-model support or broad production qualification.
