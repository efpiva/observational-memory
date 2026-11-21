# Publishing alpha packages

The repository publishes two public npm packages at the same version:

- `@efpiva/observational-memory`
- `@efpiva/observational-memory-openclaw`

Use the **`alpha`** dist-tag. Do not promote these builds to `latest` or imply support beyond the declared host/platform. npm package versions are immutable, including versions subsequently unpublished. Keep prior release archives unchanged.

## Build and validate

The alpha.2 target matrix is:

| Native target | Build and verification runner | Runtime requirement |
| --- | --- | --- |
| `darwin-arm64` | `macos-26` | macOS arm64 |
| `linux-x64-gnu` | `ubuntu-22.04` | Linux x64, glibc 2.35+ |
| `linux-arm64-gnu` | `ubuntu-22.04-arm` | Linux arm64, glibc 2.35+ |

All targets require **Node.js 24.22.2**. Intel Macs, Windows, musl Linux and other targets are unsupported. CI uses native runners, not emulated tests or a manifest-only expansion.

For a local current-target build, use Rust 1.95.0 and pnpm 11.11.0. Install Rust's documentation component for redistribution notices:

```sh
rustup toolchain install 1.95.0 --profile minimal --component rust-docs
pnpm install --frozen-lockfile --ignore-scripts
cargo +1.95.0 fetch --locked
pnpm build
pnpm typecheck
pnpm test
```

The full locked Cargo fetch downloads all platform crates needed by the offline license inventory. Native build evidence records the source identity, target, binary hash, binding versions and linkage checks. A local build supplies **only its own target**, not a complete release.

### Exact-archive CI pipeline

`build-release.yml` is shared by CI and the manual publication workflow:

1. Build and test each native target from the same source revision.
2. Collect the three binaries and their matching build evidence. Refuse missing targets, hash mismatches or mixed sources.
3. Assemble the core and OpenClaw archives **once**. Both include all three binaries; the adapter bundles the exact core and pinned runtime dependencies. There are no shipped install hooks or binary downloads.
4. On each target, install those exact archives outside the workspace, offline and with scripts disabled. Check inventories, exports, licenses, the standalone and bundled native loaders, and an actual native operation.
5. Run a fresh disposable OpenClaw 2026.11.5 canned-model journey against the exact adapter archive on each target.
6. Validate all three sets of results against the archive hashes. Only then expose the final `verified-alpha-packages` artifact for publication. Do not rebuild or repack after verification.

The final artifact contains the two `.tgz` files, inventories, checksums and platform results. Inspect the exact run and source revision, not merely an artifact with the right name. A successful binary build alone does not qualify the plugin.

The host fixture uses an integrity-pinned public OpenClaw package, isolated state and canned loopback responses. Public result summaries contain only allowlisted identities, statuses and cleanup facts. Do not commit or upload raw fixture logs, local paths, configuration, credentials or session databases. A failed criterion remains failed; an operational diagnostic is not silently converted into a pass.

For local investigation with an already acquired disposable host:

```sh
node scripts/qualify-alpha.mjs \
  --host-root /absolute/path/to/openclaw-2026.11.5 \
  --tarball /absolute/path/to/efpiva-observational-memory-openclaw-0.1.0-alpha.2.tgz
```

This does not test real-provider semantics or authorize use of an existing user profile.

## One-time npm ownership setup

GitHub authentication does not authenticate an npm account. The npm account must own the `@efpiva` scope and have the required email/2FA setup.

On a trusted terminal:

```sh
npm login --registry=https://registry.npmjs.org/
npm whoami --registry=https://registry.npmjs.org/
```

The second command must report `efpiva`. Complete browser/2FA prompts yourself. Never send an npm password, recovery code or publishing token in chat or commit one to this repository.

For a new package, establish it through an authenticated initial publication of the reviewed, tested archive. Publish the core first, then the adapter, with explicit `--access public --tag alpha --ignore-scripts --fetch-retries=0 --registry=https://registry.npmjs.org/`. Use the exact verified artifact paths, not a directory with potentially different contents.

If the core succeeds but the adapter fails, record that partial outcome and check npm before taking another action. Do not blindly rerun both publishes or change the version to hide an uncertain result. If npm requires interactive 2FA, stop noninteractive publication and have the account owner complete it. Do not substitute a long-lived token.

An authenticated local initial publication does not have GitHub Actions provenance. Subsequent OIDC releases from this public repository can have provenance; neither proves runtime correctness or benchmark performance.

## Configure trusted publishing

After both package pages exist, configure a trusted publisher in **each package's npm settings**:

| Setting | Value |
| --- | --- |
| Provider | GitHub Actions |
| Organization or user | `efpiva` |
| Repository | `observational-memory` |
| Workflow filename | `publish.yml` |
| Environment | `npm` |
| Allowed action | Direct `npm publish` |

The filename is not `.github/workflows/publish.yml`; npm asks for the filename only. Select direct publishing if the settings distinguish it from staged publishing.

Only the publishing job has `id-token: write`. It downloads the verified archives from the shared build pipeline; native build and test jobs have no npm publishing authority. The workflow does not need an `NPM_TOKEN` secret. Trust is package-specific and must match the actual repository, workflow and environment. GitHub-hosted runners are required. npm's current documentation also requires a newly configured publisher to complete its first successful publish within two days; otherwise recreate the expired connection.

References: [npm trusted publishing](https://docs.npmjs.com/trusted-publishers), [scoped public packages](https://docs.npmjs.com/creating-and-publishing-scoped-public-packages).

## Run a release

1. Update both package versions and the adapter's exact core dependency. Update the lockfile and review the change.
2. Require independent release review and successful current-head three-platform CI on `main`.
3. Run **Publish alpha** from `main`. Repository environment protections, if configured, still apply.
4. The workflow repeats the shared build/verification pipeline and publishes that run's exact verified core, then adapter. It uses the alpha tag and does not mutate source versions.
5. Verify both npm package versions, `alpha` dist-tags, downloaded tarball hashes and the exact bundled-core dependency. Verify provenance separately when publication used OIDC.

A workflow file is not evidence of publication or functioning OIDC trust. A failed or unknown publish requires registry reconciliation before any rerun. Never bypass repository environment protections or promote to `latest` as part of alpha publication.
