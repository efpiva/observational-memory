# Publishing alpha packages

The repository publishes two public npm packages at the same version:

- `@efpiva/observational-memory`
- `@efpiva/observational-memory-openclaw`

Use the **`alpha`** dist-tag. Do not promote these builds to `latest` or imply support beyond the declared host/platform. npm package versions are immutable, including versions subsequently unpublished.

## Build and validate locally

Use macOS arm64, Node 24.22.2, Rust 1.95.0 and pnpm 11.11.0. Install Rust's documentation component so the packer can include the standard-library redistribution notices:

```sh
rustup toolchain install 1.95.0 --profile minimal --component rust-docs
pnpm install --frozen-lockfile --ignore-scripts
cargo +1.95.0 fetch --locked
pnpm build
pnpm typecheck
pnpm test
pnpm pack:alpha
pnpm test:package
```

The full locked Cargo fetch is required on a clean machine: macOS builds alone do not download the other-platform crates included in the offline license inventory. Packaging itself remains offline.

The generated tarballs and checksums are under `artifacts/`. The OpenClaw tarball bundles its matching core and runtime dependencies, including the native addon. Test the tarballs outside the workspace, not only workspace imports.

When native packaging or adapter composition changes, run the disposable synthetic host fixture against the exact generated OpenClaw archive:

```sh
node scripts/qualify-alpha.mjs \
  --host-root /absolute/path/to/openclaw-2026.11.5 \
  --tarball /absolute/path/to/openclaw-alpha.tgz
```

The fixture creates isolated state and uses canned loopback responses. It does not test real-provider semantics. Do not commit its raw logs, test configuration or session databases.

## One-time npm ownership setup

GitHub authentication does not authenticate an npm account. The npm account must own the `@efpiva` scope and have the required email/2FA setup.

On a trusted terminal:

```sh
npm login --registry=https://registry.npmjs.org/
npm whoami --registry=https://registry.npmjs.org/
```

The second command must report `efpiva`. Complete browser/2FA prompts yourself. Never send an npm password, recovery code or publishing token in chat or commit one to this repository.

For a new package, establish it through an authenticated initial publication of the reviewed, tested archive. Publish the core first, then the adapter, both with explicit `--access public --tag alpha`. Use the exact artifact paths reported by the pack command, not a directory with potentially different contents.

If the core succeeds but adapter publication fails, record that partial outcome and check npm before taking another action. Do not blindly rerun both publishes or change the version merely to hide an uncertain result.

An authenticated local initial publication does not have GitHub Actions provenance. Subsequent OIDC releases from this public repository can have provenance; neither one proves runtime correctness or benchmark performance.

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

The filename is not `.github/workflows/publish.yml`; npm asks for the filename only. Current npm defaults may allow staged publishing without direct publishing, so explicitly select direct publishing for this workflow.

The workflow uses short-lived OIDC credentials with `id-token: write`; it does not need an `NPM_TOKEN` secret. Trust is package-specific and must match the actual repository, workflow and environment. GitHub-hosted runners are required. npm's current documentation also requires a newly configured publisher to complete its first successful publish within two days; otherwise recreate the expired connection.

References: [npm trusted publishing](https://docs.npmjs.com/trusted-publishers), [scoped public packages](https://docs.npmjs.com/creating-and-publishing-scoped-public-packages).

## Run a release

1. Update both package versions to the same new alpha version and the adapter's exact core dependency. Update the lockfile and review the change.
2. Wait for current-head CI to pass on `main`.
3. Open GitHub Actions, select **Publish alpha**, and run it from `main`.
4. The workflow builds, tests, packs and smoke-tests before publishing core followed by adapter. It publishes only alpha versions and does not mutate source versions.
5. Verify both npm package pages, their `alpha` dist-tags, tarball integrity and exact core dependency. Inspect provenance when publication used OIDC.

A workflow file is not evidence of successful publication. An authentication failure is not a reason to add a long-lived token or weaken package checks. A failed/unknown publish must be reconciled against npm before any rerun.

The GitHub `npm` environment can carry repository-owned protection rules. Creating the workflow does not imply such rules have been configured, and they must not be bypassed if present.
