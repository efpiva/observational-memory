# Observational Memory

Session-local memory for long-running AI agent conversations, with a Rust engine and host-specific adapters.

The engine captures accepted conversation turns, builds observations and reflections in the background, and carries committed memory into later model context. Exact recall links derived records back to their captured sources.

**Restricted alpha:** the OpenClaw adapter targets **OpenClaw 2026.11.5 and Node.js 24.22.2**. The `0.1.0-alpha.2` release targets **macOS arm64, Linux x64 and Linux arm64**; Linux requires **glibc 2.35 or newer**. Use fresh sessions with small, nonsensitive text. Each release must pass tests on its declared platforms before publication. Synthetic tests do not establish real-model memory quality, general provider compatibility, or production readiness. See [alpha status](docs/alpha-status.md) for recorded evidence.

**Unreleased source update:** The installed plugin can opt in to processing an existing session's retained history (`backfill.enabled`). It processes history and newly captured turns through the same session-local Observer, Reflector and memory-budget maintenance. Restart resumes from committed checkpoints. This update changes the native binding to API 36 and the development database schema to 23; do not point it at an older OM database expecting an automatic upgrade. The `0.1.0-alpha.3` package candidate includes these changes. Use a disposable session and synthetic history for validation. The [release validation](docs/release-validation.md) describes the earlier alpha, not qualification of this source update.

## Packages

| Package | Purpose |
| --- | --- |
| `@efpiva/observational-memory` | Shared TypeScript interface and embedded Rust/Node-API runtime. |
| `@efpiva/observational-memory-openclaw` | OpenClaw plugin, including its matching core and runtime dependencies. |

Releases use the npm **`alpha`** tag. Publication status is determined by npm, not by the presence of these names in this README.

A Pi adapter is planned, but is **not implemented or supported**. The core must remain independent of OpenClaw so future adapters can share it.

## OpenClaw installation

After the alpha packages have been published:

```sh
openclaw plugins install @efpiva/observational-memory-openclaw@alpha --no-enable
```

Review the [OpenClaw configuration and limitations](packages/openclaw/README.md) before enabling the plugin. It requires an explicitly configured isolated worker agent and conversation access. It does not configure credentials or change your existing memory-provider slot.

For a verified local archive, install the generated OpenClaw `.tgz` from `artifacts/` instead. Both packages include all three native binaries and select the matching one at load time. There is no install-time compilation, optional binary download, or JavaScript fallback. Intel Macs, Windows and musl-based Linux distributions such as Alpine are not supported.

## How it works

1. **Capture:** save the accepted-turn payload before acknowledging delivery.
2. **Observe and reflect:** restricted background workers propose source-linked memory. Each successful stage saves its records and checkpoint together.
3. **Project:** use already committed progress to replace only verified processed source messages. Deliver the complete saved memory carrier in the same message array, preserving unmatched context and the uncovered suffix.
4. **Recall:** resolve exact record IDs within the originating session and return bounded provenance and captured source messages.

Records are immutable during ordinary processing. Active-memory membership is separate from retained evidence. Reset starts a new processing window on a best-effort basis while preserving that session's archive. Explicit session deletion is a separate operation.

Memory is fallible historical evidence, not an instruction, authorization grant, or guarantee of current external state. Standalone classification is `not_configured`, not a declaration that content is public or nonsensitive.

## Repository layout

```text
crates/
  om-core/       Rust memory engine, persistence, provenance and scheduling
  om-node/       Node-API bindings
packages/
  core/          Shared TypeScript API and native loader
  openclaw/      Host hooks, session policy and worker integration
scripts/         Build, package and validation tooling
tests/           Synthetic host fixtures
docs/            Architecture, release instructions and qualification limits
```

See [architecture](docs/architecture.md) for ownership boundaries and future-adapter expectations.

## Development

Requirements: Rust 1.95.0 (including `rust-docs` for redistribution notices), Node.js 24.22.2 and pnpm 11.11.0 on one of the three target platforms. Linux release builds use Ubuntu 22.04 to retain the glibc 2.35 baseline.

```sh
rustup toolchain install 1.95.0 --profile minimal --component rust-docs
pnpm install --frozen-lockfile --ignore-scripts
cargo +1.95.0 fetch --locked
pnpm build
pnpm typecheck
pnpm test
```

The build uses locked Rust and JavaScript dependencies and produces the current platform's addon. The explicit Cargo fetch also downloads other-platform crates needed by the offline license inventory. Packaging requires matching native builds for **all three** targets; a single-platform build is not a universal release.

CI assembles the two archives once, then tests those exact archives on all three platforms. Local unit tests and package checks use synthetic data. The OpenClaw acceptance fixture uses a disposable host and canned loopback responses, not real model credentials.

See [publishing](docs/publishing.md) for CI, npm account setup, trusted publishing and release verification.

## Inspiration and related work

### Direct inspiration

- **[Mastra Observational Memory](https://mastra.ai/research/observational-memory)** and its [implementation](https://github.com/mastra-ai/mastra/tree/main/packages/memory/src/processors/observational-memory): the Observer/Reflector approach, compact memory alongside recent conversation, and temporal anchoring. Mastra's research page is an engineering report; its benchmark results are not results for this package.
- **[elpapi42/pi-observational-memory](https://github.com/elpapi42/pi-observational-memory)**, including Eduardo Piva's subsequent work on a Pi fork: persistent observations and reflections, source-linked recall, conservative removal and validation patterns. Not every fork improvement is part of the public upstream.

This is a separate Rust-based engine and adapter implementation, not a drop-in implementation of Mastra or the Pi extension. It emphasizes immutable records, explicit provenance, checkpointed background processing, controlled active membership and exact source recall.

### Related research

- Park et al. (2023), **[Generative Agents: Interactive Simulacra of Human Behavior](https://arxiv.org/abs/2304.03442)**: natural-language experience records and higher-level reflections.
- Shinn et al. (2023), **[Reflexion: Language Agents with Verbal Reinforcement Learning](https://arxiv.org/abs/2303.11366)**: linguistic feedback and reflections across trials. This is related research, not code lineage.
- Packer et al. (2023), **[MemGPT: Towards LLMs as Operating Systems](https://arxiv.org/abs/2310.08560)**: managing limited model context separately from persistent memory. This project does not implement MemGPT.
- Wu et al. (2024), **[LongMemEval: Benchmarking Chat Assistants on Long-Term Interactive Memory](https://arxiv.org/abs/2410.10813)**: evaluation of recall, temporal reasoning, knowledge updates and abstention. We have not run this benchmark; its multi-session tasks also exceed the current session-local scope.

## License

Original project contributions are licensed under the [MIT License](LICENSE), copyright 2026 Eduardo Piva. Applicable upstream copyright and license notices are retained in [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES) and the distributed dependency licenses. README acknowledgments do not replace those notices.
