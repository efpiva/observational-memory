# Observational Memory

Session-local memory for long-running AI agent conversations, with a Rust engine and host-specific adapters.

The engine captures accepted conversation turns, builds observations and reflections in the background, and carries committed memory into later model context. Exact recall links derived records back to their captured sources.

**Restricted alpha:** the current OpenClaw adapter targets **OpenClaw 2026.11.5, Node.js 24.22.2, and macOS arm64**. Use fresh sessions with small, nonsensitive text. Synthetic integration tests do not establish real-model memory quality, general provider compatibility, or production readiness. See [alpha status](docs/alpha-status.md).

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

For a local build, install the generated OpenClaw `.tgz` from `artifacts/` instead. The package includes the native addon: there is no install-time compilation or runtime binary download.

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

Requirements: Rust 1.95.0 (including `rust-docs` for redistribution notices), Node.js 24.22.2, pnpm 11.11.0, and macOS arm64 for the distributed native target.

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

The build uses the locked Rust and JavaScript dependency versions. The explicit Cargo fetch also downloads other-platform dependencies needed by the packer's complete, offline license inventory. Tests use synthetic data; no real model credentials are required for local unit tests or package smoke checks. The optional OpenClaw integration fixture uses a separate disposable host and canned loopback responses.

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
