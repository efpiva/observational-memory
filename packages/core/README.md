# Observational Memory core

Host-neutral TypeScript bridge and packaged Rust Node-API runtime for Observational Memory.

Restricted alpha: Node.js 24.22.2. The alpha.3 candidate targets macOS arm64, Linux x64 and Linux arm64, with glibc 2.35 or newer on Linux. No stable API or Pi adapter is promised. Consult the project release evidence before treating a target as tested.

```js
import { loadPackagedNativeBinding } from '@efpiva/observational-memory';
const memory = loadPackagedNativeBinding();
console.log(memory.getBindingInfo());
```

The package includes binaries for all three targets. The loader checks the running OS, architecture and Linux glibc version before selecting one packaged binary. Unsupported platforms, missing binaries and incompatible bindings fail explicitly. Intel Macs, Windows and musl Linux are not supported.

The loader never downloads, builds, or substitutes an implementation at runtime. Explicit addon-path loading remains available through `loadNativeBinding` for development; it is not the packaged plugin's loading path.

See the [project documentation](https://github.com/efpiva/observational-memory) for alpha limits, architecture, provenance, and license notices.
