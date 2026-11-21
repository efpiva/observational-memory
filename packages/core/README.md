# Observational Memory core

Host-neutral TypeScript bridge and packaged Rust Node-API runtime for Observational Memory.

Restricted alpha: Node 24.22.2 on macOS arm64. No stable API or Pi adapter is promised.

```js
import { loadPackagedNativeBinding } from '@efpiva/observational-memory';
const memory = loadPackagedNativeBinding();
console.log(memory.getBindingInfo());
```

The loader uses this package's native addon. It never downloads, builds, or substitutes an implementation at runtime. Explicit addon-path loading remains available through `loadNativeBinding`.

See the [project documentation](https://github.com/efpiva/observational-memory) for alpha limits, architecture, provenance, and license notices.
