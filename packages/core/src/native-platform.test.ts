import assert from "node:assert/strict";
import { test } from "node:test";
import { selectNativeTarget } from "./native-platform.ts";
test("maps exactly three native targets with Linux runtime glibc evidence", () => {
  assert.equal(selectNativeTarget("darwin", "arm64"), "darwin-arm64");
  for (const arch of ["x64", "arm64"]) for (const glibc of ["2.35", "2.39", "3.0"]) assert.equal(selectNativeTarget("linux", arch, glibc), `linux-${arch}-gnu`);
  for (const [platform, arch, glibc] of [["darwin", "x64"], ["win32", "arm64"], ["linux", "ia32", "2.35"], ...[undefined, null, "", "musl", "2.34", "2.35.0", "02.35", "2.35junk"].map(v => ["linux", "x64", v])]) {
    assert.throws(() => selectNativeTarget(platform as string, arch as string, glibc), /UNSUPPORTED_NATIVE_TARGET/);
  }
});
