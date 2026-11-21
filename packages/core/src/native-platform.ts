/** Pure mapping for tests. The packaged loader supplies only actual process evidence. */
export function selectNativeTarget(platform: string, arch: string, glibc?: unknown): "darwin-arm64" | "linux-x64-gnu" | "linux-arm64-gnu" {
  if (platform === "darwin" && arch === "arm64") return "darwin-arm64";
  if (platform === "linux" && (arch === "x64" || arch === "arm64") && typeof glibc === "string") {
    const version = /^(0|[1-9]\d*)\.(0|[1-9]\d*)$/.exec(glibc);
    if (version && (Number(version[1]) > 2 || (Number(version[1]) === 2 && Number(version[2]) >= 35))) return `linux-${arch}-gnu`;
  }
  throw new Error("UNSUPPORTED_NATIVE_TARGET");
}
export function currentNativeTarget(): ReturnType<typeof selectNativeTarget> {
  let glibc: unknown;
  if (process.platform === "linux") {
    try { glibc = (process.report.getReport() as { header?: { glibcVersionRuntime?: unknown } }).header?.glibcVersionRuntime; }
    catch { throw new Error("UNSUPPORTED_NATIVE_TARGET"); }
  }
  return selectNativeTarget(process.platform, process.arch, glibc);
}
