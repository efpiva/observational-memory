/** Rediscovery text only. Even an untruncated short excerpt is not full-read support. */
export function rediscoveryExcerpt(value: string) {
  let snippet = "", bytes = 0;
  for (const point of value) {
    const size = Buffer.byteLength(point);
    if (bytes + size > 512) break;
    snippet += point; bytes += size;
  }
  return Object.freeze({ snippet, excerpt: snippet !== value });
}
