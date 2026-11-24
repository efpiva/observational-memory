import type { EvidenceTimestamp } from "@efpiva/observational-memory/recording-wire";

/** Shared outer-event time normalization for retained capture and eligibility. */
export function historicalSourceTimestamp(value: unknown): EvidenceTimestamp {
  let millis: number | undefined;
  if (typeof value === "number" && Number.isSafeInteger(value)) millis = value;
  else if (typeof value === "string") {
    // UTC calendar spelling only, with at most millisecond precision. Round-trip
    // validation rejects rolled-over dates rather than guessing another source time.
    const iso = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,3}))?Z$/.exec(value);
    if (iso) {
      const parsed = Date.parse(value);
      if (Number.isFinite(parsed) && new Date(parsed).toISOString() === `${iso[1]}.${(iso[2] ?? "").padEnd(3, "0")}Z`) millis = parsed;
    }
  }
  return Object.freeze(millis === undefined ? { kind: "unknown" } : { kind: "unix_millis", value: String(millis) });
}

