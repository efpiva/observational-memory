import { SOURCE_EVENT_PROFILE } from "./source-event.ts";

/** Retained snapshot representation, not file-version or acceptance authority. */
export const HISTORICAL_RETAINED_SOURCE_FORMAT = "openclaw-2026.11.5/retained-events-v1";
export function supportedHistoricalSourceFormat(value: unknown): value is typeof SOURCE_EVENT_PROFILE | typeof HISTORICAL_RETAINED_SOURCE_FORMAT {
  return value === SOURCE_EVENT_PROFILE || value === HISTORICAL_RETAINED_SOURCE_FORMAT;
}
