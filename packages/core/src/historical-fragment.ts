import { plainData, text } from "./admission-wire.ts";
import { captureFragmentRequest, FRAGMENT_REPLY_BYTES, validateFragmentResult, validateFragmentScope } from "./historical-fragment-wire.ts";
import type { CapturedFragmentRequest, FragmentOperation, HistoricalFragmentPlan, HistoricalRenderedFragment, PlanHistoricalFragmentsRequest, RenderHistoricalFragmentRequest } from "./historical-fragment-wire.ts";
export type * from "./historical-fragment-wire.ts";
const CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "CANNOT_FIT", "TOO_LARGE", "READ_BINDING_MISMATCH", "INVALID_CURSOR", "NATIVE_FAILURE", "INVALID_REPLY"] as const;
export type HistoricalFragmentCode = typeof CODES[number];
export type HistoricalFragmentResult<T> = Readonly<{ wireVersion: 1; status: "ok"; operation: FragmentOperation; scope: PlanHistoricalFragmentsRequest["scope"]; result: T }> | Readonly<{ wireVersion: 1; status: "error"; code: HistoricalFragmentCode }>;
const failure = (code: HistoricalFragmentCode) => Object.freeze({ wireVersion: 1 as const, status: "error" as const, code });
async function invoke(native: (wire: string) => unknown, operation: FragmentOperation, input: unknown): Promise<HistoricalFragmentResult<HistoricalFragmentPlan | HistoricalRenderedFragment>> {
  let captured: CapturedFragmentRequest;
  try { captured = captureFragmentRequest(operation, input); } catch { return failure("INVALID_REQUEST"); }
  let reply: unknown;
  try { reply = await native(captured.json); } catch { return failure("NATIVE_FAILURE"); }
  try {
    const parsed: unknown = JSON.parse(text(reply, FRAGMENT_REPLY_BYTES, false));
    const r = plainData(parsed, ["wireVersion", "status", "operation", "scope", "result", "code"], ["operation", "scope", "result", "code"]);
    if (r.wireVersion !== 1) throw Error();
    if (r.status === "error") {
      plainData(parsed, ["wireVersion", "status", "code"]);
      if (!CODES.includes(r.code as HistoricalFragmentCode) || r.code === "INVALID_REPLY") throw Error();
      return failure(r.code as HistoricalFragmentCode);
    }
    plainData(parsed, ["wireVersion", "status", "operation", "scope", "result"]);
    if (r.status !== "ok" || r.operation !== operation) throw Error();
    const scope = validateFragmentScope(r.scope, captured.input.scope), result = validateFragmentResult(r.result, captured);
    return Object.freeze({ wireVersion: 1, status: "ok", operation, scope, result });
  } catch { return failure("INVALID_REPLY"); }
}
export function planHistoricalFragments(native: (wire: string) => unknown, input: PlanHistoricalFragmentsRequest): Promise<HistoricalFragmentResult<HistoricalFragmentPlan>> { return invoke(native, "plan_historical_fragments", input) as Promise<HistoricalFragmentResult<HistoricalFragmentPlan>>; }
export function renderHistoricalFragment(native: (wire: string) => unknown, input: RenderHistoricalFragmentRequest): Promise<HistoricalFragmentResult<HistoricalRenderedFragment>> { return invoke(native, "render_historical_fragment", input) as Promise<HistoricalFragmentResult<HistoricalRenderedFragment>>; }
