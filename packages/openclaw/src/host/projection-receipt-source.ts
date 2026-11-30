import { acceptedReceiptSource } from "@efpiva/observational-memory/runtime-store-wire";
import type { AcceptedReceiptMetadata, AcceptedReceiptSource, CapturedTurn, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import { ProjectionJsonBudget, projectionCapturedMessages } from "./projection-source.ts";
import { prepareNativeProjectionSource } from "./projection-native-source.ts";
import type { ProjectionFailureNote } from "./projection-diagnostic.ts";

const unavailable = (): never => { throw Error("OM_PROJECTION_UNAVAILABLE"); };
/** Common owner consumer. Metadata is captured before the owner-memory cut.
 * Every body is separately authorized by the caller and compared to that exact
 * immutable receipt. No arrival frontier, renumbering, progress writes or retries.
 */
export async function prepareCommonProjectionSource<M>(hooks: {
  readonly memory: M;
  readonly scope: Readonly<RuntimeScope>;
  readonly source: AcceptedReceiptSource;
  readonly noteFailure?: ProjectionFailureNote;
  check(): Promise<void>;
  capture(receipt: AcceptedReceiptMetadata): Promise<CapturedTurn>;
  read: Parameters<typeof prepareNativeProjectionSource<M>>[0]["read"];
}) {
  const budget = new ProjectionJsonBudget();
  const source = acceptedReceiptSource(budget.copy(hooks.source), hooks.scope);
  if (!source.receipts.length) return unavailable();
  await hooks.check();
  return prepareNativeProjectionSource({ memory: hooks.memory, scope: hooks.scope, noteFailure: hooks.noteFailure,
    state: { checkpoint: { start: source.processingStart, current: source.scopeCut } }, acceptedReceipts: source,
    check: hooks.check, read: hooks.read,
    async captures() {
      const captures: CapturedTurn[] = [];
      for (const receipt of source.receipts) {
        await hooks.check();
        const capture = budget.copy(await hooks.capture(receipt)) as CapturedTurn;
        await hooks.check();
        if (capture.recordedRevision !== receipt.capturedRevision || budget.key(capture.target) !== budget.key(receipt.target)) return unavailable();
        projectionCapturedMessages(capture, budget);
        captures.push(capture);
      }
      return Object.freeze(captures);
    },
  });
}
