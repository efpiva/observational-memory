// Diagnostic metadata only. Never copy errors, fixture values or arbitrary fields.
const substeps=new Set(['restart','restart_persistence','reset','reset_recall','reset_window','deletion','retirement','deleted_recall']);
const outcomes=new Set(['failed','om_recall_refused']);
function data(value,key) {
  if(value===null || typeof value!=='object') return undefined;
  try { return Object.getOwnPropertyDescriptor(value,key)?.value; } catch { return undefined; }
}
function sanitized(value) {
  const substep=data(value,'substep'),outcome=data(value,'outcome');
  if(!substeps.has(substep) || !outcomes.has(outcome) || outcome==='om_recall_refused' && substep!=='reset_recall') return undefined;
  return {substep,outcome};
}
export function createA5Diagnostic() {
  let substep,outcome;
  return {
    mark(next) {
      if(!substeps.has(next)) throw Error('unknown_a5_diagnostic_substep');
      substep=next; outcome='failed';
    },
    observeResetRecall(result) {
      // Do not infer this outcome from exception messages or serialized content.
      if(substep==='reset_recall' && data(result,'status')==='error' && data(result,'tool')==='om_recall' && data(result,'error')==='om_recall_refused') outcome='om_recall_refused';
    },
    failed() { return sanitized({substep,outcome}); },
    complete() { substep=undefined; outcome=undefined; },
  };
}
/** Only the first blocked failure can contribute diagnostic facts to publication. */
export function a5FailureForSummary(journey) {
  if(data(data(data(journey,'criteria'),'A5'),'status')==='passed') return undefined;
  const failures=data(journey,'failures');
  if(!Array.isArray(failures)) return undefined;
  return sanitized(data(data(failures,'0'),'a5Failure'));
}
