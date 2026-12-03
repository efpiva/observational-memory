// Diagnostic metadata only. Never copy errors, fixture values or arbitrary fields.
import { closeSync, constants, fstatSync, openSync, readSync } from 'node:fs';
import { sanitizeRecallPredicate } from '../tests/host/alpha/oracles.mjs';
const boundaries=new Set(['actor_submission','actor_terminal','background_settlement','input_receipt_lookup','actor_result_lookup','exact_oracle','post_oracle_write']);
const substeps=new Set(['restart','restart_persistence','reset','reset_recall','reset_window','deletion','retirement','deleted_recall']);
const outcomes=new Set(['failed','om_recall_refused']);
function data(value,key) {
  if(value===null || typeof value!=='object') return undefined;
  try { return Object.getOwnPropertyDescriptor(value,key)?.value; } catch { return undefined; }
}
function sanitized(value) {
  const substep=data(value,'substep'),outcome=data(value,'outcome');
  if(!substeps.has(substep) || !outcomes.has(outcome) || outcome==='om_recall_refused' && substep!=='reset_recall') return undefined;
  const result={substep,outcome};
  if(substep==='reset_recall') {
    const boundary=data(value,'boundary');
    if(boundaries.has(boundary)) result.boundary=boundary;
    const predicate=sanitizeRecallPredicate(data(value,'predicate'));
    if(boundary==='exact_oracle' && predicate!==undefined) result.predicate=predicate;
    const observations=data(value,'observations'),resultPresence=data(observations,'resultPresence'),flatRefusal=data(observations,'flatRefusal');
    if(resultPresence==='present' && ['yes','no','indeterminate'].includes(flatRefusal)
      || ['absent','indeterminate'].includes(resultPresence) && flatRefusal==='indeterminate') result.observations={resultPresence,flatRefusal};
    // Entering this boundary proves the unchanged oracle returned successfully.
    // Successful writing already advances the existing substep to reset_window.
    if(boundary==='post_oracle_write') result.oraclePassed=true;
  }
  return result;
}
export function createA5Diagnostic() {
  let substep,outcome,boundary,predicate;
  return {
    mark(next) {
      if(!substeps.has(next)) throw Error('unknown_a5_diagnostic_substep');
      substep=next; outcome='failed'; boundary=undefined; predicate=undefined;
    },
    resetRecallBoundary(next) {
      if(!boundaries.has(next)) throw Error('unknown_reset_recall_boundary');
      if(substep==='reset_recall') { boundary=next; predicate=undefined; }
    },
    resetRecallPredicate(label) {
      if(substep==='reset_recall' && boundary==='exact_oracle' && predicate===undefined)
        predicate=sanitizeRecallPredicate(label);
    },
    observeResetRecall(result) {
      // Do not infer this outcome from exception messages or serialized content.
      if(substep==='reset_recall' && data(result,'status')==='error' && data(result,'tool')==='om_recall' && data(result,'error')==='om_recall_refused') outcome='om_recall_refused';
    },
    failed() { return sanitized({substep,outcome,boundary,predicate}); },
    complete() { substep=undefined; outcome=undefined; boundary=undefined; predicate=undefined; },
  };
}
/** Inspect only already-written local receipts after owned writers have stopped.
 * Missing, corrupt, partial, oversized or duplicate evidence is not a negative.
 * This never changes the first failure's boundary/outcome or performs an RPC. */
export function resetRecallObservations(receiptPath) {
  const unknown=()=>({resultPresence:'indeterminate',flatRefusal:'indeterminate'});
  let fd;
  try {
    fd=openSync(receiptPath,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
    const info=fstatSync(fd);
    if(!info.isFile() || info.size>16*1048576) return unknown();
    // One extra byte detects growth; no read or allocation exceeds the bound+1.
    const bytes=Buffer.alloc(info.size+1);
    let length=0,count;
    do { count=readSync(fd,bytes,length,bytes.length-length,null); length+=count; } while(count && length<bytes.length);
    if(length!==info.size) return unknown();
    const text=new TextDecoder('utf-8',{fatal:true}).decode(bytes.subarray(0,length));
    if(text && !text.endsWith('\n')) return unknown();
    let match;
    for(const line of text.split('\n')) {
      if(!line) continue;
      const row=JSON.parse(line);
      const kind=data(row,'kind'),phase=data(row,'phase');
      if(typeof kind!=='string' || kind==='actor-result' && !['own','reset','foreign','deleted'].includes(phase)) return unknown();
      if(kind==='actor-result' && phase==='reset') {
        if(match) return unknown();
        match=row;
      }
    }
    if(!match) return {resultPresence:'absent',flatRefusal:'indeterminate'};
    const result=data(match,'result');
    if(!result || typeof result!=='object' || Array.isArray(result)) return unknown();
    const status=data(result,'status'),tool=data(result,'tool'),error=data(result,'error');
    const flatRefusal=status==='error' && tool==='om_recall' && error==='om_recall_refused' ? 'yes'
      : ['ok','missing','ambiguous','unavailable'].includes(status) || status==='error' && typeof tool==='string' && typeof error==='string' ? 'no' : 'indeterminate';
    return {resultPresence:'present',flatRefusal};
  } catch { return unknown(); }
  finally { if(fd!==undefined) try { closeSync(fd); } catch {} }
}
/** Only the first blocked failure can contribute diagnostic facts to publication. */
export function a5FailureForSummary(journey) {
  if(data(data(data(journey,'criteria'),'A5'),'status')==='passed') return undefined;
  const failures=data(journey,'failures');
  if(!Array.isArray(failures)) return undefined;
  return sanitized(data(data(failures,'0'),'a5Failure'));
}
