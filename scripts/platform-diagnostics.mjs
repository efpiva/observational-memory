import { criterionStatuses } from './native-contract.mjs';

// Read only own data fields. Never invoke getters, coercion or serialization.
function data(value,key) {
  if(value===null || typeof value!=='object') return undefined;
  try { return Object.getOwnPropertyDescriptor(value,key)?.value; } catch { return undefined; }
}

// A location is evidence of entry, not a diagnosis or command outcome.
// A6 uses the first failure snapshot, never the journey's latest mutable location.
export function blockedA6Location(journey) {
  const criteria=data(journey,'criteria');
  if(data(data(criteria,'A5'),'status')!==criterionStatuses.A5 || data(data(criteria,'A6'),'status')!=='not_exercised') return null;
  const failures=data(journey,'failures');
  if(!Array.isArray(failures)) return null;
  switch(data(data(failures,'0'),'a6Location')) {
    case 'pre_audit_rpc': return 'pre_audit_rpc';
    case 'compact_rpc': return 'compact_rpc';
    case 'post_audit_rpc': return 'post_audit_rpc';
    case 'gateway_stop': return 'gateway_stop';
    case 'write_fallback_evidence': return 'write_fallback_evidence';
    case 'native_fallback_oracle': return 'native_fallback_oracle';
    case 'raw_history_preservation_oracle': return 'raw_history_preservation_oracle';
    case 'no_om_provider_assertion': return 'no_om_provider_assertion';
    default: return null;
  }
}

// Only matching first-failure observations, never final command rows or cleanup.
export function a7UninstallForSummary(journey) {
  const criteria=data(journey,'criteria');
  if(data(data(criteria,'A6'),'status')!==criterionStatuses.A6 || data(data(criteria,'A7'),'status')!=='not_exercised') return undefined;
  const failures=data(journey,'failures');
  if(!Array.isArray(failures)) return undefined;
  const first=data(failures,'0');
  if(data(first,'a7Location')!=='uninstall') return undefined;
  const snapshot=data(first,'a7Uninstall');
  if(snapshot===null || typeof snapshot!=='object') return undefined;
  const categories={
    entryDeadline:['before','after'], entryElapsed:['<60','60–119','120–179','180–209','210–239','240+'],
    spawnAdmission:['attempted','refused_by_deadline_before_spawn'], spawnReturn:['returned'], osSpawn:['confirmed'],
    processError:['observed'], commandTimer:['fired'], close:['observed'], closeOutcome:['zero','nonzero','signal'],
  };
  return Object.fromEntries(Object.entries(categories).map(([key,allowed])=>{
    const value=data(snapshot,key);
    return [key,allowed.includes(value)?value:'unknown'];
  }));
}

export function blockedA7Location(journey) {
  if (journey?.criteria?.A6?.status !== criterionStatuses.A6 || journey?.criteria?.A7?.status !== 'not_exercised') return null;
  switch (journey?.diagnostics?.a7Location) {
    case 'write_disabled_config': return 'write_disabled_config';
    case 'validate_disabled_config': return 'validate_disabled_config';
    case 'uninstall': return 'uninstall';
    case 'archive_regular_file': return 'archive_regular_file';
    default: return null;
  }
}
