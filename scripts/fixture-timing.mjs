// Fixture-only observations. Deadline passage is not proof that a timer fired.
export function captureFailureTiming(deadline, gatewayTimerFired, now = Date.now()) {
  return Object.freeze({
    deadline: Number.isFinite(deadline) && Number.isFinite(now) ? (now < deadline ? 'before' : 'after') : 'unknown',
    gatewayTimer: gatewayTimerFired === true ? 'fired' : 'unknown',
  });
}
const elapsedRanges = ['<60', '60–119', '120–179', '180–209', '210–239', '240+'];
const elapsedFields = ['preparationElapsed', 'a4Elapsed', 'resetTerminalElapsed'];
function elapsedRange(origin, now) {
  const seconds = (now - origin) / 1000;
  if (!Number.isFinite(seconds) || seconds < 0) return 'unknown';
  return elapsedRanges[[60, 120, 180, 210, 240].filter(bound => seconds >= bound).length];
}
/** Uninstall entry uses the existing wall-clock deadline, not another budget. */
export function captureA7UninstallEntry(deadline, now = Date.now()) {
  return {
    entryDeadline: captureFailureTiming(deadline, undefined, now).deadline,
    entryElapsed: elapsedRange(deadline - 240000, now),
    spawnAdmission: 'unknown', spawnReturn: 'unknown', osSpawn: 'unknown',
    processError: 'unknown', commandTimer: 'unknown', close: 'unknown', closeOutcome: 'unknown',
  };
}
function matchingResetSettlement(failure) {
  return data(failure, 'substep') === 'reset_recall' && data(failure, 'boundary') === 'background_settlement';
}
const callRanges = ['<1', '1–4', '5–14', '15–29', '30–59', '60–119', '120+'];
const callClasses = ['install', 'config', 'turn_submission', 'agent_wait', 'status', 'compact', 'audit', 'reset', 'delete', 'uninstall'];
const callLimit = 48, resetStatusLimit = 12;
function callClass(args) {
  const a = data(args, '0'), b = data(args, '1'), method = data(args, '2');
  if (a === 'plugins' && b === 'install') return 'install';
  if (a === 'plugins' && b === 'uninstall') return 'uninstall';
  if (a === 'config' && b === 'validate') return 'config';
  if (a !== 'gateway' || b !== 'call') return 'unknown';
  switch (method) {
    case 'agent': return 'turn_submission';
    case 'agent.wait': return 'agent_wait';
    case 'observational-memory.status': return 'status';
    case 'sessions.compact': return 'compact';
    case 'omAlpha.audit': return 'audit';
    case 'sessions.reset': return 'reset';
    case 'sessions.delete': return 'delete';
    default: return 'unknown';
  }
}
function callElapsed(origin, now) {
  const seconds = (now - origin) / 1000;
  return Number.isFinite(seconds) && seconds >= 0
    ? callRanges[[1, 5, 15, 30, 60, 120].filter(bound => seconds >= bound).length] : 'unknown';
}
const allowed = (value, choices) => choices.includes(value) ? value : 'unknown';
function callForSummary(row) {
  return { commandClass: allowed(data(row, 'commandClass'), callClasses),
    elapsed: allowed(data(row, 'elapsed'), callRanges),
    outcome: allowed(data(row, 'outcome'), ['completed', 'failed', 'pending', 'not_observed']) };
}
function countCategory(value) {
  return Number.isSafeInteger(value) && value >= 0 ? (value === 0 ? 'zero' : value === 1 ? 'one' : 'many') : 'unknown';
}
function statusForSummary(value) {
  const observation = allowed(data(value, 'observation'), ['observed', 'not_observed']);
  const state = observation === 'observed' ? allowed(data(value, 'state'), ['held', 'stopped', 'running', 'not-started']) : 'unknown';
  const availability = observation === 'observed' ? allowed(data(value, 'availability'), ['last_observed', 'unavailable']) : 'unknown';
  return { observation, state, availability, ...Object.fromEntries(['liveCount', 'pendingCount'].map(key =>
    [key, availability === 'last_observed' ? allowed(data(value, key), ['zero', 'one', 'many']) : 'unknown'])) };
}
function callsForSummary(snapshot) {
  const result = {};
  for (const [field, limit] of [['foregroundCalls', callLimit], ['resetStatusCalls', resetStatusLimit]]) {
    const rows = data(snapshot, field), length = data(rows, 'length');
    const valid = Array.isArray(rows) && Number.isSafeInteger(length) && length >= 0;
    result[field] = valid ? Array.from({length: Math.min(length, limit)}, (_, i) => callForSummary(data(rows, String(i)))) : [];
    result[`${field}Coverage`] = valid && length > limit ? 'omitted' : valid
      ? allowed(data(snapshot, `${field}Coverage`), ['complete', 'omitted']) : 'unknown';
  }
  result.activeCall = callForSummary(data(snapshot, 'activeCall'));
  result.firstResetStatus = statusForSummary(data(snapshot, 'firstResetStatus'));
  return result;
}
/** Passive observations from the shared journey-budget origin, never a new deadline. */
export function createResetSettlementTiming(origin = performance.now()) {
  const observations = Object.fromEntries([...elapsedFields, 'statusStarted', 'statusCompleted'].map(key => [key, 'unknown']));
  const foregroundCalls = [], resetStatusCalls = [];
  let foregroundCallsCoverage = 'complete', resetStatusCallsCoverage = 'complete', active, firstResetStatus, failureSnapshot;
  return {
    mark(field, now = performance.now()) {
      if (!elapsedFields.includes(field)) throw Error('unknown_fixture_elapsed_boundary');
      observations[field] = elapsedRange(origin, now);
    },
    statusStarted() {
      observations.statusStarted = Math.min(12, (observations.statusStarted === 'unknown' ? 0 : observations.statusStarted) + 1);
      if (observations.statusCompleted === 'unknown') observations.statusCompleted = 0;
    },
    statusCompleted(response) {
      if (observations.statusStarted !== 'unknown') observations.statusCompleted = Math.min(observations.statusStarted, observations.statusCompleted + 1);
      if (!firstResetStatus) {
        const service = data(data(response, 'local'), 'service'), work = data(service, 'work');
        firstResetStatus = statusForSummary({observation:'observed', state:data(service, 'state'), availability:data(work, 'availability'),
          liveCount:countCategory(data(work, 'liveCount')), pendingCount:countCategory(data(work, 'pendingCount'))});
      }
    },
    // Only cli() owns this interval: entry through its existing supervision/assertions,
    // excluding RPC JSON parsing, semantic acceptance and the long-lived Gateway.
    callStarted(args, reset = false, now = performance.now()) {
      const row = {commandClass:callClass(args), elapsed:'unknown', outcome:'pending'};
      const resetStatus = reset === true && row.commandClass === 'status';
      const rows = resetStatus ? resetStatusCalls : foregroundCalls;
      if (rows.length < (resetStatus ? resetStatusLimit : callLimit)) rows.push(row);
      else if (resetStatus) resetStatusCallsCoverage = 'omitted';
      else foregroundCallsCoverage = 'omitted';
      const call = {row, origin:now}; active = call;
      return (outcome, end = performance.now()) => {
        row.elapsed = callElapsed(now, end);
        row.outcome = allowed(outcome, ['completed', 'failed']);
        if (active === call) active = undefined;
      };
    },
    failed(failure, now = performance.now()) {
      if (!matchingResetSettlement(failure)) return undefined;
      if (!failureSnapshot) {
        if (active) active.row.elapsed = callElapsed(active.origin, now);
        const calls = callsForSummary({foregroundCalls, resetStatusCalls, foregroundCallsCoverage, resetStatusCallsCoverage,
          activeCall:active ? active.row : {outcome:'not_observed'},
          firstResetStatus:firstResetStatus ?? {observation:'not_observed'}});
        // Copy every nested diagnostic before cleanup or later status/close events.
        for (const rows of [calls.foregroundCalls, calls.resetStatusCalls]) { rows.forEach(Object.freeze); Object.freeze(rows); }
        Object.freeze(calls.activeCall); Object.freeze(calls.firstResetStatus);
        failureSnapshot = Object.freeze({...observations, ...calls});
      }
      return failureSnapshot;
    },
  };
}
/** Only sanitize the matching first-failure snapshot, never live state or cleanup. */
export function resetSettlementTimingForSummary(journey) {
  if (data(data(data(journey, 'criteria'), 'A5'), 'status') === 'passed') return undefined;
  const failures = data(journey, 'failures');
  if (!Array.isArray(failures)) return undefined;
  const first = data(failures, '0');
  if (!matchingResetSettlement(data(first, 'a5Failure'))) return undefined;
  const snapshot = data(first, 'resetSettlementTiming');
  if (snapshot === null || typeof snapshot !== 'object') return undefined;
  const result = Object.fromEntries(elapsedFields.map(key => {
    const value = data(snapshot, key);
    return [key, elapsedRanges.includes(value) ? value : 'unknown'];
  }));
  const started = data(snapshot, 'statusStarted'), completed = data(snapshot, 'statusCompleted');
  const validStarted = Number.isInteger(started) && started >= 1 && started <= 12;
  result.statusStarted = validStarted ? started : 'unknown';
  result.statusCompleted = validStarted && Number.isInteger(completed) && completed >= 0 && completed <= started ? completed : 'unknown';
  return { ...result, ...callsForSummary(snapshot) };
}
function data(value, key) {
  if (value === null || typeof value !== 'object') return undefined;
  try { return Object.getOwnPropertyDescriptor(value, key)?.value; } catch { return undefined; }
}
/** Export only the snapshot already latched at the first failure, never shutdown time. */
export function failureTimingForSummary(journey) {
  const failures = data(journey, 'failures');
  if (!Array.isArray(failures)) return undefined;
  const timing = data(data(failures, '0'), 'failureTiming');
  if (timing === null || typeof timing !== 'object') return undefined;
  const deadline = data(timing, 'deadline'), gatewayTimer = data(timing, 'gatewayTimer');
  return {
    deadline: ['before', 'after'].includes(deadline) ? deadline : 'unknown',
    gatewayTimer: gatewayTimer === 'fired' ? 'fired' : 'unknown',
  };
}
