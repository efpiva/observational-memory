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
/** Passive observations from the shared journey-budget origin, never a new deadline. */
export function createResetSettlementTiming(origin = performance.now()) {
  const observations = Object.fromEntries([...elapsedFields, 'statusStarted', 'statusCompleted'].map(key => [key, 'unknown']));
  return {
    mark(field, now = performance.now()) {
      if (!elapsedFields.includes(field)) throw Error('unknown_fixture_elapsed_boundary');
      observations[field] = elapsedRange(origin, now);
    },
    statusStarted() {
      observations.statusStarted = Math.min(12, (observations.statusStarted === 'unknown' ? 0 : observations.statusStarted) + 1);
      if (observations.statusCompleted === 'unknown') observations.statusCompleted = 0;
    },
    statusCompleted() {
      if (observations.statusStarted !== 'unknown') observations.statusCompleted = Math.min(observations.statusStarted, observations.statusCompleted + 1);
    },
    failed(failure) { return matchingResetSettlement(failure) ? Object.freeze({ ...observations }) : undefined; },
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
  return result;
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
