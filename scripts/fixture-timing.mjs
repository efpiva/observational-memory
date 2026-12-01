// Fixture-only observations. Deadline passage is not proof that a timer fired.
export function captureFailureTiming(deadline, gatewayTimerFired, now = Date.now()) {
  return Object.freeze({
    deadline: Number.isFinite(deadline) && Number.isFinite(now) ? (now < deadline ? 'before' : 'after') : 'unknown',
    gatewayTimer: gatewayTimerFired === true ? 'fired' : 'unknown',
  });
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
