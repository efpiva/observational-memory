//! Runtime-local bookkeeping, called synchronously by one owner. No tasks,
//! threads, locks, timers, database effects, or inference run in this object.
use crate::records::ScopeIdentity;
use crate::store::scope_key;
use std::collections::HashMap;
use std::fmt;

pub const DEFAULT_MAX_WORKERS: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinatorError {
    InvalidLimit,
    InvalidScope,
    Closed,
    UnknownAttempt,
    CounterExhausted,
}
type Result<T> = std::result::Result<T, CoordinatorError>;

/// The full evidence scope accompanies each dispatch, but exclusion is by the
/// logical session. Generation, lineage and session-ID changes cannot start a
/// second task while an older task for that logical session still owns effects.
#[derive(Clone, Hash, PartialEq, Eq)]
struct SessionKey {
    host: String,
    domain: String,
    agent: String,
    store: String,
    key: String,
}
impl From<&ScopeIdentity> for SessionKey {
    fn from(s: &ScopeIdentity) -> Self {
        Self {
            host: s.host_namespace.clone(),
            domain: s.persistence_domain.clone(),
            agent: s.agent_id.clone(),
            store: s.native_store_id.clone(),
            key: s.session_key.clone(),
        }
    }
}
#[derive(Clone, PartialEq, Eq)]
pub struct Dispatch {
    pub attempt: u64,
    pub wake: u64,
    pub scope: ScopeIdentity,
}
impl fmt::Debug for Dispatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dispatch")
            .field("attempt", &self.attempt)
            .field("wake", &self.wake)
            .field("scope", &"<protected>")
            .finish()
    }
}
struct Pending {
    scope: ScopeIdentity,
    session: SessionKey,
    first: u64,
    latest: u64,
    ready: bool,
}
struct Live {
    scope_key: String,
    dispatch: Dispatch,
}

/// The adapter must close callback/tool/commit authority and settle or reconcile
/// issued local mutations BEFORE reporting an exit. This enum is an assertion
/// by that owner, not a proof of provider termination or authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskExit {
    CaughtUp,
    /// A finite stage was saved; more work remains. Yield fairly to other scopes.
    Yield,
    /// Retain pending input, but do not immediately retry an unchanged wake.
    Failed,
}

pub struct Coordinator {
    max_workers: usize,
    serial: u64,
    closed: bool,
    // Coalesce within a full evidence scope. Do not lose an older generation's
    // pending input when a newer scope for the same logical session arrives.
    pending: HashMap<String, Pending>,
    live: HashMap<SessionKey, Live>,
}
impl Default for Coordinator {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_WORKERS).expect("positive default")
    }
}
impl Coordinator {
    pub fn new(max_workers: usize) -> Result<Self> {
        if max_workers == 0 {
            return Err(CoordinatorError::InvalidLimit);
        }
        Ok(Self {
            max_workers,
            serial: 0,
            closed: false,
            pending: HashMap::new(),
            live: HashMap::new(),
        })
    }
    pub fn live_count(&self) -> usize {
        self.live.len()
    }
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }
    /// Call after durable capture or a policy-authorized recovery read. This
    /// method neither saves nor acknowledges input, even when it returns a task.
    pub fn wake(&mut self, scope: ScopeIdentity) -> Result<Vec<Dispatch>> {
        if self.closed {
            return Err(CoordinatorError::Closed);
        }
        let key = scope_key(&scope).map_err(|_| CoordinatorError::InvalidScope)?;
        let serial = self.next_serial()?;
        let session = SessionKey::from(&scope);
        self.pending
            .entry(key)
            .and_modify(|p| {
                p.latest = serial;
                p.ready = true;
            })
            .or_insert(Pending {
                scope,
                session,
                first: serial,
                latest: serial,
                ready: true,
            });
        Ok(self.dispatch())
    }
    /// Take an owned scope/wake snapshot before the next finite stage read.
    /// Arrivals after this call remain newer than this attempt's seen frontier.
    pub fn refresh(&mut self, attempt: u64) -> Result<Dispatch> {
        if self.closed {
            return Err(CoordinatorError::Closed);
        }
        let live = self
            .live
            .values_mut()
            .find(|live| live.dispatch.attempt == attempt)
            .ok_or(CoordinatorError::UnknownAttempt)?;
        let pending = self
            .pending
            .get(&live.scope_key)
            .ok_or(CoordinatorError::UnknownAttempt)?;
        live.dispatch.wake = pending.latest;
        Ok(live.dispatch.clone())
    }
    /// Exact-attempt release only, after the adapter's local-effect close path.
    /// No timeout or reset calls this implicitly. A stale completion is inert.
    pub fn finish(&mut self, attempt: u64, exit: TaskExit) -> Result<Vec<Dispatch>> {
        let session = self
            .live
            .iter()
            .find(|(_, live)| live.dispatch.attempt == attempt)
            .map(|(key, _)| key.clone())
            .ok_or(CoordinatorError::UnknownAttempt)?;
        // Reserve a new fairness position before mutating either map.
        let fairness = if exit == TaskExit::Yield && !self.closed {
            Some(self.next_serial()?)
        } else {
            None
        };
        let live = self.live.remove(&session).expect("matched live entry");
        if let Some(pending) = self.pending.get_mut(&live.scope_key) {
            match exit {
                TaskExit::CaughtUp if pending.latest == live.dispatch.wake => {
                    self.pending.remove(&live.scope_key);
                }
                TaskExit::Failed => pending.ready = pending.latest > live.dispatch.wake,
                TaskExit::Yield => {
                    pending.ready = true;
                    if let Some(first) = fairness {
                        pending.first = first;
                    }
                }
                TaskExit::CaughtUp => {} // A newer arrival remains pending.
            }
        }
        Ok(self.dispatch())
    }
    /// Remove queued work for an exact native session locator inside this
    /// persistence domain; return live attempts for the adapter to cancel.
    /// The caller still owns deletion/policy checks and native settlement.
    /// A replacement sessionId under the same key is not revoked accidentally.
    pub fn revoke(&mut self, scope: &ScopeIdentity) -> Result<Vec<u64>> {
        scope_key(scope).map_err(|_| CoordinatorError::InvalidScope)?;
        let session = SessionKey::from(scope);
        self.pending
            .retain(|_, p| p.session != session || p.scope.session_id != scope.session_id);
        Ok(self
            .live
            .get(&session)
            .filter(|live| live.dispatch.scope.session_id == scope.session_id)
            .map(|live| vec![live.dispatch.attempt])
            .unwrap_or_default())
    }
    /// Close admission, not supervision. Live entries remain until finish().
    pub fn close(&mut self) -> Vec<u64> {
        self.closed = true;
        self.pending.clear();
        let mut attempts: Vec<_> = self.live.values().map(|l| l.dispatch.attempt).collect();
        attempts.sort_unstable();
        attempts
    }
    fn next_serial(&mut self) -> Result<u64> {
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or(CoordinatorError::CounterExhausted)?;
        Ok(self.serial)
    }
    fn dispatch(&mut self) -> Vec<Dispatch> {
        let mut started = Vec::new();
        while !self.closed && self.live.len() < self.max_workers {
            let next = self
                .pending
                .iter()
                .filter(|(_, p)| p.ready && !self.live.contains_key(&p.session))
                .min_by_key(|(_, p)| p.first)
                .map(|(key, p)| (key.clone(), p.session.clone()));
            let Some((key, session)) = next else {
                break;
            };
            // Wake/fairness positions are unique in this owner. A repeated
            // dispatch requires a newer wake or yield position, never a timer.
            let pending = self.pending.get(&key).expect("selected pending entry");
            let dispatch = Dispatch {
                attempt: pending.first.max(pending.latest),
                wake: pending.latest,
                scope: pending.scope.clone(),
            };
            self.live.insert(
                session,
                Live {
                    scope_key: key,
                    dispatch: dispatch.clone(),
                },
            );
            started.push(dispatch);
        }
        started
    }
}
