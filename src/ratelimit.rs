//! Hierarchical admission control: token and request buckets plus concurrency caps,
//! applied to tenant and app together. Tokens are estimated at admission and
//! reconciled with actual usage when the request settles.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::config::Limits;

#[derive(Debug)]
pub struct Bucket {
    capacity: f64,
    refill_per_sec: f64,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    level: f64,
    last: Instant,
    /// Net charge since the last cluster sync (refunds are negative).
    pending: f64,
}

impl Bucket {
    pub fn per_minute(n: u64) -> Self {
        Self::new(n as f64, 60.0)
    }

    /// A bucket holding `capacity` that refills fully over `period_secs`.
    pub fn new(capacity: f64, period_secs: f64) -> Self {
        Self {
            capacity,
            refill_per_sec: capacity / period_secs,
            state: Mutex::new(State {
                level: capacity,
                last: Instant::now(),
                pending: 0.0,
            }),
        }
    }

    fn refill(&self, s: &mut State, now: Instant) {
        let dt = now.saturating_duration_since(s.last).as_secs_f64();
        s.level = (s.level + dt * self.refill_per_sec).min(self.capacity);
        s.last = now;
    }

    pub fn capacity(&self) -> f64 {
        self.capacity
    }

    pub fn refill_per_sec(&self) -> f64 {
        self.refill_per_sec
    }

    /// Cluster sync, step 1: take the net local charge since the last sync.
    pub fn take_pending(&self) -> f64 {
        std::mem::take(&mut self.state.lock().pending)
    }

    /// Cluster sync, step 2: adopt the cluster-wide level, keeping charges made locally while
    /// the sync was in flight.
    pub fn set_shared_level(&self, level: f64) {
        let mut s = self.state.lock();
        s.level = (level - s.pending).min(self.capacity);
        s.last = Instant::now();
    }

    /// Put back a charge whose sync failed, so it is sent next time.
    pub fn restore_pending(&self, d: f64) {
        self.state.lock().pending += d;
    }

    /// Time until `n` can be taken, or zero if it can be taken now. A request larger than the
    /// whole bucket is admitted once the bucket is full (it then runs into debt).
    fn wait_for(&self, s: &State, n: f64, allow_oversize: bool) -> Duration {
        let need = if allow_oversize {
            n.min(self.capacity)
        } else {
            n
        };
        if s.level >= need {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(((need - s.level) / self.refill_per_sec).min(1e9))
        }
    }

    pub fn available(&self) -> f64 {
        let mut s = self.state.lock();
        self.refill(&mut s, Instant::now());
        s.level
    }

    /// Positive `delta` charges more, negative refunds.
    pub fn adjust(&self, delta: f64) {
        let mut s = self.state.lock();
        self.refill(&mut s, Instant::now());
        s.level = (s.level - delta).min(self.capacity);
        s.pending += delta;
    }
}

#[derive(Debug, Default)]
pub struct Limiter {
    pub tokens: Option<Bucket>,
    pub requests: Option<Bucket>,
    /// Rolling dollar budgets.
    pub usd_day: Option<Bucket>,
    pub usd_month: Option<Bucket>,
    pub max_concurrency: Option<u32>,
    pub inflight: AtomicU32,
    /// Seconds since `EPOCH` of the last admission, so cluster sync can skip idle limiters.
    pub last_used: std::sync::atomic::AtomicU64,
    /// Whether cluster sync has loaded this limiter's shared state at least once.
    pub synced: std::sync::atomic::AtomicBool,
    /// The limits this was built from, so a reload can keep a limiter whose limits are unchanged.
    pub spec: Limits,
}

static EPOCH: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

/// Coarse monotonic seconds, for idle tracking.
pub fn now_secs() -> u64 {
    EPOCH.elapsed().as_secs()
}

impl Limiter {
    pub fn from_limits(l: &Limits) -> Self {
        Self {
            tokens: l.tokens_per_min.map(Bucket::per_minute),
            requests: l.requests_per_min.map(Bucket::per_minute),
            usd_day: l.usd_per_day.map(|b| Bucket::new(b, 86_400.0)),
            usd_month: l.usd_per_month.map(|b| Bucket::new(b, 30.0 * 86_400.0)),
            max_concurrency: l.max_concurrency,
            inflight: AtomicU32::new(0),
            last_used: Default::default(),
            synced: Default::default(),
            spec: l.clone(),
        }
    }

    /// `prev` if it was built from the same limits (keeping its levels, pending cluster
    /// charges and in-flight count across a reload), else `new`.
    pub fn reuse(prev: Option<&Arc<Limiter>>, new: Arc<Limiter>) -> Arc<Limiter> {
        match prev {
            Some(p) if p.spec == new.spec => p.clone(),
            _ => new,
        }
    }

    fn usd_buckets(&self) -> impl Iterator<Item = &Bucket> {
        self.usd_day.iter().chain(self.usd_month.iter())
    }

    /// Remaining dollar headroom (smallest of the budgets), if any budget is set.
    /// Every bucket with a short stable name, for cluster sync.
    pub fn buckets(&self) -> impl Iterator<Item = (&'static str, &Bucket)> {
        [
            ("tok", self.tokens.as_ref()),
            ("req", self.requests.as_ref()),
            ("usd_d", self.usd_day.as_ref()),
            ("usd_m", self.usd_month.as_ref()),
        ]
        .into_iter()
        .filter_map(|(n, b)| b.map(|b| (n, b)))
    }

    pub fn usd_available(&self) -> Option<f64> {
        self.usd_buckets().map(Bucket::available).reduce(f64::min)
    }
}

/// What a request is charged at admission and settles to afterwards.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Cost {
    pub tokens: u64,
    pub usd: f64,
}

#[derive(Debug, PartialEq)]
pub enum Rejection {
    /// Token or request rate limited; retry after the given duration.
    Rate(Duration),
    /// Dollar budget exhausted; it refills after roughly the given duration.
    Budget(Duration),
    /// Too many concurrent requests.
    Concurrency,
}

/// Holds concurrency slots and the charge. Call `settle` with actual usage;
/// dropping without settling keeps the estimate charged.
pub struct Admission {
    limiters: Vec<Arc<Limiter>>,
    charged: Cost,
}

impl Admission {
    pub fn charged(&self) -> Cost {
        self.charged
    }

    pub fn settle(&mut self, actual: Cost) {
        let dt = actual.tokens as f64 - self.charged.tokens as f64;
        let du = actual.usd - self.charged.usd;
        for l in &self.limiters {
            if dt != 0.0
                && let Some(b) = &l.tokens
            {
                b.adjust(dt);
            }
            if du != 0.0 {
                for b in l.usd_buckets() {
                    b.adjust(du);
                }
            }
        }
        self.charged = actual;
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        for l in &self.limiters {
            if l.max_concurrency.is_some() {
                l.inflight.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}

/// Try to admit a request against every limiter (tenant, app, ...) atomically:
/// either all are charged or none.
pub fn try_admit(limiters: &[Arc<Limiter>], cost: Cost) -> Result<Admission, Rejection> {
    // Concurrency first: cheap, and it must be reserved before taking tokens.
    let mut reserved: Vec<&Arc<Limiter>> = Vec::new();
    for l in limiters {
        if let Some(max) = l.max_concurrency {
            let prev = l.inflight.fetch_add(1, Ordering::AcqRel);
            if prev >= max {
                l.inflight.fetch_sub(1, Ordering::AcqRel);
                for r in reserved {
                    r.inflight.fetch_sub(1, Ordering::AcqRel);
                }
                return Err(Rejection::Concurrency);
            }
            reserved.push(l);
        }
    }
    let release = |reserved: Vec<&Arc<Limiter>>| {
        for r in reserved {
            r.inflight.fetch_sub(1, Ordering::AcqRel);
        }
    };

    // Lock all buckets in a fixed order (the order of `limiters`), check, then take.
    let now = Instant::now();
    // (bucket, amount, is_budget)
    let mut buckets: Vec<(&Bucket, f64, bool)> = Vec::new();
    for l in limiters {
        if let Some(b) = &l.tokens {
            buckets.push((b, cost.tokens as f64, false));
        }
        if let Some(b) = &l.requests {
            buckets.push((b, 1.0, false));
        }
        for b in l.usd_buckets() {
            buckets.push((b, cost.usd, true));
        }
    }
    let mut guards: Vec<_> = buckets.iter().map(|(b, _, _)| b.state.lock()).collect();
    let t = now_secs();
    for l in limiters {
        if l.last_used.load(Ordering::Relaxed) != t {
            l.last_used.store(t, Ordering::Relaxed);
        }
    }
    let mut rate_wait = Duration::ZERO;
    let mut budget_wait = Duration::ZERO;
    for ((b, n, budget), g) in buckets.iter().zip(guards.iter_mut()) {
        b.refill(g, now);
        // Rate buckets admit an oversize request once full (else it could never run);
        // dollar budgets never let one request exceed the whole budget.
        let w = b.wait_for(g, *n, !*budget);
        if *budget {
            budget_wait = budget_wait.max(w);
        } else {
            rate_wait = rate_wait.max(w);
        }
    }
    if !budget_wait.is_zero() || !rate_wait.is_zero() {
        drop(guards);
        release(reserved);
        return Err(if !budget_wait.is_zero() {
            Rejection::Budget(budget_wait)
        } else {
            Rejection::Rate(rate_wait)
        });
    }
    for ((_, n, _), g) in buckets.iter().zip(guards.iter_mut()) {
        g.level -= n;
        g.pending += n;
    }
    drop(guards);
    Ok(Admission {
        limiters: limiters.to_vec(),
        charged: cost,
    })
}

/// Admit, waiting for bucket refill when that fits before `deadline`.
pub async fn admit(
    limiters: &[Arc<Limiter>],
    cost: Cost,
    deadline: Instant,
) -> Result<Admission, Rejection> {
    loop {
        match try_admit(limiters, cost) {
            Err(Rejection::Rate(w)) | Err(Rejection::Budget(w))
                if Instant::now() + w <= deadline =>
            {
                tokio::time::sleep(w.max(Duration::from_millis(1))).await
            }
            other => return other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tok(n: u64) -> Cost {
        Cost {
            tokens: n,
            usd: 0.0,
        }
    }

    fn lim(tpm: Option<u64>, rpm: Option<u64>, conc: Option<u32>) -> Arc<Limiter> {
        Arc::new(Limiter::from_limits(&Limits {
            tokens_per_min: tpm,
            requests_per_min: rpm,
            max_concurrency: conc,
            ..Default::default()
        }))
    }

    #[test]
    fn hierarchical_all_or_nothing() {
        let tenant = lim(Some(1000), None, None);
        let app = lim(Some(300), None, None);
        let ls = vec![tenant.clone(), app.clone()];
        let a = try_admit(&ls, tok(200)).unwrap();
        // App has 100 left: a 200 request must be refused and must not charge the tenant.
        let before = tenant.tokens.as_ref().unwrap().available();
        assert!(matches!(try_admit(&ls, tok(200)), Err(Rejection::Rate(_))));
        let after = tenant.tokens.as_ref().unwrap().available();
        assert!((before - after).abs() < 1.0);
        drop(a);
    }

    #[test]
    fn settle_refunds_unused_tokens() {
        let app = lim(Some(1000), None, None);
        let ls = vec![app.clone()];
        let mut a = try_admit(&ls, tok(800)).unwrap();
        assert!(app.tokens.as_ref().unwrap().available() < 201.0);
        a.settle(tok(100));
        assert!(app.tokens.as_ref().unwrap().available() > 899.0);
    }

    #[test]
    fn concurrency_cap_and_release() {
        let app = lim(None, None, Some(1));
        let ls = vec![app.clone()];
        let a = try_admit(&ls, tok(1)).unwrap();
        assert_eq!(try_admit(&ls, tok(1)).err(), Some(Rejection::Concurrency));
        drop(a);
        assert!(try_admit(&ls, tok(1)).is_ok());
    }

    #[test]
    fn requests_per_minute() {
        let app = lim(None, Some(2), None);
        let ls = vec![app];
        let _a = try_admit(&ls, tok(1)).unwrap();
        let _b = try_admit(&ls, tok(1)).unwrap();
        match try_admit(&ls, tok(1)) {
            Err(Rejection::Rate(w)) => {
                assert!(w > Duration::from_secs(20) && w <= Duration::from_secs(30))
            }
            _ => panic!("expected rate rejection"),
        }
    }

    #[tokio::test]
    async fn admit_waits_when_deadline_allows() {
        let app = lim(Some(6000), None, None); // 100 tokens/s
        let ls = vec![app];
        let _a = try_admit(&ls, tok(6000)).unwrap();
        let t = Instant::now();
        let r = admit(&ls, tok(10), Instant::now() + Duration::from_secs(1)).await;
        assert!(r.is_ok());
        assert!(t.elapsed() >= Duration::from_millis(80));
        // A deadline too short to refill rejects immediately.
        let r = admit(&ls, tok(5000), Instant::now() + Duration::from_millis(10)).await;
        assert!(matches!(r, Err(Rejection::Rate(_))));
    }

    #[test]
    fn dollar_budget_rejects_and_refunds() {
        let app = Arc::new(Limiter::from_limits(&Limits {
            usd_per_day: Some(1.0),
            ..Default::default()
        }));
        let ls = vec![app.clone()];
        let mut a = try_admit(
            &ls,
            Cost {
                tokens: 0,
                usd: 0.9,
            },
        )
        .unwrap();
        assert!(matches!(
            try_admit(
                &ls,
                Cost {
                    tokens: 0,
                    usd: 0.5
                }
            ),
            Err(Rejection::Budget(_))
        ));
        a.settle(Cost {
            tokens: 0,
            usd: 0.1,
        });
        assert!(app.usd_available().unwrap() > 0.89);
        assert!(
            try_admit(
                &ls,
                Cost {
                    tokens: 0,
                    usd: 0.5
                }
            )
            .is_ok()
        );
    }

    #[test]
    fn cluster_sync_keeps_inflight_charges() {
        let b = Bucket::per_minute(100);
        b.adjust(30.0);
        assert_eq!(b.take_pending(), 30.0);
        b.adjust(5.0); // charged while the sync is in flight
        b.set_shared_level(50.0); // cluster says 50 left after our 30
        assert!((b.available() - 45.0).abs() < 0.1);
        assert_eq!(b.take_pending(), 5.0);
        b.restore_pending(5.0);
        assert_eq!(b.take_pending(), 5.0);
    }
}
