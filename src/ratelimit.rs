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
    state: Mutex<(f64, Instant)>,
}

impl Bucket {
    pub fn per_minute(n: u64) -> Self {
        let cap = n as f64;
        Self {
            capacity: cap,
            refill_per_sec: cap / 60.0,
            state: Mutex::new((cap, Instant::now())),
        }
    }

    fn refill(&self, s: &mut (f64, Instant), now: Instant) {
        let dt = now.saturating_duration_since(s.1).as_secs_f64();
        s.0 = (s.0 + dt * self.refill_per_sec).min(self.capacity);
        s.1 = now;
    }

    /// Time until `n` can be taken, or zero if it can be taken now. A request larger than the
    /// whole bucket is admitted once the bucket is full (it then runs into debt).
    fn wait_for(&self, s: &(f64, Instant), n: f64) -> Duration {
        let need = n.min(self.capacity);
        if s.0 >= need {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((need - s.0) / self.refill_per_sec)
        }
    }

    pub fn available(&self) -> f64 {
        let mut s = self.state.lock();
        self.refill(&mut s, Instant::now());
        s.0
    }

    /// Positive `delta` charges more, negative refunds.
    pub fn adjust(&self, delta: f64) {
        let mut s = self.state.lock();
        self.refill(&mut s, Instant::now());
        s.0 = (s.0 - delta).min(self.capacity);
    }
}

#[derive(Debug, Default)]
pub struct Limiter {
    pub tokens: Option<Bucket>,
    pub requests: Option<Bucket>,
    pub max_concurrency: Option<u32>,
    pub inflight: AtomicU32,
}

impl Limiter {
    pub fn from_limits(l: &Limits) -> Self {
        Self {
            tokens: l.tokens_per_min.map(Bucket::per_minute),
            requests: l.requests_per_min.map(Bucket::per_minute),
            max_concurrency: l.max_concurrency,
            inflight: AtomicU32::new(0),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Rejection {
    /// Rate limited; retry after the given duration.
    Rate(Duration),
    /// Too many concurrent requests.
    Concurrency,
}

/// Holds concurrency slots and the token charge. Call `settle` with actual usage;
/// dropping without settling keeps the estimate charged.
pub struct Admission {
    limiters: Vec<Arc<Limiter>>,
    charged: u64,
}

impl Admission {
    pub fn charged(&self) -> u64 {
        self.charged
    }

    pub fn settle(&mut self, actual_tokens: u64) {
        let delta = actual_tokens as f64 - self.charged as f64;
        if delta != 0.0 {
            for l in &self.limiters {
                if let Some(b) = &l.tokens {
                    b.adjust(delta);
                }
            }
        }
        self.charged = actual_tokens;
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

/// Try to admit a request costing `est_tokens` against every limiter (tenant, app, ...)
/// atomically: either all are charged or none.
pub fn try_admit(limiters: &[Arc<Limiter>], est_tokens: u64) -> Result<Admission, Rejection> {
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
    let buckets: Vec<(&Bucket, f64)> = limiters
        .iter()
        .flat_map(|l| {
            l.tokens
                .iter()
                .map(move |b| (b, est_tokens as f64))
                .chain(l.requests.iter().map(|b| (b, 1.0)))
        })
        .collect();
    let mut guards: Vec<_> = buckets.iter().map(|(b, _)| b.state.lock()).collect();
    let mut wait = Duration::ZERO;
    for ((b, n), g) in buckets.iter().zip(guards.iter_mut()) {
        b.refill(g, now);
        wait = wait.max(b.wait_for(g, *n));
    }
    if !wait.is_zero() {
        drop(guards);
        release(reserved);
        return Err(Rejection::Rate(wait));
    }
    for ((_, n), g) in buckets.iter().zip(guards.iter_mut()) {
        g.0 -= n;
    }
    drop(guards);
    Ok(Admission {
        limiters: limiters.to_vec(),
        charged: est_tokens,
    })
}

/// Admit, waiting for bucket refill when that fits before `deadline`.
pub async fn admit(
    limiters: &[Arc<Limiter>],
    est_tokens: u64,
    deadline: Instant,
) -> Result<Admission, Rejection> {
    loop {
        match try_admit(limiters, est_tokens) {
            Err(Rejection::Rate(w)) if Instant::now() + w <= deadline => {
                tokio::time::sleep(w.max(Duration::from_millis(1))).await
            }
            other => return other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lim(tpm: Option<u64>, rpm: Option<u64>, conc: Option<u32>) -> Arc<Limiter> {
        Arc::new(Limiter::from_limits(&Limits {
            tokens_per_min: tpm,
            requests_per_min: rpm,
            max_concurrency: conc,
        }))
    }

    #[test]
    fn hierarchical_all_or_nothing() {
        let tenant = lim(Some(1000), None, None);
        let app = lim(Some(300), None, None);
        let ls = vec![tenant.clone(), app.clone()];
        let a = try_admit(&ls, 200).unwrap();
        // App has 100 left: a 200 request must be refused and must not charge the tenant.
        let before = tenant.tokens.as_ref().unwrap().available();
        assert!(matches!(try_admit(&ls, 200), Err(Rejection::Rate(_))));
        let after = tenant.tokens.as_ref().unwrap().available();
        assert!((before - after).abs() < 1.0);
        drop(a);
    }

    #[test]
    fn settle_refunds_unused_tokens() {
        let app = lim(Some(1000), None, None);
        let ls = vec![app.clone()];
        let mut a = try_admit(&ls, 800).unwrap();
        assert!(app.tokens.as_ref().unwrap().available() < 201.0);
        a.settle(100);
        assert!(app.tokens.as_ref().unwrap().available() > 899.0);
    }

    #[test]
    fn concurrency_cap_and_release() {
        let app = lim(None, None, Some(1));
        let ls = vec![app.clone()];
        let a = try_admit(&ls, 1).unwrap();
        assert_eq!(try_admit(&ls, 1).err(), Some(Rejection::Concurrency));
        drop(a);
        assert!(try_admit(&ls, 1).is_ok());
    }

    #[test]
    fn requests_per_minute() {
        let app = lim(None, Some(2), None);
        let ls = vec![app];
        let _a = try_admit(&ls, 1).unwrap();
        let _b = try_admit(&ls, 1).unwrap();
        match try_admit(&ls, 1) {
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
        let _a = try_admit(&ls, 6000).unwrap();
        let t = Instant::now();
        let r = admit(&ls, 10, Instant::now() + Duration::from_secs(1)).await;
        assert!(r.is_ok());
        assert!(t.elapsed() >= Duration::from_millis(80));
        // A deadline too short to refill rejects immediately.
        let r = admit(&ls, 5000, Instant::now() + Duration::from_millis(10)).await;
        assert!(matches!(r, Err(Rejection::Rate(_))));
    }
}
