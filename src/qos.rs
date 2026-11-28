//! QoS scheduler: when a pool is at its concurrency limit, requests wait in per-class
//! queues. Classes share capacity by weighted fair queuing (stride scheduling on
//! estimated tokens); inside a class, apps share by deficit round-robin, so one app
//! cannot starve the others. Weight-0 classes run only when every other class is idle.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::config::Class;

const QUANTUM: i64 = 4096;

struct Waiter {
    cost: u64,
    tx: oneshot::Sender<Permit>,
}

#[derive(Default)]
struct ClassQueue {
    pass: f64,
    apps: HashMap<Arc<str>, VecDeque<Waiter>>,
    rr: VecDeque<Arc<str>>,
    deficit: HashMap<Arc<str>, i64>,
    len: usize,
}

impl ClassQueue {
    fn push(&mut self, app: Arc<str>, w: Waiter) {
        let q = self.apps.entry(app.clone()).or_default();
        if q.is_empty() {
            self.rr.push_back(app);
        }
        q.push_back(w);
        self.len += 1;
    }

    /// Deficit round-robin across apps. Skips waiters that gave up.
    fn pop(&mut self) -> Option<Waiter> {
        loop {
            let app = self.rr.front()?.clone();
            let q = self.apps.get_mut(&app).expect("rr entry without queue");
            while q.front().is_some_and(|w| w.tx.is_closed()) {
                q.pop_front();
                self.len -= 1;
            }
            if q.is_empty() {
                self.apps.remove(&app);
                self.deficit.remove(&app);
                self.rr.pop_front();
                continue;
            }
            let cost = q.front().unwrap().cost.max(1) as i64;
            let d = self.deficit.entry(app.clone()).or_insert(0);
            if *d >= cost {
                *d -= cost;
                let w = q.pop_front().unwrap();
                self.len -= 1;
                if q.is_empty() {
                    self.apps.remove(&app);
                    self.deficit.remove(&app);
                    self.rr.pop_front();
                }
                return Some(w);
            }
            *d += QUANTUM;
            self.rr.rotate_left(1);
        }
    }
}

struct State {
    inflight: u32,
    limit: u32,
    classes: [ClassQueue; 4],
    vtime: f64,
}

pub struct Scheduler {
    weights: [u32; 4],
    state: Mutex<State>,
}

/// A slot in the pool. Dropping it frees the slot and wakes the next waiter.
pub struct Permit {
    sched: Arc<Scheduler>,
    armed: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.armed {
            self.sched.release();
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct QueueTimeout;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub inflight: u32,
    pub queued: [usize; 4],
}

impl Scheduler {
    pub fn new(limit: u32, weights: [u32; 4]) -> Arc<Self> {
        Arc::new(Self {
            weights,
            state: Mutex::new(State {
                inflight: 0,
                limit,
                classes: Default::default(),
                vtime: 0.0,
            }),
        })
    }

    pub fn snapshot(&self) -> Snapshot {
        let s = self.state.lock();
        Snapshot {
            inflight: s.inflight,
            queued: std::array::from_fn(|i| s.classes[i].len),
        }
    }

    pub async fn acquire(
        self: &Arc<Self>,
        class: Class,
        app: &Arc<str>,
        cost: u64,
        deadline: Instant,
    ) -> Result<Permit, QueueTimeout> {
        let rx = {
            let mut s = self.state.lock();
            let queued: usize = s.classes.iter().map(|c| c.len).sum();
            if s.inflight < s.limit && queued == 0 {
                s.inflight += 1;
                return Ok(Permit {
                    sched: self.clone(),
                    armed: true,
                });
            }
            let (tx, rx) = oneshot::channel();
            let vtime = s.vtime;
            let cq = &mut s.classes[class.idx()];
            if cq.len == 0 {
                // A class returning from idle must not bank credit from its idle time.
                cq.pass = cq.pass.max(vtime);
            }
            cq.push(app.clone(), Waiter { cost, tx });
            self.dispatch(&mut s);
            rx
        };
        match tokio::time::timeout_at(deadline.into(), rx).await {
            Ok(Ok(p)) => Ok(p),
            _ => Err(QueueTimeout),
        }
    }

    /// Take a slot only if one is free right now and nobody is queued.
    pub fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut s = self.state.lock();
        let queued: usize = s.classes.iter().map(|c| c.len).sum();
        if s.inflight < s.limit && queued == 0 {
            s.inflight += 1;
            Some(Permit {
                sched: self.clone(),
                armed: true,
            })
        } else {
            None
        }
    }

    pub fn limit(&self) -> u32 {
        self.state.lock().limit
    }

    /// Change the concurrency limit. Raising it wakes queued requests; lowering it lets
    /// in-flight requests drain.
    pub fn set_limit(self: &Arc<Self>, limit: u32) {
        let mut s = self.state.lock();
        s.limit = limit.max(1);
        self.dispatch(&mut s);
    }

    fn release(self: &Arc<Self>) {
        let mut s = self.state.lock();
        s.inflight -= 1;
        self.dispatch(&mut s);
    }

    fn dispatch(self: &Arc<Self>, s: &mut State) {
        while s.inflight < s.limit {
            let Some(w) = self.pick(s) else { return };
            s.inflight += 1;
            if let Err(mut p) = w.tx.send(Permit {
                sched: self.clone(),
                armed: true,
            }) {
                // Waiter gave up between the closed check and now.
                p.armed = false;
                s.inflight -= 1;
            }
        }
    }

    fn pick(&self, s: &mut State) -> Option<Waiter> {
        loop {
            let weighted = (0..4)
                .filter(|&i| s.classes[i].len > 0 && self.weights[i] > 0)
                .min_by(|&a, &b| {
                    s.classes[a]
                        .pass
                        .total_cmp(&s.classes[b].pass)
                        .then(a.cmp(&b))
                });
            let idx = match weighted {
                Some(i) => i,
                None => (0..4).find(|&i| s.classes[i].len > 0)?,
            };
            match s.classes[idx].pop() {
                Some(w) => {
                    if self.weights[idx] > 0 {
                        let c = &mut s.classes[idx];
                        c.pass += w.cost.max(1) as f64 / self.weights[idx] as f64;
                        s.vtime = c.pass;
                    }
                    return Some(w);
                }
                None => continue, // class only held abandoned waiters; len is now 0
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn far() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    /// Fill the single slot, queue a set of requests, then record the order they are served.
    async fn serve_order(weights: [u32; 4], reqs: Vec<(Class, &'static str, u64)>) -> Vec<usize> {
        let s = Scheduler::new(1, weights);
        let blocker = s
            .acquire(Class::Standard, &Arc::from("x"), 1, far())
            .await
            .unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for (i, (class, app, cost)) in reqs.into_iter().enumerate() {
            let s2 = s.clone();
            let order = order.clone();
            handles.push(tokio::spawn(async move {
                let p = s2
                    .acquire(class, &Arc::from(app), cost, far())
                    .await
                    .unwrap();
                order.lock().push(i);
                tokio::task::yield_now().await;
                drop(p);
            }));
            // Make sure each waiter is enqueued before the next one.
            while s.snapshot().queued.iter().sum::<usize>() < i + 1 {
                tokio::task::yield_now().await;
            }
        }
        drop(blocker);
        for h in handles {
            h.await.unwrap();
        }

        order.lock().clone()
    }

    #[tokio::test]
    async fn fast_path_without_contention() {
        let s = Scheduler::new(2, [8, 4, 1, 0]);
        let a = s
            .acquire(Class::Batch, &Arc::from("a"), 10, far())
            .await
            .unwrap();
        let _b = s
            .acquire(Class::Batch, &Arc::from("a"), 10, far())
            .await
            .unwrap();
        assert_eq!(s.snapshot().inflight, 2);
        drop(a);
        assert_eq!(s.snapshot().inflight, 1);
    }

    #[tokio::test]
    async fn weighted_share_between_classes() {
        // 6 batch requests queued first, then 6 interactive. With weights 8:1 and equal cost,
        // interactive should get most early slots despite arriving later.
        let mut reqs = vec![];
        for _ in 0..6 {
            reqs.push((Class::Batch, "etl", 100));
        }
        for _ in 0..6 {
            reqs.push((Class::Interactive, "chat", 100));
        }
        let order = serve_order([8, 4, 1, 0], reqs).await;
        let first_six_interactive = order[..7].iter().filter(|&&i| i >= 6).count();
        assert!(first_six_interactive >= 5, "order was {order:?}");
    }

    #[tokio::test]
    async fn background_only_when_idle() {
        let reqs = vec![
            (Class::Background, "bg", 1),
            (Class::Batch, "etl", 1),
            (Class::Batch, "etl", 1),
        ];
        let order = serve_order([8, 4, 1, 0], reqs).await;
        assert_eq!(order, vec![1, 2, 0]);
    }

    #[tokio::test]
    async fn fair_between_apps_in_class() {
        // App "hog" queues 6 requests before app "small" queues 3; DRR interleaves them.
        let mut reqs = vec![];
        for _ in 0..6 {
            reqs.push((Class::Standard, "hog", 1000));
        }
        for _ in 0..3 {
            reqs.push((Class::Standard, "small", 1000));
        }
        let order = serve_order([8, 4, 1, 0], reqs).await;
        let pos_last_small = order.iter().position(|&i| i == 8).unwrap();
        assert!(pos_last_small <= 6, "small app starved: {order:?}");
    }

    #[tokio::test]
    async fn raising_limit_wakes_waiters() {
        let s = Scheduler::new(1, [8, 4, 1, 0]);
        let _p = s
            .acquire(Class::Standard, &Arc::from("a"), 1, far())
            .await
            .unwrap();
        assert!(s.try_acquire().is_none());
        let s2 = s.clone();
        let h = tokio::spawn(async move {
            s2.acquire(Class::Standard, &Arc::from("b"), 1, far())
                .await
                .is_ok()
        });
        while s.snapshot().queued[1] == 0 {
            tokio::task::yield_now().await;
        }
        s.set_limit(2);
        assert!(h.await.unwrap());
    }

    #[tokio::test]
    async fn deadline_and_abandoned_waiters() {
        let s = Scheduler::new(1, [8, 4, 1, 0]);
        let p = s
            .acquire(Class::Standard, &Arc::from("a"), 1, far())
            .await
            .unwrap();
        let r = s
            .acquire(
                Class::Standard,
                &Arc::from("b"),
                1,
                Instant::now() + Duration::from_millis(20),
            )
            .await;
        assert!(r.is_err());
        // The timed-out waiter must not hold the slot after release.
        drop(p);
        assert_eq!(s.snapshot().inflight, 0);
        assert!(
            s.acquire(Class::Standard, &Arc::from("c"), 1, far())
                .await
                .is_ok()
        );
    }
}
