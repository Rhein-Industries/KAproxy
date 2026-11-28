//! Cluster mode: several gateway instances share token, request and dollar buckets and the
//! runtime key store through Redis.
//!
//! The request path never waits on Redis. Each instance admits against its local buckets as
//! before and remembers its net charge. Every `sync_interval_ms` a background task sends all
//! pending charges in one pipeline; a Lua script applies them to a shared token bucket per
//! limiter (refilled by Redis server time) and returns the shared level, which each instance
//! adopts. Cluster-wide limits therefore hold to within one sync interval of traffic, budgets
//! survive restarts and reloads, and if Redis is unreachable every instance keeps enforcing
//! its local view and catches up when Redis is back.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use metrics::{counter, histogram};
use redis::AsyncCommands;
use redis::aio::ConnectionManager;

use crate::auth::{DynamicKey, KeyOp};
use crate::config::ClusterConfig;
use crate::ratelimit::{Bucket, Limiter, now_secs};
use crate::server::AppState;

/// Shared token bucket: KEYS[1] = bucket; ARGV = capacity, refill per second, delta, ttl seconds.
/// Returns the level after refill and charge, as a string (Lua numbers truncate otherwise).
const BUCKET_LUA: &str = r#"
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local delta = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1e6
local v = redis.call('HMGET', KEYS[1], 'l', 't')
local level = tonumber(v[1]) or cap
local last = tonumber(v[2]) or now
if now > last then level = level + (now - last) * rate end
if level > cap then level = cap end
level = level - delta
redis.call('HSET', KEYS[1], 'l', tostring(level), 't', tostring(now))
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
return tostring(level)
"#;

/// Health of the cluster link, shown in `/admin/status`.
#[derive(Debug, Default)]
pub struct Status {
    pub connected: AtomicBool,
    /// Milliseconds since the process started, at the last successful sync.
    pub last_sync_ms: AtomicU64,
    pub errors: AtomicU64,
    pub buckets_synced: AtomicU64,
}

impl Status {
    pub fn json(&self) -> serde_json::Value {
        let last = self.last_sync_ms.load(Ordering::Relaxed);
        serde_json::json!({
            "connected": self.connected.load(Ordering::Relaxed),
            "last_sync_ms_ago": (last > 0).then(|| started().elapsed().as_millis() as u64 - last),
            "errors": self.errors.load(Ordering::Relaxed),
            "buckets_synced": self.buckets_synced.load(Ordering::Relaxed),
        })
    }
}

fn started() -> Instant {
    static T: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    *T
}

struct Link {
    conn: ConnectionManager,
    sha: String,
}

pub struct Cluster {
    cfg: ClusterConfig,
    url: String,
    status: Arc<Status>,
}

impl Cluster {
    pub fn new(cfg: &ClusterConfig) -> Result<Self> {
        let url = cfg.url()?;
        redis::Client::open(url.as_str()).context("cluster.redis_url")?;
        Ok(Self {
            cfg: cfg.clone(),
            url,
            status: Arc::default(),
        })
    }

    pub fn status(&self) -> Arc<Status> {
        self.status.clone()
    }

    /// Start the sync loop. Runs until the process exits.
    pub fn spawn(self, state: Arc<AppState>) -> tokio::task::JoinHandle<()> {
        state.keys.enable_outbox();
        let _ = state.cluster.set(self.status.clone());
        started();
        tokio::spawn(self.run(state))
    }

    async fn connect(&self) -> Result<Link> {
        let client = redis::Client::open(self.url.as_str())?;
        let cfg = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Duration::from_secs(2))
            .set_response_timeout(Duration::from_secs(2));
        let mut conn = ConnectionManager::new_with_config(client, cfg).await?;
        let sha: String = redis::cmd("SCRIPT")
            .arg("LOAD")
            .arg(BUCKET_LUA)
            .query_async(&mut conn)
            .await?;
        Ok(Link { conn, sha })
    }

    async fn run(self, state: Arc<AppState>) {
        let mut link: Option<Link> = None;
        let mut keys_version: Option<i64> = None;
        let mut tick =
            tokio::time::interval(Duration::from_millis(self.cfg.sync_interval_ms.max(10)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_warn = Instant::now() - Duration::from_secs(60);
        loop {
            tick.tick().await;
            if link.is_none() {
                match self.connect().await {
                    Ok(mut l) => {
                        if let Err(e) = self.seed_keys(&mut l, &state).await {
                            tracing::warn!(error = %e, "cluster: seeding key store");
                        }
                        tracing::info!("cluster: connected to redis");
                        link = Some(l);
                    }
                    Err(e) => {
                        self.failed(&mut last_warn, &e);
                        continue;
                    }
                }
            }
            let l = link.as_mut().unwrap();
            let t0 = Instant::now();
            let r = async {
                self.sync_buckets(l, &state).await?;
                self.sync_keys(l, &state, &mut keys_version).await
            }
            .await;
            match r {
                Ok(()) => {
                    histogram!("kaproxy_cluster_sync_seconds").record(t0.elapsed().as_secs_f64());
                    self.status.connected.store(true, Ordering::Relaxed);
                    self.status
                        .last_sync_ms
                        .store(started().elapsed().as_millis() as u64, Ordering::Relaxed);
                }
                Err(e) => {
                    if e.to_string().contains("NOSCRIPT") {
                        link = None; // Redis restarted; reconnect and reload the script.
                    }
                    self.failed(&mut last_warn, &e);
                }
            }
        }
    }

    fn failed(&self, last_warn: &mut Instant, e: &dyn std::fmt::Display) {
        self.status.connected.store(false, Ordering::Relaxed);
        self.status.errors.fetch_add(1, Ordering::Relaxed);
        counter!("kaproxy_cluster_sync_errors_total").increment(1);
        if last_warn.elapsed() > Duration::from_secs(10) {
            *last_warn = Instant::now();
            tracing::warn!(error = %e, "cluster sync failed; enforcing limits locally until redis is back");
        }
    }

    fn key(&self, parts: &[&str]) -> String {
        let mut k = self.cfg.prefix.clone();
        for p in parts {
            k.push(':');
            k.push_str(p);
        }
        k
    }

    async fn sync_buckets(&self, l: &mut Link, state: &AppState) -> Result<()> {
        let rt = state.runtime.load_full();
        let now = now_secs();
        let idle = self.cfg.idle_after_s;
        // Recently used, or never loaded from the cluster (new after startup or a reload).
        let active = |lim: &Limiter| {
            !lim.synced.load(Ordering::Relaxed)
                || now.saturating_sub(lim.last_used.load(Ordering::Relaxed)) <= idle
        };

        let mut lims: Vec<(String, Arc<Limiter>)> = Vec::new();
        lims.extend(
            rt.tenant_limits
                .iter()
                .filter(|(_, l)| active(l))
                .map(|(t, l)| (format!("t:{t}"), l.clone())),
        );
        lims.extend(
            rt.app_limits
                .iter()
                .filter(|(_, l)| active(l))
                .map(|(a, l)| (format!("a:{a}"), l.clone())),
        );
        lims.extend(
            rt.end_user_limiters
                .iter()
                .filter(|e| active(e.value()))
                .map(|e| (format!("u:{}|{}", e.key().0, e.key().1), e.value().clone())),
        );
        let mut work: Vec<(String, &Bucket, f64)> = Vec::new();
        for (scope, lim) in &lims {
            for (name, b) in lim.buckets() {
                work.push((self.key(&["rl", scope, name]), b, 0.0));
            }
        }
        if work.is_empty() {
            return Ok(());
        }

        let mut pipe = redis::pipe();
        for (key, b, d) in work.iter_mut() {
            *d = b.take_pending();
            let period = b.capacity() / b.refill_per_sec();
            let ttl = (period * 2.0).ceil().max(120.0) as u64;
            pipe.cmd("EVALSHA")
                .arg(&l.sha)
                .arg(1)
                .arg(&*key)
                .arg(b.capacity())
                .arg(b.refill_per_sec())
                .arg(*d)
                .arg(ttl);
        }
        match pipe.query_async::<Vec<String>>(&mut l.conn).await {
            Ok(levels) => {
                for ((_, b, _), lvl) in work.iter().zip(levels) {
                    if let Ok(v) = lvl.parse::<f64>() {
                        b.set_shared_level(v);
                    }
                }
                for (_, lim) in &lims {
                    lim.synced.store(true, Ordering::Relaxed);
                }
                self.status
                    .buckets_synced
                    .store(work.len() as u64, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                // Not applied (or unknown): keep the charges for the next attempt. A pipeline
                // that failed half way may double-count a little; that errs on the safe side.
                for (_, b, d) in &work {
                    b.restore_pending(*d);
                }
                Err(e.into())
            }
        }
    }

    /// First connection: if the cluster has no key store yet, seed it from this instance.
    async fn seed_keys(&self, l: &mut Link, state: &AppState) -> Result<()> {
        let ver_key = self.key(&["keys", "v"]);
        let exists: bool = l.conn.exists(&ver_key).await?;
        if exists {
            return Ok(());
        }
        let (keys, revoked) = state.keys.snapshot();
        let mut pipe = redis::pipe();
        for k in keys {
            pipe.hset(self.key(&["keys"]), &k.sha256, serde_json::to_string(&k)?)
                .ignore();
        }
        for r in revoked {
            pipe.sadd(self.key(&["revoked"]), r).ignore();
        }
        pipe.incr(&ver_key, 1).ignore();
        pipe.query_async::<()>(&mut l.conn).await?;
        Ok(())
    }

    async fn sync_keys(
        &self,
        l: &mut Link,
        state: &AppState,
        seen: &mut Option<i64>,
    ) -> Result<()> {
        let ops = state.keys.drain_ops();
        let ver_key = self.key(&["keys", "v"]);
        if !ops.is_empty() {
            let mut pipe = redis::pipe();
            for op in &ops {
                match op {
                    KeyOp::Put(k) => {
                        pipe.hset(self.key(&["keys"]), &k.sha256, serde_json::to_string(k)?)
                            .ignore();
                    }
                    KeyOp::Del(h) => {
                        pipe.hdel(self.key(&["keys"]), h).ignore();
                    }
                    KeyOp::Revoke(id) => {
                        pipe.sadd(self.key(&["revoked"]), id).ignore();
                    }
                }
            }
            pipe.incr(&ver_key, 1).ignore();
            if let Err(e) = pipe.query_async::<()>(&mut l.conn).await {
                // Put them back in order for the next attempt.
                let mut again = ops;
                again.extend(state.keys.drain_ops());
                for op in again {
                    state.keys.requeue(op);
                }
                return Err(e.into());
            }
        }
        let v: Option<i64> = l.conn.get(&ver_key).await?;
        if v.is_some() && v != *seen {
            let (raw, revoked): (std::collections::HashMap<String, String>, Vec<String>) =
                redis::pipe()
                    .hgetall(self.key(&["keys"]))
                    .smembers(self.key(&["revoked"]))
                    .query_async(&mut l.conn)
                    .await?;
            let keys: Vec<DynamicKey> = raw
                .values()
                .filter_map(|s| serde_json::from_str(s).ok())
                .collect();
            state.keys.replace(keys, revoked);
            *seen = v;
        }
        Ok(())
    }
}
