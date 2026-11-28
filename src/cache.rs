//! Exact-match response cache. Keys hash the scope (tenant, app or global), the alias, the
//! client API shape and the canonical request body, so a hit returns exactly the bytes the
//! client would have received, streamed or not.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use bytes::Bytes;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::auth::Principal;
use crate::config::{CacheScope, CacheStore, ModelCache};

pub type Key = [u8; 32];

#[derive(Debug)]
pub struct Entry {
    pub body: Bytes,
    pub stream: bool,
    pub target: Arc<str>,
    expires: Instant,
}

impl Entry {
    pub fn new(body: Bytes, stream: bool, target: &str, ttl: Duration) -> Self {
        Self {
            body,
            stream,
            target: Arc::from(target),
            expires: Instant::now() + ttl,
        }
    }
}

pub struct ResponseCache {
    inner: moka::sync::Cache<Key, Arc<Entry>>,
    max_entry: usize,
}

/// What the client asked of the cache for this request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Read and write (default).
    Use,
    /// Skip the lookup but store the fresh response.
    Refresh,
    /// Neither read nor write.
    Bypass,
}

impl Mode {
    /// `x-kaproxy-cache: bypass | refresh`, or `cache-control: no-store | no-cache`.
    pub fn from_headers(h: &HeaderMap) -> Mode {
        let get = |n: &str| h.get(n).and_then(|v| v.to_str().ok()).unwrap_or("");
        match get("x-kaproxy-cache") {
            "bypass" | "off" => return Mode::Bypass,
            "refresh" => return Mode::Refresh,
            _ => {}
        }
        let cc = get("cache-control");
        if cc.contains("no-store") {
            Mode::Bypass
        } else if cc.contains("no-cache") {
            Mode::Refresh
        } else {
            Mode::Use
        }
    }
}

impl ResponseCache {
    pub fn new(cfg: &CacheStore) -> Self {
        Self {
            inner: moka::sync::Cache::builder()
                .max_capacity(cfg.max_bytes)
                .weigher(|_, e: &Arc<Entry>| (e.body.len() + 128).min(u32::MAX as usize) as u32)
                .build(),
            max_entry: cfg.max_entry_bytes as usize,
        }
    }

    pub fn max_entry(&self) -> usize {
        self.max_entry
    }

    /// Who an entry is shared between, as bytes for hashing.
    pub fn scope_id<'a>(cfg: &ModelCache, p: &'a Principal) -> &'a [u8] {
        match cfg.scope {
            CacheScope::Global => b"*",
            CacheScope::Tenant => p.tenant.as_bytes(),
            CacheScope::App => p.app_key.as_bytes(),
        }
    }

    pub fn key(cfg: &ModelCache, p: &Principal, alias: &str, shape: &str, body: &Value) -> Key {
        let mut h = Sha256::new();
        h.update(Self::scope_id(cfg, p));
        for part in [alias.as_bytes(), shape.as_bytes()] {
            h.update([0]);
            h.update(part);
        }
        h.update([0]);
        // serde_json maps are ordered, so this serialisation is canonical for equal JSON.
        h.update(serde_json::to_vec(body).unwrap_or_default());
        h.finalize().into()
    }

    pub fn get(&self, k: &Key) -> Option<Arc<Entry>> {
        let e = self.inner.get(k)?;
        if e.expires <= Instant::now() {
            self.inner.invalidate(k);
            return None;
        }
        Some(e)
    }

    pub fn put(&self, k: Key, body: Bytes, stream: bool, target: &str, ttl: Duration) {
        if body.len() > self.max_entry {
            return;
        }
        self.inner
            .insert(k, Arc::new(Entry::new(body, stream, target, ttl)));
    }

    pub fn insert(&self, k: Key, e: Arc<Entry>) {
        if e.body.len() <= self.max_entry {
            self.inner.insert(k, e);
        }
    }

    pub fn clear(&self) {
        self.inner.invalidate_all();
    }

    pub fn stats(&self) -> (u64, u64) {
        self.inner.run_pending_tasks();
        (self.inner.entry_count(), self.inner.weighted_size())
    }
}

/// Where a response should be stored once it completes.
pub struct Sink {
    pub cache: Arc<ResponseCache>,
    pub key: Key,
    pub ttl: Duration,
    /// Also index it for semantic lookups.
    pub semantic: Option<crate::semantic::Pending>,
}

impl Sink {
    /// Store a complete response. Returns false if it is too large to cache.
    pub fn store(self, body: Bytes, stream: bool, target: &str) -> bool {
        if body.len() > self.cache.max_entry {
            return false;
        }
        if let Some(p) = self.semantic {
            let sem = p.sem.clone();
            sem.commit(p, self.key, self.ttl, &body, stream, target);
        }
        self.cache.put(self.key, body, stream, target, self.ttl);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_and_expiry() {
        let mut h = HeaderMap::new();
        assert_eq!(Mode::from_headers(&h), Mode::Use);
        h.insert("cache-control", "no-cache".parse().unwrap());
        assert_eq!(Mode::from_headers(&h), Mode::Refresh);
        h.insert("x-kaproxy-cache", "bypass".parse().unwrap());
        assert_eq!(Mode::from_headers(&h), Mode::Bypass);

        let c = ResponseCache::new(&CacheStore {
            max_bytes: 1 << 20,
            max_entry_bytes: 10,
            ..Default::default()
        });
        c.put(
            [1; 32],
            Bytes::from_static(b"0123456789x"),
            false,
            "t",
            Duration::from_secs(9),
        );
        assert!(c.get(&[1; 32]).is_none(), "over max_entry_bytes");
        c.put(
            [2; 32],
            Bytes::from_static(b"ok"),
            false,
            "t",
            Duration::from_millis(1),
        );
        std::thread::sleep(Duration::from_millis(5));
        assert!(c.get(&[2; 32]).is_none(), "expired");
        c.put(
            [3; 32],
            Bytes::from_static(b"ok"),
            true,
            "t",
            Duration::from_secs(9),
        );
        assert!(c.get(&[3; 32]).unwrap().stream);
    }
}
