//! Semantic response cache: on an exact-cache miss, embed the prompt and answer from the
//! cached response whose prompt embedding is closest, if it is similar enough.
//!
//! Requests are first split into the text to embed and a *partition*: a hash of everything
//! else (scope, alias, API shape, system prompt, earlier turns, tools, sampling parameters,
//! `stream`). Only entries in the same partition are compared, so a semantic hit can differ
//! from the cached request in its wording only.
//!
//! The index is in-process: one flat array of unit vectors per partition, searched with an
//! exact dot-product scan. Entries point at exact-cache keys, so the response bytes live in
//! the exact cache. With `cache.semantic.redis`, every new entry is also written to Redis
//! (body under its own key, vector on a shared stream) and every instance tails that stream
//! into its own index; a hit on another instance's entry fetches the body once.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use dashmap::DashMap;
use metrics::counter;
use parking_lot::{Mutex, RwLock};
use redis::aio::ConnectionManager;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::cache::{Entry, Key, ResponseCache};
use crate::config::{ClusterConfig, EmbedInput, SemanticRedis, SemanticStore};
use crate::ir::Family;

/// Hash of everything in a request except the embedded text.
pub type Part = [u8; 32];

/// Per-item bookkeeping charged against `max_bytes` on top of the vector itself.
const ITEM_OVERHEAD: usize = 64;

// ---------------------------------------------------------------------------------------
// Request splitting

/// Split a chat request into the text to embed and its partition. `None` when the request
/// is not eligible: the embedded part holds anything but text, the last message is not from
/// the user (`last_user`), or the text is empty or longer than `max_bytes`.
pub fn split(
    scope: &[u8],
    embed: EmbedInput,
    alias: &str,
    family: Family,
    body: &Value,
    max_bytes: usize,
) -> Option<(String, Part)> {
    let field = match family {
        Family::Gemini => "contents",
        _ => "messages",
    };
    let msgs = body.get(field)?.as_array()?;
    let mut rest = body.clone();
    let text = match embed {
        EmbedInput::LastUser => {
            let last = msgs.last()?;
            if role(family, last) != "user" {
                return None;
            }
            let t = text_of(family, last)?;
            let slot = &mut rest[field][msgs.len() - 1];
            slot[content_field(family)] = Value::Null;
            t
        }
        EmbedInput::Messages => {
            let mut t = String::new();
            for m in msgs {
                t.push_str(role(family, m));
                t.push_str(": ");
                t.push_str(&text_of(family, m)?);
                t.push('\n');
            }
            rest.as_object_mut()?.remove(field);
            t
        }
    };
    if text.trim().is_empty() || text.len() > max_bytes {
        return None;
    }
    let mut h = Sha256::new();
    h.update(b"semantic\0");
    h.update(scope);
    for part in [alias.as_bytes(), family.as_str().as_bytes()] {
        h.update([0]);
        h.update(part);
    }
    h.update([0]);
    h.update(serde_json::to_vec(&rest).unwrap_or_default());
    h.update([0, embed as u8]);
    Some((text, h.finalize().into()))
}

fn content_field(f: Family) -> &'static str {
    match f {
        Family::Gemini => "parts",
        _ => "content",
    }
}

fn role(f: Family, m: &Value) -> &str {
    m.get("role")
        .and_then(Value::as_str)
        .unwrap_or(if f == Family::Gemini { "user" } else { "" })
}

/// The text of one message, or `None` if it carries anything else (images, tool calls...).
fn text_of(f: Family, m: &Value) -> Option<String> {
    if f != Family::Gemini && m.get("tool_calls").is_some() {
        return None;
    }
    match m.get(content_field(f))? {
        Value::String(s) if f != Family::Gemini => Some(s.clone()),
        Value::Array(parts) => {
            let mut out = String::new();
            for (i, part) in parts.iter().enumerate() {
                let o = part.as_object()?;
                let text = o.get("text")?.as_str()?;
                let only_text = match f {
                    Family::Gemini => o.len() == 1,
                    _ => o.get("type").and_then(Value::as_str) == Some("text"),
                };
                if !only_text {
                    return None;
                }
                if i > 0 {
                    out.push('\n');
                }
                out.push_str(text);
            }
            Some(out)
        }
        _ => None,
    }
}

/// Scale to unit length in place; `false` for a zero or non-finite vector.
pub fn normalize(v: &mut [f32]) -> bool {
    let n = dot(v, v).sqrt();
    if !n.is_finite() || n == 0.0 {
        return false;
    }
    v.iter_mut().for_each(|x| *x /= n);
    true
}

/// Dot product with 16 independent accumulators so it vectorises.
#[inline]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    const L: usize = 16;
    let mut acc = [0.0f32; L];
    let (ca, cb) = (a.chunks_exact(L), b.chunks_exact(L));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..L {
            acc[i] += x[i] * y[i];
        }
    }
    let mut s: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        s += x * y;
    }
    s
}

/// Symmetric int8 quantisation with one scale per vector: `x ~= q * scale`. For unit
/// vectors of embedding size the dot-product error is around 1e-3, far below any useful
/// threshold step, and the scan reads a quarter of the memory.
pub fn quantize(v: &[f32], out: &mut Vec<i8>) -> f32 {
    let max = v.iter().fold(0.0f32, |m, x| m.max(x.abs()));
    let scale = if max > 0.0 { max / 127.0 } else { 1.0 };
    out.extend(
        v.iter()
            .map(|x| (x / scale).round().clamp(-127.0, 127.0) as i8),
    );
    scale
}

/// Integer dot product, using AVX2 when the CPU has it.
#[inline]
pub fn idot(a: &[i8], b: &[i8]) -> i32 {
    #[cfg(target_arch = "x86_64")]
    {
        static AVX2: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| std::arch::is_x86_feature_detected!("avx2"));
        if *AVX2 {
            // SAFETY: the CPU supports AVX2 (checked above).
            return unsafe { idot_avx2(a, b) };
        }
    }
    idot_portable(a, b)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn idot_avx2(a: &[i8], b: &[i8]) -> i32 {
    idot_portable(a, b)
}

/// Vectorises to widening multiply-adds.
#[inline(always)]
fn idot_portable(a: &[i8], b: &[i8]) -> i32 {
    const L: usize = 32;
    let mut acc = [0i32; L];
    let (ca, cb) = (a.chunks_exact(L), b.chunks_exact(L));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..L {
            acc[i] += x[i] as i16 as i32 * y[i] as i16 as i32;
        }
    }
    let mut s: i32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        s += *x as i32 * *y as i32;
    }
    s
}

// ---------------------------------------------------------------------------------------
// In-process vector index

#[derive(Clone, Copy)]
struct Item {
    key: Key,
    expires: Instant,
    scale: f32,
}

struct Shard {
    dims: usize,
    /// `items.len() * dims` int8 components, row-major.
    vecs: Vec<i8>,
    items: Vec<Item>,
}

impl Shard {
    fn weight(&self) -> usize {
        self.dims + ITEM_OVERHEAD
    }

    fn pos(&self, k: &Key) -> Option<usize> {
        self.items.iter().position(|i| i.key == *k)
    }

    fn remove_at(&mut self, i: usize) {
        let d = self.dims;
        let last = self.items.len() - 1;
        if i != last {
            self.vecs.copy_within(last * d..(last + 1) * d, i * d);
        }
        self.vecs.truncate(last * d);
        self.items.swap_remove(i);
    }
}

pub struct Index {
    shards: DashMap<Part, Shard>,
    /// Insertion order, for evicting the oldest entries when over `max_bytes`. May hold
    /// entries that are already gone; those are skipped.
    order: Mutex<VecDeque<(Part, Key)>>,
    bytes: AtomicUsize,
    items: AtomicUsize,
    max_bytes: usize,
}

impl Index {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            shards: DashMap::new(),
            order: Mutex::new(VecDeque::new()),
            bytes: AtomicUsize::new(0),
            items: AtomicUsize::new(0),
            max_bytes: max_bytes as usize,
        }
    }

    /// Closest live entry in `part` with similarity at least `threshold`. `q` must be unit length.
    pub fn lookup(&self, part: &Part, q: &[f32], threshold: f32) -> Option<(Key, f32)> {
        let sh = self.shards.get(part)?;
        if sh.dims != q.len() {
            return None;
        }
        let now = Instant::now();
        let mut qq = Vec::with_capacity(q.len());
        let qs = quantize(q, &mut qq);
        let mut best: Option<(usize, f32)> = None;
        for (i, row) in sh.vecs.chunks_exact(sh.dims).enumerate() {
            let s = idot(row, &qq) as f32 * qs * sh.items[i].scale;
            if s >= threshold && best.is_none_or(|(_, b)| s > b) && sh.items[i].expires > now {
                best = Some((i, s));
            }
        }
        best.map(|(i, s)| (sh.items[i].key, s.min(1.0)))
    }

    /// Add or refresh an entry. `v` must be unit length.
    pub fn insert(&self, part: Part, key: Key, v: &[f32], expires: Instant) {
        let w = v.len() + ITEM_OVERHEAD;
        if w > self.max_bytes || v.is_empty() {
            return;
        }
        {
            let mut sh = self.shards.entry(part).or_insert_with(|| Shard {
                dims: v.len(),
                vecs: Vec::new(),
                items: Vec::new(),
            });
            let mut freed = 0;
            let mut dropped = 0;
            if sh.dims != v.len() {
                // The embedding model changed: older vectors are not comparable.
                freed = sh.items.len() * sh.weight();
                dropped = sh.items.len();
                sh.items.clear();
                sh.vecs.clear();
                sh.dims = v.len();
            }
            let now = Instant::now();
            let mut i = 0;
            while i < sh.items.len() {
                if sh.items[i].expires <= now {
                    sh.remove_at(i);
                    freed += w;
                    dropped += 1;
                } else {
                    i += 1;
                }
            }
            self.bytes.fetch_sub(freed, Ordering::Relaxed);
            self.items.fetch_sub(dropped, Ordering::Relaxed);
            let mut q = Vec::with_capacity(v.len());
            let scale = quantize(v, &mut q);
            if let Some(i) = sh.pos(&key) {
                let d = sh.dims;
                sh.vecs[i * d..(i + 1) * d].copy_from_slice(&q);
                sh.items[i].expires = expires;
                sh.items[i].scale = scale;
                return;
            }
            sh.vecs.extend_from_slice(&q);
            sh.items.push(Item {
                key,
                expires,
                scale,
            });
        }
        self.bytes.fetch_add(w, Ordering::Relaxed);
        self.items.fetch_add(1, Ordering::Relaxed);
        let mut order = self.order.lock();
        order.push_back((part, key));
        while self.bytes.load(Ordering::Relaxed) > self.max_bytes {
            let Some((p, k)) = order.pop_front() else {
                break;
            };
            self.remove(&p, &k);
        }
        if order.len() > 2 * self.items.load(Ordering::Relaxed) + 1024 {
            order.retain(|(p, k)| self.shards.get(p).is_some_and(|s| s.pos(k).is_some()));
        }
    }

    pub fn remove(&self, part: &Part, key: &Key) {
        let empty = {
            let Some(mut sh) = self.shards.get_mut(part) else {
                return;
            };
            let Some(i) = sh.pos(key) else {
                return;
            };
            sh.remove_at(i);
            self.bytes.fetch_sub(sh.weight(), Ordering::Relaxed);
            self.items.fetch_sub(1, Ordering::Relaxed);
            sh.items.is_empty()
        };
        if empty {
            self.shards.remove_if(part, |_, s| s.items.is_empty());
        }
    }

    pub fn clear(&self) {
        let mut order = self.order.lock();
        self.shards.clear();
        order.clear();
        self.bytes.store(0, Ordering::Relaxed);
        self.items.store(0, Ordering::Relaxed);
    }

    pub fn stats(&self) -> (usize, usize) {
        (
            self.items.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

// ---------------------------------------------------------------------------------------
// Semantic cache: index + optional Redis sharing

pub struct Semantic {
    pub index: Index,
    share: OnceLock<Arc<Share>>,
}

/// A computed embedding waiting for the response it should point at.
pub struct Pending {
    pub sem: Arc<Semantic>,
    pub part: Part,
    pub vec: Vec<f32>,
}

impl Semantic {
    pub fn new(cfg: &SemanticStore) -> Self {
        Self {
            index: Index::new(cfg.max_bytes),
            share: OnceLock::new(),
        }
    }

    /// Resolve an index hit to a response: from the local exact cache, else from Redis.
    /// A dangling entry (evicted or expired body) is dropped from the index.
    pub async fn resolve(
        &self,
        cache: &ResponseCache,
        part: &Part,
        key: &Key,
    ) -> Option<Arc<Entry>> {
        if let Some(e) = cache.get(key) {
            return Some(e);
        }
        if let Some(sh) = self.share.get()
            && let Some(e) = sh.fetch(key).await
        {
            let e = Arc::new(e);
            cache.insert(*key, e.clone());
            return Some(e);
        }
        self.index.remove(part, key);
        None
    }

    /// Index a freshly stored response (and publish it when sharing through Redis).
    pub fn commit(
        &self,
        p: Pending,
        key: Key,
        ttl: Duration,
        body: &Bytes,
        stream: bool,
        target: &str,
    ) {
        self.index.insert(p.part, key, &p.vec, Instant::now() + ttl);
        if let Some(sh) = self.share.get() {
            sh.publish(p.part, key, p.vec, ttl, body.clone(), stream, target);
        }
    }

    pub fn clear(&self) {
        self.index.clear();
    }

    pub fn status(&self) -> Value {
        let (entries, bytes) = self.index.stats();
        serde_json::json!({
            "entries": entries,
            "bytes": bytes,
            "redis": self.share.get().map(|s| serde_json::json!({
                "connected": s.connected.load(Ordering::Relaxed),
                "received": s.received.load(Ordering::Relaxed),
                "errors": s.errors.load(Ordering::Relaxed),
            })),
        })
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Redis sharing. The request path never waits on Redis except to fetch the body of a hit
/// that another instance stored (one GET, bounded by `FETCH_TIMEOUT`).
pub struct Share {
    url: String,
    body_prefix: String,
    log: String,
    max_log: u64,
    id: String,
    conn: RwLock<Option<ConnectionManager>>,
    connected: AtomicBool,
    received: AtomicU64,
    errors: AtomicU64,
}

const FETCH_TIMEOUT: Duration = Duration::from_millis(250);

impl Share {
    pub fn new(cfg: &SemanticRedis, cluster: Option<&ClusterConfig>) -> Result<Self> {
        let url = cfg.url(cluster)?;
        redis::Client::open(url.as_str()).context("cache.semantic.redis url")?;
        let prefix = cfg.prefix(cluster);
        Ok(Self {
            url,
            body_prefix: format!("{prefix}:sem:b:"),
            log: format!("{prefix}:sem:log"),
            max_log: cfg.max_log_entries.max(1),
            id: uuid::Uuid::new_v4().simple().to_string(),
            conn: RwLock::new(None),
            connected: AtomicBool::new(false),
            received: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        })
    }

    /// Attach to the gateway and start tailing the shared log. Runs until the process exits.
    pub fn spawn(self, sem: &Arc<Semantic>) -> tokio::task::JoinHandle<()> {
        let me = Arc::new(self);
        let _ = sem.share.set(me.clone());
        tokio::spawn(me.run(sem.clone()))
    }

    fn body_key(&self, k: &Key) -> String {
        format!("{}{}", self.body_prefix, hex::encode(k))
    }

    #[allow(clippy::too_many_arguments)]
    fn publish(
        &self,
        part: Part,
        key: Key,
        vec: Vec<f32>,
        ttl: Duration,
        body: Bytes,
        stream: bool,
        target: &str,
    ) {
        let Some(mut c) = self.conn.read().clone() else {
            return;
        };
        let exp = now_ms() + ttl.as_millis() as u64;
        let mut enc = Vec::with_capacity(11 + target.len() + body.len());
        enc.extend_from_slice(&exp.to_le_bytes());
        enc.push(stream as u8);
        let t = &target.as_bytes()[..target.len().min(u16::MAX as usize)];
        enc.extend_from_slice(&(t.len() as u16).to_le_bytes());
        enc.extend_from_slice(t);
        enc.extend_from_slice(&body);
        let v: Vec<u8> = vec.iter().flat_map(|x| x.to_le_bytes()).collect();
        let mut pipe = redis::pipe();
        pipe.cmd("SET")
            .arg(self.body_key(&key))
            .arg(enc)
            .arg("PX")
            .arg(ttl.as_millis().max(1) as u64)
            .ignore()
            .cmd("XADD")
            .arg(&self.log)
            .arg("MAXLEN")
            .arg("~")
            .arg(self.max_log)
            .arg("*")
            .arg("i")
            .arg(&self.id)
            .arg("p")
            .arg(&part[..])
            .arg("k")
            .arg(&key[..])
            .arg("v")
            .arg(v)
            .arg("e")
            .arg(exp)
            .ignore();
        tokio::spawn(async move {
            if let Err(e) = pipe.query_async::<()>(&mut c).await {
                counter!("kaproxy_semantic_redis_errors_total").increment(1);
                tracing::debug!(error = %e, "semantic cache: publish failed");
            }
        });
    }

    async fn fetch(&self, k: &Key) -> Option<Entry> {
        let mut c = self.conn.read().clone()?;
        let got: Option<Vec<u8>> = match tokio::time::timeout(
            FETCH_TIMEOUT,
            redis::cmd("GET").arg(self.body_key(k)).query_async(&mut c),
        )
        .await
        {
            Ok(Ok(v)) => v,
            _ => {
                self.errors.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        let b = got?;
        if b.len() < 11 {
            return None;
        }
        let exp = u64::from_le_bytes(b[..8].try_into().ok()?);
        let stream = b[8] == 1;
        let tl = u16::from_le_bytes([b[9], b[10]]) as usize;
        let target = std::str::from_utf8(b.get(11..11 + tl)?).ok()?;
        let left = exp.checked_sub(now_ms()).filter(|l| *l > 0)?;
        let body = Bytes::copy_from_slice(&b[11 + tl..]);
        Some(Entry::new(
            body,
            stream,
            target,
            Duration::from_millis(left),
        ))
    }

    async fn connect(&self, block: Duration) -> Result<(ConnectionManager, ConnectionManager)> {
        let client = redis::Client::open(self.url.as_str())?;
        let cmd_cfg = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Duration::from_secs(2))
            .set_response_timeout(Duration::from_secs(2));
        // Tailing uses its own connection: a blocking XREAD would stall GETs queued behind it.
        let tail_cfg = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Duration::from_secs(2))
            .set_response_timeout(block + Duration::from_secs(2));
        let cmd = ConnectionManager::new_with_config(client.clone(), cmd_cfg).await?;
        let tail = ConnectionManager::new_with_config(client, tail_cfg).await?;
        Ok((cmd, tail))
    }

    async fn run(self: Arc<Self>, sem: Arc<Semantic>) {
        const BLOCK: Duration = Duration::from_secs(1);
        let mut tail: Option<ConnectionManager> = None;
        // Replay the whole log once, then follow it.
        let mut last_id = "0-0".to_string();
        let mut last_warn = Instant::now() - Duration::from_secs(60);
        loop {
            if tail.is_none() {
                match self.connect(BLOCK).await {
                    Ok((cmd, t)) => {
                        *self.conn.write() = Some(cmd);
                        tail = Some(t);
                        self.connected.store(true, Ordering::Relaxed);
                        tracing::info!("semantic cache: connected to redis");
                    }
                    Err(e) => {
                        self.failed(&mut last_warn, &e.to_string());
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                }
            }
            let c = tail.as_mut().unwrap();
            let r: redis::RedisResult<Option<redis::streams::StreamReadReply>> =
                redis::cmd("XREAD")
                    .arg("COUNT")
                    .arg(1024)
                    .arg("BLOCK")
                    .arg(BLOCK.as_millis() as u64)
                    .arg("STREAMS")
                    .arg(&self.log)
                    .arg(&last_id)
                    .query_async(c)
                    .await;
            match r {
                Ok(Some(reply)) => {
                    for sk in reply.keys {
                        for e in sk.ids {
                            self.apply(&sem, &e);
                            last_id = e.id;
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    self.connected.store(false, Ordering::Relaxed);
                    self.failed(&mut last_warn, &e.to_string());
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if !e.is_timeout() {
                        *self.conn.write() = None;
                        tail = None;
                    }
                }
            }
        }
    }

    fn apply(&self, sem: &Semantic, e: &redis::streams::StreamId) {
        let bytes = |f: &str| -> Option<Vec<u8>> {
            e.map.get(f).and_then(|v| redis::from_redis_value(v).ok())
        };
        if bytes("i").as_deref() == Some(self.id.as_bytes()) {
            return;
        }
        let (Some(p), Some(k), Some(v), Some(exp)) = (
            bytes("p").and_then(|b| Part::try_from(b.as_slice()).ok()),
            bytes("k").and_then(|b| Key::try_from(b.as_slice()).ok()),
            bytes("v"),
            bytes("e").and_then(|b| std::str::from_utf8(&b).ok()?.parse::<u64>().ok()),
        ) else {
            return;
        };
        let Some(left) = exp.checked_sub(now_ms()).filter(|l| *l > 0) else {
            return;
        };
        if v.len() % 4 != 0 {
            return;
        }
        let mut vec: Vec<f32> = v
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect();
        if !normalize(&mut vec) {
            return;
        }
        sem.index
            .insert(p, k, &vec, Instant::now() + Duration::from_millis(left));
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    fn failed(&self, last_warn: &mut Instant, e: &str) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        counter!("kaproxy_semantic_redis_errors_total").increment(1);
        if last_warn.elapsed() > Duration::from_secs(30) {
            *last_warn = Instant::now();
            tracing::warn!(error = %e, "semantic cache: redis unavailable; serving from the local index");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn unit(v: &[f32]) -> Vec<f32> {
        let mut v = v.to_vec();
        assert!(normalize(&mut v));
        v
    }

    #[test]
    fn split_separates_text_from_context() {
        let body = |q: &str, temp: f64| {
            json!({"model": "m", "temperature": temp, "messages": [
                {"role": "system", "content": "be brief"},
                {"role": "user", "content": [{"type": "text", "text": q}]}]})
        };
        let s = |b: &Value, e| split(b"t", e, "m", Family::Openai, b, 1000);
        let (t1, p1) = s(&body("hello there", 0.0), EmbedInput::LastUser).unwrap();
        let (t2, p2) = s(&body("hi there", 0.0), EmbedInput::LastUser).unwrap();
        let (_, p3) = s(&body("hi there", 0.5), EmbedInput::LastUser).unwrap();
        assert_eq!(t1, "hello there");
        assert_eq!(t2, "hi there");
        assert_eq!(p1, p2, "only the text differs");
        assert_ne!(p1, p3, "sampling parameters partition");
        let (t, _) = s(&body("q", 0.0), EmbedInput::Messages).unwrap();
        assert_eq!(t, "system: be brief\nuser: q\n");

        // Not eligible: images, assistant last, too long.
        let img = json!({"model": "m", "messages": [{"role": "user", "content": [
            {"type": "image_url", "image_url": {"url": "x"}}]}]});
        assert!(s(&img, EmbedInput::LastUser).is_none());
        let asst = json!({"model": "m", "messages": [{"role": "assistant", "content": "x"}]});
        assert!(s(&asst, EmbedInput::LastUser).is_none());
        assert!(s(&body(&"x".repeat(2000), 0.0), EmbedInput::LastUser).is_none());

        let g = json!({"contents": [{"role": "user", "parts": [{"text": "a"}, {"text": "b"}]}]});
        let (t, _) = split(b"*", EmbedInput::LastUser, "m", Family::Gemini, &g, 99).unwrap();
        assert_eq!(t, "a\nb");
    }

    #[test]
    fn index_finds_nearest_above_threshold_and_evicts() {
        let idx = Index::new(((3 + ITEM_OVERHEAD) * 3) as u64);
        let far = Instant::now() + Duration::from_secs(60);
        let part = [7; 32];
        idx.insert(part, [1; 32], &unit(&[1.0, 0.0, 0.0]), far);
        idx.insert(part, [2; 32], &unit(&[0.0, 1.0, 0.0]), far);
        let (k, s) = idx.lookup(&part, &unit(&[0.9, 0.1, 0.0]), 0.9).unwrap();
        assert_eq!(k, [1; 32]);
        assert!(s > 0.99);
        assert!(idx.lookup(&part, &unit(&[0.6, 0.6, 0.5]), 0.9).is_none());
        assert!(
            idx.lookup(&[8; 32], &unit(&[1.0, 0.0, 0.0]), 0.5).is_none(),
            "other partition"
        );
        assert!(idx.lookup(&part, &[1.0, 0.0], 0.5).is_none(), "other dims");

        // Re-inserting a key refreshes it in place; a fourth entry evicts the oldest.
        idx.insert(part, [2; 32], &unit(&[0.0, 1.0, 0.0]), far);
        assert_eq!(idx.stats().0, 2);
        idx.insert(part, [3; 32], &unit(&[0.0, 0.0, 1.0]), far);
        idx.insert(part, [4; 32], &unit(&[1.0, 1.0, 0.0]), far);
        assert_eq!(idx.stats().0, 3);
        assert!(
            idx.lookup(&part, &unit(&[1.0, 0.0, 0.0]), 0.99).is_none(),
            "oldest evicted"
        );

        // Expired entries are skipped and removed on the next insert.
        idx.insert([9; 32], [5; 32], &unit(&[1.0, 0.0, 0.0]), Instant::now());
        assert!(idx.lookup(&[9; 32], &unit(&[1.0, 0.0, 0.0]), 0.5).is_none());
        idx.remove(&part, &[3; 32]);
        idx.remove(&part, &[4; 32]);
        idx.remove(&part, &[2; 32]);
        assert!(idx.shards.get(&part).is_none(), "empty shard dropped");
    }

    #[test]
    fn dot_matches_naive() {
        let a: Vec<f32> = (0..1539).map(|i| (i as f32 * 0.37).sin()).collect();
        let b: Vec<f32> = (0..1539).map(|i| (i as f32 * 0.11).cos()).collect();
        let naive: f32 = a.iter().zip(&b).map(|(x, y)| x * y).sum();
        assert!((dot(&a, &b) - naive).abs() < 1e-3);

        // Quantised similarity of unit vectors stays within ~1e-3 of the exact value.
        let (ua, ub) = (unit(&a), unit(&b));
        let near: Vec<f32> = ua
            .iter()
            .enumerate()
            .map(|(i, x)| x + 0.003 * ((i as f32).sin()))
            .collect();
        let un = unit(&near);
        for (x, y) in [(&ua, &ub), (&ua, &un), (&ua, &ua)] {
            let (mut qx, mut qy) = (Vec::new(), Vec::new());
            let (sx, sy) = (quantize(x, &mut qx), quantize(y, &mut qy));
            let approx = idot(&qx, &qy) as f32 * sx * sy;
            assert!(
                (approx - dot(x, y)).abs() < 2e-3,
                "{approx} vs {}",
                dot(x, y)
            );
        }
    }

    /// Scan cost of the flat index (ignored; run with --release --ignored --nocapture).
    #[test]
    #[ignore]
    fn lookup_scan_cost() {
        for (n, d) in [(1_000usize, 1536usize), (10_000, 1536), (10_000, 384)] {
            let idx = Index::new(u64::MAX);
            let far = Instant::now() + Duration::from_secs(600);
            let mut x = 1u32;
            let mut rnd = || {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                (x as f32 / u32::MAX as f32) - 0.5
            };
            for i in 0..n {
                let v: Vec<f32> = (0..d).map(|_| rnd()).collect();
                let mut k = [0u8; 32];
                k[..8].copy_from_slice(&(i as u64).to_le_bytes());
                idx.insert([0; 32], k, &unit(&v), far);
            }
            let q = unit(&(0..d).map(|_| rnd()).collect::<Vec<_>>());
            let t = Instant::now();
            let reps = 50;
            for _ in 0..reps {
                std::hint::black_box(idx.lookup(&[0; 32], &q, 0.95));
            }
            println!("{n} x {d}: {:?} per lookup", t.elapsed() / reps);
        }
    }
}
