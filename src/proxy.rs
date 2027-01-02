use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::header::{
    ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HOST,
    HeaderName, HeaderValue, RETRY_AFTER, WWW_AUTHENTICATE,
};
use http::{Method, Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};
use tokio::task::JoinHandle;

use crate::adapters::{extract_adapter_request_info, is_adapter_endpoint};
use crate::config::{IrisFileConfig, ReloadFallbacks};
use crate::metrics::{
    HealthState, HttpClient, aggregate_json_metrics_with_healthy_count,
    aggregate_prometheus_metrics_with_healthy_count, fetch_backend_text,
    poll_backend_once_with_router, spawn_scrapers_for_router,
};
use crate::prefix::is_valid_response_id;
use crate::router::{
    AcquireMode, AcquireOutcome, ProxyBodyPrep, QueueError, ReloadSummary, RequestLease,
    RequestPriority, Router, prepare_adapter_json_request, prepare_proxy_request,
    rewrite_json_model_in_place,
};

pub const DEFAULT_MAX_BODY_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_SHUTDOWN_TIMEOUT_MS: u64 = 30_000;
pub const HEADER_ROUTER_BACKEND: &str = "x-iris-backend";
pub const HEADER_ROUTER_REASON: &str = "x-iris-reason";
pub const HEADER_PRIORITY: &str = "x-iris-priority";
pub const HEADER_REQUEST_ID: &str = "x-request-id";

/// Parse a single caller-supplied `x-iris-priority` header (`high` | `normal` | `low`).
/// Duplicate or unrecognized header values return `None` so routing falls back cleanly.
pub(crate) fn parse_priority_header(headers: &http::HeaderMap) -> Option<RequestPriority> {
    let mut iter = headers.get_all(HEADER_PRIORITY).iter();
    let val = iter.next()?;
    if iter.next().is_some() {
        return None;
    }
    val.to_str().ok().and_then(RequestPriority::parse_str)
}

const HOP_BY_HOP_HEADERS: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Configuration for the HTTP/1.1 + SSE reverse proxy layer.
#[derive(Clone)]
pub struct ProxyConfig {
    pub connect_timeout: Duration,
    pub max_body_bytes: usize,
    pub metrics_interval: Duration,
    pub shutdown_timeout: Duration,
    pub admin_token: Option<String>,
    pub config_path: Option<PathBuf>,
    pub reload_fallbacks: ReloadFallbacks,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("connect_timeout", &self.connect_timeout)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("metrics_interval", &self.metrics_interval)
            .field("shutdown_timeout", &self.shutdown_timeout)
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("config_path", &self.config_path)
            .field("reload_fallbacks", &self.reload_fallbacks)
            .finish()
    }
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            metrics_interval: Duration::from_millis(500),
            shutdown_timeout: Duration::from_millis(DEFAULT_SHUTDOWN_TIMEOUT_MS),
            admin_token: None,
            config_path: None,
            reload_fallbacks: ReloadFallbacks::default(),
        }
    }
}

/// Fail-closed startup guard for `--admin-listen`: non-loopback admin listeners require
/// an explicit bearer token (`IRIS_ADMIN_TOKEN` or `--admin-token-file`).
pub fn validate_admin_bind(addr: SocketAddr, has_token: bool) -> Result<(), String> {
    if !addr.ip().is_loopback() && !has_token {
        return Err(format!(
            "refusing to bind --admin-listen to non-loopback address '{addr}' without IRIS_ADMIN_TOKEN or --admin-token-file"
        ));
    }
    Ok(())
}

/// Fixed domain-separation key for constant-time keyed BLAKE3 token comparison.
const ADMIN_TOKEN_DOMAIN_KEY: [u8; 32] = *b"iris-admin-bearer-token-ct-eq-v1";

/// Constant-time byte-slice comparison via keyed 32-byte BLAKE3 digests (`blake3::Hash::eq`
/// uses constant-time comparison internally, hides secret length, and resists LLVM short-circuiting).
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    blake3::keyed_hash(&ADMIN_TOKEN_DOMAIN_KEY, a) == blake3::keyed_hash(&ADMIN_TOKEN_DOMAIN_KEY, b)
}

/// Shared proxy runtime state.
pub struct ProxyState {
    pub router: Arc<Router>,
    pub client: HttpClient,
    pub h2c_client: HttpClient,
    pub config: ProxyConfig,
    shutting_down: AtomicBool,
    reload_lock: AsyncMutex<()>,
    request_id_nonce: u32,
    request_seq: AtomicU64,
}

impl ProxyState {
    pub fn new(router: Arc<Router>, config: ProxyConfig) -> Arc<Self> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(config.connect_timeout));
        let client: HttpClient = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(90))
            .build(connector.clone());
        let h2c_client: HttpClient = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .http2_only(true)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(30)))
            .http2_keep_alive_timeout(Duration::from_secs(10))
            .http2_keep_alive_while_idle(true)
            .build(connector);
        let mut h = blake3::Hasher::new();
        h.update(b"iris-req-id-v1:");
        h.update(&std::process::id().to_le_bytes());
        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        h.update(&now_ns.to_le_bytes());
        static PROXY_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);
        let inst = PROXY_INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed);
        h.update(&inst.to_le_bytes());
        let rand_a = RandomState::new().hash_one(inst);
        let rand_b = RandomState::new().hash_one(now_ns);
        h.update(&rand_a.to_le_bytes());
        h.update(&rand_b.to_le_bytes());
        let digest = h.finalize();
        let b = digest.as_bytes();
        let request_id_nonce = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        Arc::new(Self {
            router,
            client,
            h2c_client,
            config,
            shutting_down: AtomicBool::new(false),
            reload_lock: AsyncMutex::new(()),
            request_id_nonce,
            request_seq: AtomicU64::new(1),
        })
    }

    /// Preserve a single valid caller-supplied `x-request-id` (1..=128 printable ASCII chars,
    /// no whitespace/control chars) or generate a compact collision-resistant `iris-*` ID.
    /// Ambiguous duplicate `x-request-id` headers are replaced with a fresh generated ID.
    pub fn resolve_request_id(&self, headers: &http::HeaderMap) -> String {
        let mut iter = headers.get_all(HEADER_REQUEST_ID).iter();
        if let Some(val) = iter.next()
            && iter.next().is_none()
            && let Ok(raw) = val.to_str()
        {
            let trimmed = raw.trim();
            if !trimmed.is_empty()
                && trimmed.len() <= 128
                && trimmed.bytes().all(|b| b.is_ascii_graphic())
            {
                return trimmed.to_owned();
            }
        }
        let seq = self.request_seq.fetch_add(1, Ordering::Relaxed);
        format!("iris-{:08x}-{seq:08x}", self.request_id_nonce)
    }

    #[inline]
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    /// Serialized live Tier-1 config reload from `config.config_path` without blocking
    /// Tokio worker threads or allowing overlapping reloads to apply out of order.
    pub async fn reload_config_from_disk(&self) -> Result<ReloadSummary, String> {
        let _guard = self.reload_lock.lock().await;
        let Some(path) = self.config.config_path.clone() else {
            return Err("live reload requires starting iris with --config <path>".to_owned());
        };
        let parsed = tokio::task::spawn_blocking(move || IrisFileConfig::load_from_path(&path))
            .await
            .map_err(|e| format!("config reload task failed: {e}"))??;
        let update = parsed.to_router_reload(&self.config.reload_fallbacks)?;
        self.router.reload(update)
    }

    /// Perform an immediate parallel poll of all backends (`/metrics` + `/v1/models`).
    pub async fn poll_all_once(&self, fetch_models: bool) {
        let timeout = self.config.connect_timeout.min(Duration::from_secs(3));
        let threshold = self.router.config().unhealthy_threshold;
        let mut handles = Vec::with_capacity(self.router.backends().len());
        for backend in self.router.backends() {
            let client = self.client.clone();
            let router = Arc::clone(&self.router);
            let backend = Arc::clone(backend);
            handles.push(tokio::spawn(async move {
                poll_backend_once_with_router(
                    &client,
                    &backend,
                    Some(&router),
                    fetch_models,
                    threshold,
                    timeout,
                )
                .await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }
}

/// Bounded per-line / JSON prefix buffer size for zero-copy `/v1/responses` ID sniffing.
const MAX_RESPONSE_SNIFF_BYTES: usize = 16 * 1024;
/// Total bytes scanned across SSE keepalive/event lines before abandoning sniffing.
const MAX_RESPONSE_SSE_SCAN_BYTES: usize = 64 * 1024;

#[derive(serde::Deserialize)]
struct ResponseIdOnly {
    id: Option<String>,
}

#[derive(serde::Deserialize)]
struct ResponseSseEnvelope {
    id: Option<String>,
    object: Option<String>,
    response: Option<ResponseIdOnly>,
}

/// Incremental, bounded zero-copy sniffer extracting `/v1/responses` IDs from upstream
/// JSON or SSE (`response.created` / `response.completed`) streams without adding TTFT latency.
struct ResponseIdSniffer {
    router: Arc<Router>,
    backend_idx: usize,
    is_sse: bool,
    buf: Vec<u8>,
    oversized_line: bool,
    total_scanned: usize,
    done: bool,
}

impl ResponseIdSniffer {
    fn new(router: Arc<Router>, backend_idx: usize, is_sse: bool) -> Self {
        Self {
            router,
            backend_idx,
            is_sse,
            buf: Vec::new(),
            oversized_line: false,
            total_scanned: 0,
            done: false,
        }
    }

    fn complete_with_id(&mut self, id: &str) -> bool {
        let trimmed = id.trim();
        if is_valid_response_id(trimmed) {
            self.router.record_response_pin(trimmed, self.backend_idx);
            self.finish_and_release();
            true
        } else {
            false
        }
    }

    fn finish_and_release(&mut self) {
        self.done = true;
        self.oversized_line = false;
        self.buf.clear();
        self.buf.shrink_to_fit();
    }

    fn feed(&mut self, chunk: &[u8]) {
        if self.done || chunk.is_empty() {
            return;
        }
        if self.is_sse {
            self.feed_sse(chunk);
        } else {
            self.feed_json(chunk);
        }
    }

    fn finish(&mut self) {
        if self.done || self.buf.is_empty() {
            return;
        }
        if self.is_sse {
            if let Some(id) = extract_response_id_from_sse_line(&self.buf) {
                let _ = self.complete_with_id(&id);
            }
        } else if let Some(id) = extract_top_level_json_string_field(&self.buf, "id") {
            let _ = self.complete_with_id(&id);
        }
        self.finish_and_release();
    }

    fn feed_json(&mut self, chunk: &[u8]) {
        let rem = MAX_RESPONSE_SNIFF_BYTES.saturating_sub(self.buf.len());
        if rem > 0 {
            self.buf.extend_from_slice(&chunk[..chunk.len().min(rem)]);
        }
        if let Some(id) = extract_top_level_json_string_field(&self.buf, "id") {
            let _ = self.complete_with_id(&id);
            self.finish_and_release();
            return;
        }
        if self.buf.len() >= MAX_RESPONSE_SNIFF_BYTES {
            self.finish_and_release();
        }
    }

    fn feed_sse(&mut self, chunk: &[u8]) {
        let rem_scan = MAX_RESPONSE_SSE_SCAN_BYTES.saturating_sub(self.total_scanned);
        if rem_scan == 0 {
            if !self.buf.is_empty()
                && let Some(id) = extract_response_id_from_sse_line(&self.buf)
            {
                let _ = self.complete_with_id(&id);
            }
            self.finish_and_release();
            return;
        }
        let slice = &chunk[..chunk.len().min(rem_scan)];
        self.total_scanned = self.total_scanned.saturating_add(slice.len());

        let mut pos = 0;
        while pos < slice.len() {
            if let Some(rel_nl) = slice[pos..].iter().position(|&b| b == b'\n') {
                let end = pos + rel_nl;
                let seg = &slice[pos..end];
                if self.oversized_line {
                    self.oversized_line = false;
                    self.buf.clear();
                } else if self.buf.is_empty() {
                    if let Some(id) = extract_response_id_from_sse_line(seg)
                        && self.complete_with_id(&id)
                    {
                        return;
                    }
                } else {
                    let rem_line = MAX_RESPONSE_SNIFF_BYTES.saturating_sub(self.buf.len());
                    if rem_line > 0 {
                        self.buf.extend_from_slice(&seg[..seg.len().min(rem_line)]);
                    }
                    let found = extract_response_id_from_sse_line(&self.buf);
                    self.buf.clear();
                    if let Some(id) = found
                        && self.complete_with_id(&id)
                    {
                        return;
                    }
                }
                pos = end + 1;
            } else {
                if !self.oversized_line {
                    let rem_line = MAX_RESPONSE_SNIFF_BYTES.saturating_sub(self.buf.len());
                    if rem_line > 0 {
                        let tail = &slice[pos..];
                        self.buf
                            .extend_from_slice(&tail[..tail.len().min(rem_line)]);
                    }
                    // Inspect buffered prefix as soon as a partial `data:` line hits 16 KiB
                    // so `>16 KiB` chunk-split `response.created` events still pin cleanly.
                    if self.buf.len() >= MAX_RESPONSE_SNIFF_BYTES {
                        if let Some(id) = extract_response_id_from_sse_line(&self.buf)
                            && self.complete_with_id(&id)
                        {
                            return;
                        }
                        self.oversized_line = true;
                        self.buf.clear();
                    }
                }
                break;
            }
        }
        if self.total_scanned >= MAX_RESPONSE_SSE_SCAN_BYTES {
            if !self.buf.is_empty()
                && let Some(id) = extract_response_id_from_sse_line(&self.buf)
            {
                let _ = self.complete_with_id(&id);
            }
            self.finish_and_release();
        }
    }
}

/// Extract a `/v1/responses` ID directly from raw SSE line bytes (`data: {...}`), tolerating
/// truncated `>16 KiB` lines and split trailing multi-byte UTF-8 sequences.
fn extract_response_id_from_sse_line(raw: &[u8]) -> Option<String> {
    let trimmed = raw.strip_suffix(b"\r").unwrap_or(raw);
    let rest = trimmed.strip_prefix(b"data:")?;
    let start = rest.iter().position(|b| !b.is_ascii_whitespace())?;
    let end = rest.iter().rposition(|b| !b.is_ascii_whitespace())?;
    let payload = &rest[start..=end];
    if payload.is_empty() || payload == b"[DONE]" {
        return None;
    }
    if let Ok(env) = serde_json::from_slice::<ResponseSseEnvelope>(payload) {
        if let Some(id) = env.response.and_then(|r| r.id) {
            return Some(id);
        }
        if env.object.as_deref() == Some("response")
            && let Some(id) = env.id
        {
            return Some(id);
        }
        return None;
    }
    // Truncated/oversized SSE JSON prefix fallback (operates on raw bytes; ignores trailing split UTF-8).
    if let Some(resp_obj) = extract_top_level_json_object_field_slice(payload, "response")
        && let Some(id) = extract_top_level_json_string_field(resp_obj, "id")
    {
        return Some(id);
    }
    if extract_top_level_json_string_field(payload, "object").as_deref() == Some("response") {
        return extract_top_level_json_string_field(payload, "id");
    }
    None
}

/// Locate a top-level JSON object field value (`"response": { ...`) in `data`, returning
/// the slice starting at `{` (works even when the enclosing JSON line is truncated).
fn extract_top_level_json_object_field_slice<'a>(
    data: &'a [u8],
    target_key: &str,
) -> Option<&'a [u8]> {
    let mut i = 0usize;
    while i < data.len() && data[i].is_ascii_whitespace() {
        i += 1;
    }
    if data.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;

    let mut depth = 1usize;
    let mut expecting_key = true;

    while i < data.len() {
        let b = data[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if depth == 1 && expecting_key {
            if b == b'}' || b != b'"' {
                return None;
            }
            let (key, next_i) = parse_json_string_at(data, i)?;
            i = next_i;
            while i < data.len() && data[i].is_ascii_whitespace() {
                i += 1;
            }
            if data.get(i) != Some(&b':') {
                return None;
            }
            i += 1;
            while i < data.len() && data[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= data.len() {
                return None;
            }
            if key == target_key && data[i] == b'{' {
                return Some(&data[i..]);
            }
            expecting_key = false;
            continue;
        }
        match b {
            b'"' => {
                let mut j = i + 1;
                let mut escaped = false;
                while j < data.len() {
                    let cb = data[j];
                    if escaped {
                        escaped = false;
                    } else if cb == b'\\' {
                        escaped = true;
                    } else if cb == b'"' {
                        break;
                    }
                    j += 1;
                }
                if j >= data.len() {
                    return None;
                }
                i = j + 1;
            }
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return None;
                }
                i += 1;
            }
            b',' if depth == 1 => {
                expecting_key = true;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }
    None
}

/// Parse a JSON string token starting at `data[start] == b'"'`, returning `(decoded, next_pos)`.
fn parse_json_string_at(data: &[u8], start: usize) -> Option<(String, usize)> {
    if data.get(start) != Some(&b'"') {
        return None;
    }
    let mut i = start + 1;
    let mut escaped = false;
    while i < data.len() {
        let b = data[i];
        if escaped {
            escaped = false;
        } else if b == b'\\' {
            escaped = true;
        } else if b == b'"' {
            let literal = std::str::from_utf8(&data[start..=i]).ok()?;
            let decoded = serde_json::from_str::<String>(literal).ok()?;
            return Some((decoded, i + 1));
        }
        i += 1;
    }
    None
}

/// Incremental, depth-aware extractor for a top-level JSON string field (`"id": "..."`)
/// that works on partial streaming prefixes without confusing nested object `"id"` fields.
fn extract_top_level_json_string_field(data: &[u8], target_key: &str) -> Option<String> {
    let mut i = 0usize;
    while i < data.len() && data[i].is_ascii_whitespace() {
        i += 1;
    }
    if data.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;

    let mut depth = 1usize;
    let mut expecting_key = true;

    while i < data.len() {
        let b = data[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }

        if depth == 1 && expecting_key {
            if b == b'}' {
                return None;
            }
            if b != b'"' {
                return None;
            }
            let (key, next_i) = parse_json_string_at(data, i)?;
            i = next_i;
            while i < data.len() && data[i].is_ascii_whitespace() {
                i += 1;
            }
            if data.get(i) != Some(&b':') {
                return None;
            }
            i += 1;
            while i < data.len() && data[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= data.len() {
                return None;
            }
            if key == target_key && data[i] == b'"' {
                let (val, _) = parse_json_string_at(data, i)?;
                return Some(val);
            }
            expecting_key = false;
            continue;
        }

        match b {
            b'"' => {
                let mut j = i + 1;
                let mut escaped = false;
                while j < data.len() {
                    let cb = data[j];
                    if escaped {
                        escaped = false;
                    } else if cb == b'\\' {
                        escaped = true;
                    } else if cb == b'"' {
                        break;
                    }
                    j += 1;
                }
                if j >= data.len() {
                    return None;
                }
                i = j + 1;
            }
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return None;
                }
                i += 1;
            }
            b',' if depth == 1 => {
                expecting_key = true;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }
    None
}

/// Extract `{id}` from `/v1/responses/{id}`, `/v1/responses/{id}/cancel`, or
/// `/v1/responses/{id}/input_items`. Returns `(response_id, is_exact_item_path)`.
fn parse_response_item_path(path: &str) -> Option<(&str, bool)> {
    let rest = path.strip_prefix("/v1/responses/")?;
    if rest.is_empty() {
        return None;
    }
    let (id, exact) = match rest.split_once('/') {
        None => (rest, true),
        Some((id, "cancel" | "input_items")) => (id, false),
        Some(_) => return None,
    };
    if is_valid_response_id(id) {
        Some((id, exact))
    } else {
        None
    }
}

/// Zero-copy streaming body wrapper that releases `inflight_prefill_tokens` on the
/// very first non-empty upstream frame (TTFT) and releases the RAII slot guard on EOF or drop.
pub struct TrackedBody {
    inner: Incoming,
    lease: Option<RequestLease>,
    sniffer: Option<Box<ResponseIdSniffer>>,
}

impl Body for TrackedBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref()
                    && !data.is_empty()
                {
                    if let Some(lease) = self.lease.as_ref() {
                        lease.mark_first_byte();
                    }
                    if let Some(sniffer) = self.sniffer.as_mut() {
                        sniffer.feed(data);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.sniffer = None;
                self.lease = None;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                if let Some(mut sniffer) = self.sniffer.take() {
                    sniffer.finish();
                }
                if let Some(lease) = self.lease.take() {
                    lease.mark_completed();
                    // Dropping `lease` here immediately frees `inflight_requests`.
                }
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Static-dispatch response body supporting zero-copy HTTP/1.1 + SSE streams,
/// HTTP/2 (`h2c`) gRPC streams (with trailers), and local JSON/text payloads.
pub enum ProxyBody {
    Full(Option<Bytes>),
    Stream(Box<TrackedBody>),
    Grpc(Box<crate::grpc::GrpcResponseBody>),
}

impl ProxyBody {
    fn from_bytes(bytes: Bytes) -> Self {
        if bytes.is_empty() {
            Self::Full(None)
        } else {
            Self::Full(Some(bytes))
        }
    }

    fn from_string(s: String) -> Self {
        Self::from_bytes(Bytes::from(s))
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut *self {
            ProxyBody::Full(opt) => match opt.take() {
                Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
                None => Poll::Ready(None),
            },
            ProxyBody::Stream(tracked) => Pin::new(&mut **tracked).poll_frame(cx),
            ProxyBody::Grpc(grpc) => Pin::new(&mut **grpc).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            ProxyBody::Full(opt) => opt.is_none(),
            ProxyBody::Stream(tracked) => tracked.is_end_stream(),
            ProxyBody::Grpc(grpc) => grpc.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            ProxyBody::Full(Some(b)) => SizeHint::with_exact(b.len() as u64),
            ProxyBody::Full(None) => SizeHint::with_exact(0),
            ProxyBody::Stream(tracked) => tracked.size_hint(),
            ProxyBody::Grpc(grpc) => grpc.size_hint(),
        }
    }
}

struct ConnGuard {
    active: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl ConnGuard {
    fn new(active: Arc<AtomicUsize>, drained: Arc<Notify>) -> Self {
        active.fetch_add(1, Ordering::AcqRel);
        Self { active, drained }
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.notify_waiters();
        }
    }
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn spawn_connection(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    state: Arc<ProxyState>,
    is_admin_listener: bool,
    mut shutdown_rx: watch::Receiver<bool>,
    guard: ConnGuard,
) {
    let _ = stream.set_nodelay(true);
    let io = TokioIo::new(stream);
    tokio::spawn(async move {
        let _guard = guard;
        let svc = service_fn(move |req| {
            let state = Arc::clone(&state);
            async move {
                Ok::<_, std::convert::Infallible>(
                    handle_request(state, req, peer, is_admin_listener).await,
                )
            }
        });
        let mut builder = AutoServerBuilder::new(TokioExecutor::new());
        builder.http1().keep_alive(true);
        builder
            .http2()
            .timer(TokioTimer::new())
            .adaptive_window(true)
            .keep_alive_interval(Some(Duration::from_secs(30)))
            .keep_alive_timeout(Duration::from_secs(15))
            .max_concurrent_streams(crate::grpc::HTTP2_MAX_CONCURRENT_STREAMS)
            .max_header_list_size(crate::grpc::HTTP2_MAX_HEADER_LIST_SIZE);
        let conn = builder.serve_connection(io, svc);
        tokio::pin!(conn);
        tokio::select! {
            _ = &mut conn => {}
            _ = wait_for_shutdown(&mut shutdown_rx) => {
                conn.as_mut().graceful_shutdown();
                let _ = conn.await;
            }
        }
    });
}

async fn wait_connections_drained(active: &AtomicUsize, drained: &Notify) {
    loop {
        let notified = drained.notified();
        tokio::pin!(notified);
        // Register in Tokio's waiter list BEFORE loading `active` so a concurrent
        // `notify_waiters()` from the last `ConnGuard::drop` can never be missed.
        notified.as_mut().enable();
        if active.load(Ordering::Acquire) == 0 {
            return;
        }
        notified.await;
    }
}

/// Run the `iris` HTTP/1.1 + HTTP/2 (`h2c`) + SSE server until `shutdown` resolves, then
/// gracefully drain active connections up to `state.config.shutdown_timeout`.
pub async fn serve(
    listener: TcpListener,
    state: Arc<ProxyState>,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    serve_with_admin(listener, None, state, shutdown, std::future::pending()).await
}

struct ScraperGuard(Vec<JoinHandle<()>>);

impl Drop for ScraperGuard {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

/// Run the `iris` HTTP/1.1 + HTTP/2 (`h2c`) + SSE server with an optional dedicated
/// `--admin-listen` listener, graceful connection draining on `shutdown`, and immediate exit
/// if `force_shutdown` resolves during the drain window.
pub async fn serve_with_admin(
    listener: TcpListener,
    admin_listener: Option<TcpListener>,
    state: Arc<ProxyState>,
    shutdown: impl Future<Output = ()>,
    force_shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    if let Some(ref admin) = admin_listener {
        let addr = admin.local_addr()?;
        validate_admin_bind(addr, state.config.admin_token.is_some())
            .map_err(|msg| std::io::Error::new(std::io::ErrorKind::PermissionDenied, msg))?;
    }

    let scrapers = ScraperGuard(spawn_scrapers_for_router(
        state.client.clone(),
        Arc::clone(&state.router),
        state.config.metrics_interval,
    ));

    let active_conns = Arc::new(AtomicUsize::new(0));
    let drained_notify = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::pin!(shutdown);
    loop {
        let admin_accept = async {
            match admin_listener.as_ref() {
                Some(l) => l.accept().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                };
                let guard = ConnGuard::new(Arc::clone(&active_conns), Arc::clone(&drained_notify));
                spawn_connection(stream, peer, Arc::clone(&state), false, shutdown_rx.clone(), guard);
            }
            accepted = admin_accept => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                };
                let guard = ConnGuard::new(Arc::clone(&active_conns), Arc::clone(&drained_notify));
                spawn_connection(stream, peer, Arc::clone(&state), true, shutdown_rx.clone(), guard);
            }
        }
    }

    // Stop accepting new connections immediately, release any queued backfill waiters with 503,
    // and signal active HTTP/1.1 + HTTP/2 connections to drain.
    drop(listener);
    drop(admin_listener);
    state.shutting_down.store(true, Ordering::Release);
    state.router.begin_shutdown();
    drop(scrapers);
    let _ = shutdown_tx.send(true);

    let remaining = active_conns.load(Ordering::Acquire);
    if remaining > 0 && !state.config.shutdown_timeout.is_zero() {
        tokio::pin!(force_shutdown);
        tokio::select! {
            _ = wait_connections_drained(&active_conns, &drained_notify) => {}
            _ = tokio::time::sleep(state.config.shutdown_timeout) => {}
            _ = &mut force_shutdown => {}
        }
    }

    Ok(())
}

async fn handle_request(
    state: Arc<ProxyState>,
    req: Request<Incoming>,
    peer: SocketAddr,
    is_admin_listener: bool,
) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let request_id = state.resolve_request_id(req.headers());

    if path == "/admin" || path.starts_with("/admin/") {
        let resp = handle_admin_request(state, &req, &method, &path, peer, is_admin_listener).await;
        return attach_request_id(resp, &request_id);
    }

    if path.starts_with(crate::grpc::GRPC_CONTINUATIONS_PREFIX) {
        if is_admin_listener {
            return attach_request_id(
                json_error(
                    StatusCode::NOT_FOUND,
                    "invalid_request_error",
                    &format!("Unknown admin endpoint: {method} {path}"),
                ),
                &request_id,
            );
        }
        return crate::grpc::handle_continuations_grpc(state, req, request_id).await;
    }

    let resp = match (&method, path.as_str()) {
        (&Method::GET, "/health") | (&Method::GET, "/healthz") => {
            let shutting_down = state.is_shutting_down();
            let healthy = state.router.healthy_count();
            let draining = state.router.draining_count();
            let total = state.router.backends().len();
            let ok = !shutting_down && healthy > 0;
            let status = if ok {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            json_response(
                status,
                serde_json::json!({
                    "status": if shutting_down { "shutting_down" } else if healthy > 0 { "ok" } else { "unhealthy" },
                    "healthy_backends": healthy,
                    "draining_backends": draining,
                    "total_backends": total,
                }),
            )
        }
        (&Method::GET, "/status") | (&Method::GET, "/proxy/status") => {
            json_response(StatusCode::OK, state.router.status_json())
        }
        (&Method::GET, "/metrics") => handle_metrics(state, &req).await,
        _ if is_admin_listener => json_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            &format!("Unknown admin endpoint: {method} {path}"),
        ),
        (&Method::GET, "/v1/models") => handle_models(state).await,
        (&Method::GET, "/v1/adapters") => handle_adapters(state).await,
        (&Method::POST, "/v1/chat/completions")
        | (&Method::POST, "/v1/completions")
        | (&Method::POST, "/v1/responses") => {
            return handle_routed_proxy(state, req, true, request_id).await;
        }
        _ if path.starts_with("/v1/") => {
            return handle_routed_proxy(state, req, false, request_id).await;
        }
        _ => json_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            &format!("Unknown endpoint: {method} {path}"),
        ),
    };
    attach_request_id(resp, &request_id)
}

fn extract_bearer_token(headers: &http::HeaderMap) -> Option<&str> {
    let mut iter = headers.get_all(AUTHORIZATION).iter();
    let first = iter.next()?;
    if iter.next().is_some() {
        return None;
    }
    let raw = first.to_str().ok()?;
    let mut parts = raw.split_ascii_whitespace();
    let scheme = parts.next()?;
    let token = parts.next()?;
    if !scheme.eq_ignore_ascii_case("bearer") || parts.next().is_some() {
        return None;
    }
    Some(token)
}

fn check_admin_auth(
    state: &ProxyState,
    req: &Request<Incoming>,
    peer: SocketAddr,
    is_admin_listener: bool,
) -> Option<Response<ProxyBody>> {
    match state.config.admin_token.as_deref() {
        Some(expected) => {
            if let Some(tok) = extract_bearer_token(req.headers())
                && constant_time_eq(tok.as_bytes(), expected.as_bytes())
            {
                return None;
            }
            let mut resp = json_error(
                StatusCode::UNAUTHORIZED,
                "authentication_error",
                "Missing or invalid admin bearer token",
            );
            resp.headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            Some(resp)
        }
        None => {
            if is_admin_listener && peer.ip().is_loopback() {
                None
            } else if is_admin_listener {
                Some(json_error(
                    StatusCode::FORBIDDEN,
                    "authentication_error",
                    "Admin endpoint requires loopback client or bearer token",
                ))
            } else {
                Some(json_error(
                    StatusCode::NOT_FOUND,
                    "invalid_request_error",
                    "Admin endpoints are disabled",
                ))
            }
        }
    }
}

async fn handle_admin_request(
    state: Arc<ProxyState>,
    req: &Request<Incoming>,
    method: &Method,
    path: &str,
    peer: SocketAddr,
    is_admin_listener: bool,
) -> Response<ProxyBody> {
    if let Some(resp) = check_admin_auth(&state, req, peer, is_admin_listener) {
        return resp;
    }

    if path == "/admin/backends" {
        if *method != Method::GET {
            return json_error(
                StatusCode::METHOD_NOT_ALLOWED,
                "invalid_request_error",
                "Use GET /admin/backends",
            );
        }
        return json_response(StatusCode::OK, state.router.backends_admin_json());
    }

    if path == "/admin/reload" {
        if *method != Method::POST {
            return json_error(
                StatusCode::METHOD_NOT_ALLOWED,
                "invalid_request_error",
                "Use POST /admin/reload",
            );
        }
        if state.config.config_path.is_none() {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "Live reload requires starting iris with --config <path>",
            );
        }
        return match state.reload_config_from_disk().await {
            Ok(summary) => json_response(
                StatusCode::OK,
                serde_json::to_value(summary).unwrap_or_else(|_| serde_json::json!({})),
            ),
            Err(err) => json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_request_error",
                &err,
            ),
        };
    }

    if let Some(rest) = path.strip_prefix("/admin/backends/")
        && let Some((backend_id, action)) = rest.split_once('/')
        && !backend_id.is_empty()
        && matches!(action, "drain" | "undrain")
    {
        if *method != Method::POST {
            return json_error(
                StatusCode::METHOD_NOT_ALLOWED,
                "invalid_request_error",
                &format!("Use POST {path}"),
            );
        }
        let clear_prefix = req.uri().query().is_some_and(|q| {
            q.split('&')
                .any(|p| matches!(p, "clear_prefix=true" | "clear_prefix=1"))
        });
        let draining = action == "drain";
        return match state
            .router
            .set_backend_draining(backend_id, draining, clear_prefix)
        {
            Ok(status) => json_response(
                StatusCode::OK,
                serde_json::to_value(status).unwrap_or_else(|_| serde_json::json!({})),
            ),
            Err(err) => json_error(StatusCode::NOT_FOUND, "invalid_request_error", &err),
        };
    }

    json_error(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        &format!("Unknown admin endpoint: {method} {path}"),
    )
}

fn select_metrics_backends(state: &ProxyState) -> Vec<Arc<crate::router::BackendNode>> {
    let healthy: Vec<Arc<crate::router::BackendNode>> = state
        .router
        .backends()
        .iter()
        .filter(|b| {
            b.telemetry.health() == HealthState::Healthy
                && (!b.is_draining() || b.inflight_requests() > 0)
        })
        .cloned()
        .collect();
    if !healthy.is_empty() {
        return healthy;
    }
    state
        .router
        .backends()
        .iter()
        .filter(|b| {
            b.telemetry.health() == HealthState::Sleeping
                && (!b.is_draining() || b.inflight_requests() > 0)
        })
        .cloned()
        .collect()
}

async fn handle_metrics(state: Arc<ProxyState>, req: &Request<Incoming>) -> Response<ProxyBody> {
    let query_json = req
        .uri()
        .query()
        .is_some_and(|q| q.split('&').any(|p| p == "format=json"));
    let accept_json = req.headers().get_all(ACCEPT).iter().any(|v| {
        v.to_str()
            .ok()
            .is_some_and(|s| s.to_ascii_lowercase().contains("application/json"))
    });
    let want_json = query_json || accept_json;

    let chosen = select_metrics_backends(&state);
    let timeout = Duration::from_secs(2);

    if want_json {
        let mut handles = Vec::with_capacity(chosen.len());
        for backend in chosen {
            let client = state.client.clone();
            let url = format!("{}/metrics?format=json", backend.url);
            handles.push(tokio::spawn(async move {
                fetch_backend_text(&client, &url, "application/json", timeout).await
            }));
        }

        let mut payloads = Vec::with_capacity(handles.len());
        for h in handles {
            if let Ok(Some(text)) = h.await
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(&text)
                && val.is_object()
            {
                payloads.push(val);
            }
        }

        if payloads.is_empty() {
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "No healthy backends returned valid JSON metrics",
            );
        }

        return json_response(
            StatusCode::OK,
            aggregate_json_metrics_with_healthy_count(&payloads, state.router.healthy_count()),
        );
    }

    let mut handles = Vec::with_capacity(chosen.len());
    for backend in chosen {
        let client = state.client.clone();
        let url = format!("{}/metrics", backend.url);
        handles.push(tokio::spawn(async move {
            let live = fetch_backend_text(
                &client,
                &url,
                "text/plain; version=0.0.4, */*;q=0.1",
                timeout,
            )
            .await
            .filter(|t| !t.trim().is_empty());
            let body = live.or_else(|| backend.telemetry.raw_prometheus());
            body.map(|text| (backend.id.clone(), text))
        }));
    }

    let mut owned_samples: Vec<(String, String)> = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(Some(pair)) = h.await {
            owned_samples.push(pair);
        }
    }

    let sample_refs: Vec<(&str, &str)> = owned_samples
        .iter()
        .map(|(id, text)| (id.as_str(), text.as_str()))
        .collect();
    let mut body =
        aggregate_prometheus_metrics_with_healthy_count(&sample_refs, state.router.healthy_count());
    body.push_str(&state.router.render_prometheus_metrics());

    Response::builder()
        .status(StatusCode::OK)
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )
        .body(ProxyBody::from_string(body))
        .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR))
}

async fn handle_models(state: Arc<ProxyState>) -> Response<ProxyBody> {
    // If no active (non-draining) backend has cached `/v1/models` yet, trigger a fresh poll first.
    let any_cached = state
        .router
        .backends()
        .iter()
        .any(|b| !b.is_draining() && b.telemetry.models_cache().raw_payload.is_some());
    if !any_cached {
        state.poll_all_once(true).await;
    }

    let mut chosen: Vec<&Arc<crate::router::BackendNode>> = state
        .router
        .backends()
        .iter()
        .filter(|b| b.telemetry.health() == HealthState::Healthy && !b.is_draining())
        .collect();
    if chosen.is_empty() {
        chosen = state
            .router
            .backends()
            .iter()
            .filter(|b| b.telemetry.health() == HealthState::Sleeping && !b.is_draining())
            .collect();
    }

    let mut order: Vec<String> = Vec::new();
    let mut merged: HashMap<String, serde_json::Value> = HashMap::new();
    let mut backends_by_model: HashMap<String, Vec<String>> = HashMap::new();

    for backend in &chosen {
        let cache = backend.telemetry.models_cache();
        let Some(payload) = cache.raw_payload else {
            continue;
        };
        let Some(items) = payload.get("data").and_then(|d| d.as_array()) else {
            continue;
        };
        for item in items {
            let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            let id_str = id.to_owned();
            if let Some(existing) = merged.get_mut(&id_str) {
                backends_by_model
                    .entry(id_str.clone())
                    .or_default()
                    .push(backend.id.clone());
                // Sum `flare.max_concurrency` across replicas serving the same model.
                let add_conc = item
                    .get("flare")
                    .and_then(|f| f.get("max_concurrency"))
                    .and_then(|v| v.as_u64());
                if let (Some(add_c), Some(existing_flare)) = (
                    add_conc,
                    existing.get_mut("flare").and_then(|f| f.as_object_mut()),
                ) && let Some(cur_c) = existing_flare
                    .get("max_concurrency")
                    .and_then(|v| v.as_u64())
                {
                    existing_flare.insert(
                        "max_concurrency".to_owned(),
                        serde_json::Value::from(cur_c.saturating_add(add_c)),
                    );
                }
            } else {
                order.push(id_str.clone());
                merged.insert(id_str.clone(), item.clone());
                backends_by_model.insert(id_str, vec![backend.id.clone()]);
            }
        }
    }

    if order.is_empty() {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "No healthy backends available with /v1/models",
        );
    }

    let router_cfg = state.router.config();
    let aliases = &router_cfg.aliases;
    let mut data = Vec::with_capacity(order.len() + aliases.len());
    for id in order {
        if let Some(mut entry) = merged.remove(&id) {
            if let Some(flare_obj) = entry.get_mut("flare").and_then(|f| f.as_object_mut())
                && let Some(b_list) = backends_by_model.remove(&id)
            {
                flare_obj.insert("backends".to_owned(), serde_json::json!(b_list));
            }
            data.push(entry);
        }
    }

    for alias in aliases {
        let mut base_entry: Option<serde_json::Value> = None;
        let mut matched_backends: Vec<String> = Vec::new();
        let mut total_max_conc: u64 = 0;
        let mut has_max_conc = false;

        for backend in &chosen {
            let cache = backend.telemetry.models_cache();
            let Some(payload) = cache.raw_payload else {
                continue;
            };
            let Some(items) = payload.get("data").and_then(|d| d.as_array()) else {
                continue;
            };
            let matched_item = if alias.is_wildcard() {
                items
                    .iter()
                    .find(|item| item.get("id").and_then(|v| v.as_str()).is_some())
            } else {
                alias.target_models.iter().find_map(|target| {
                    items
                        .iter()
                        .find(|item| item.get("id").and_then(|v| v.as_str()) == Some(target))
                })
            };
            if let Some(item) = matched_item {
                if base_entry.is_none() {
                    base_entry = Some(item.clone());
                }
                matched_backends.push(backend.id.clone());
                if let Some(mc) = item
                    .get("flare")
                    .and_then(|f| f.get("max_concurrency"))
                    .and_then(|v| v.as_u64())
                {
                    total_max_conc = total_max_conc.saturating_add(mc);
                    has_max_conc = true;
                }
            }
        }

        if let Some(mut aliased) = base_entry {
            if let Some(obj) = aliased.as_object_mut() {
                obj.insert(
                    "id".to_owned(),
                    serde_json::Value::String(alias.alias.clone()),
                );
                let alias_of = if alias.is_wildcard() {
                    serde_json::Value::String("*".to_owned())
                } else if alias.target_models.len() == 1 {
                    serde_json::Value::String(alias.target_model.clone())
                } else {
                    serde_json::json!(alias.target_models)
                };
                obj.insert("alias_of".to_owned(), alias_of);
                if !alias.core_parameters.is_empty() {
                    obj.insert(
                        "default_core_parameters".to_owned(),
                        serde_json::Value::Object(alias.core_parameters.clone()),
                    );
                }
                if let Some(prio) = alias.default_priority {
                    obj.insert(
                        "default_priority".to_owned(),
                        serde_json::Value::String(prio.as_str().to_owned()),
                    );
                }
                if let Some(flare_obj) = obj.get_mut("flare").and_then(|f| f.as_object_mut()) {
                    if has_max_conc {
                        flare_obj.insert(
                            "max_concurrency".to_owned(),
                            serde_json::Value::from(total_max_conc),
                        );
                    }
                    flare_obj.insert("backends".to_owned(), serde_json::json!(matched_backends));
                }
            }
            if let Some(pos) = data.iter().position(|item| {
                item.get("id").and_then(|v| v.as_str()) == Some(alias.alias.as_str())
            }) {
                data[pos] = aliased;
            } else {
                data.push(aliased);
            }
        }
    }

    json_response(
        StatusCode::OK,
        serde_json::json!({
            "object": "list",
            "data": data,
        }),
    )
}

async fn handle_adapters(state: Arc<ProxyState>) -> Response<ProxyBody> {
    let any_polled_or_supported = state.router.backends().iter().any(|b| {
        !b.is_draining()
            && (b.telemetry.last_scrape_unix_ms() > 0 || b.telemetry.adapters_cache().supported)
    });
    if !any_polled_or_supported {
        state.poll_all_once(true).await;
    }

    let mut chosen: Vec<&Arc<crate::router::BackendNode>> = state
        .router
        .backends()
        .iter()
        .filter(|b| b.telemetry.health() == HealthState::Healthy && !b.is_draining())
        .collect();
    if chosen.is_empty() {
        chosen = state
            .router
            .backends()
            .iter()
            .filter(|b| b.telemetry.health() == HealthState::Sleeping && !b.is_draining())
            .collect();
    }
    if chosen.is_empty() {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "No healthy backends available for /v1/adapters",
        );
    }

    let mut merged: HashMap<String, serde_json::Value> = HashMap::new();
    let mut backends_by_core: HashMap<String, Vec<String>> = HashMap::new();
    let mut active_cohort_map: HashMap<String, serde_json::Value> = HashMap::new();
    let mut active_by_backend = serde_json::Map::new();

    for backend in &chosen {
        let cache = backend.telemetry.adapters_cache();
        if !cache.supported {
            continue;
        }
        active_by_backend.insert(
            backend.id.clone(),
            serde_json::to_value(&cache.active_cohort_raw)
                .unwrap_or_else(|_| serde_json::Value::Array(Vec::new())),
        );
        for ac in &cache.active_cohort_raw {
            active_cohort_map
                .entry(ac.core_id.clone())
                .or_insert_with(|| serde_json::to_value(ac).unwrap_or(serde_json::Value::Null));
        }
        for desc in &cache.descriptors {
            backends_by_core
                .entry(desc.core_id.clone())
                .or_default()
                .push(backend.id.clone());
            if let Some(existing) = merged.get_mut(&desc.core_id) {
                if let Some(obj) = existing.as_object_mut() {
                    if desc.loaded {
                        obj.insert("loaded".to_owned(), serde_json::Value::Bool(true));
                    }
                    if desc.active {
                        obj.insert("active".to_owned(), serde_json::Value::Bool(true));
                        if obj
                            .get("active_scale")
                            .is_none_or(serde_json::Value::is_null)
                            && let Some(sc) = desc.active_scale
                        {
                            obj.insert("active_scale".to_owned(), serde_json::json!(sc));
                        }
                    }
                }
            } else if let Ok(val) = serde_json::to_value(desc) {
                merged.insert(desc.core_id.clone(), val);
            }
        }
    }

    let mut data: Vec<serde_json::Value> = merged
        .into_iter()
        .map(|(core_id, mut val)| {
            if let Some(obj) = val.as_object_mut()
                && let Some(b_list) = backends_by_core.remove(&core_id)
            {
                obj.insert("backends".to_owned(), serde_json::json!(b_list));
            }
            val
        })
        .collect();
    data.sort_by(|a, b| {
        let aid = a.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let bid = b.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let acore = a.get("core_id").and_then(|v| v.as_str()).unwrap_or("");
        let bcore = b.get("core_id").and_then(|v| v.as_str()).unwrap_or("");
        aid.cmp(bid).then_with(|| acore.cmp(bcore))
    });

    let mut active_cohort: Vec<(String, serde_json::Value)> =
        active_cohort_map.into_iter().collect();
    active_cohort.sort_by(|a, b| a.0.cmp(&b.0));
    let active_list: Vec<serde_json::Value> = active_cohort.into_iter().map(|(_, v)| v).collect();

    json_response(
        StatusCode::OK,
        serde_json::json!({
            "object": "list",
            "data": data,
            "active_cohort": active_list,
            "active_cohorts_by_backend": active_by_backend,
        }),
    )
}

async fn handle_routed_proxy(
    state: Arc<ProxyState>,
    req: Request<Incoming>,
    extract_prefix: bool,
    request_id: String,
) -> Response<ProxyBody> {
    let (parts, incoming_body) = req.into_parts();
    let max_bytes = state.config.max_body_bytes;

    let raw_body_bytes = match Limited::new(incoming_body, max_bytes).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return attach_request_id(
                json_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request_error",
                    &format!("Request body exceeds max_body_bytes ({max_bytes} bytes)"),
                ),
                &request_id,
            );
        }
    };

    let router_cfg = state.router.config();
    let path_str = parts.uri.path();
    let is_create_response = parts.method == Method::POST && path_str == "/v1/responses";
    let response_item_path = parse_response_item_path(path_str);
    let is_adapter_post = parts.method == Method::POST && is_adapter_endpoint(path_str);
    let (
        body_bytes,
        base_body_rewritten,
        mut deferred_alias,
        analysis,
        adapter_req_info,
        alias_default_priority,
    ) = if is_adapter_post && !raw_body_bytes.is_empty() {
        let req_ct = parts
            .headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok());
        let req_non_identity_enc = parts.headers.get_all(CONTENT_ENCODING).iter().any(|v| {
            v.to_str()
                .map(|enc| !enc.trim().eq_ignore_ascii_case("identity"))
                .unwrap_or(true)
        });
        let req_is_multipart = req_ct
            .and_then(|ct| ct.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("multipart/form-data"));
        if req_non_identity_enc {
            (raw_body_bytes, false, None, None, None, None)
        } else if req_is_multipart {
            let info = extract_adapter_request_info(path_str, req_ct, false, &raw_body_bytes);
            (raw_body_bytes, false, None, None, info, None)
        } else {
            let (prep, info) = prepare_adapter_json_request(&raw_body_bytes, &router_cfg.aliases);
            match prep {
                ProxyBodyPrep::Passthrough { analysis } => {
                    (raw_body_bytes, false, None, analysis, info, None)
                }
                ProxyBodyPrep::SingleTarget {
                    body,
                    analysis,
                    default_priority,
                } => (body, true, None, analysis, info, default_priority),
                ProxyBodyPrep::MultiTarget {
                    alias,
                    deferred_json,
                    analysis,
                } => (
                    raw_body_bytes,
                    true,
                    Some((alias.clone(), deferred_json)),
                    analysis,
                    info,
                    alias.default_priority,
                ),
            }
        }
    } else if parts.method == Method::POST && !raw_body_bytes.is_empty() {
        match prepare_proxy_request(&raw_body_bytes, &router_cfg.aliases, extract_prefix) {
            ProxyBodyPrep::Passthrough { analysis } => {
                (raw_body_bytes, false, None, analysis, None, None)
            }
            ProxyBodyPrep::SingleTarget {
                body,
                analysis,
                default_priority,
            } => (body, true, None, analysis, None, default_priority),
            ProxyBodyPrep::MultiTarget {
                alias,
                deferred_json,
                analysis,
            } => (
                raw_body_bytes,
                true,
                Some((alias.clone(), deferred_json)),
                analysis,
                None,
                alias.default_priority,
            ),
        }
    } else {
        (raw_body_bytes, false, None, None, None, None)
    };
    let priority = parse_priority_header(&parts.headers)
        .or(alias_default_priority)
        .unwrap_or(RequestPriority::Normal);
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let dynamic_hop = collect_connection_headers(&parts.headers);
    let max_attempts = state.router.backends().len();
    let mut exclude_mask = 0u64;

    for _ in 0..max_attempts {
        let mut lease = if let Some((resp_id, _)) = response_item_path {
            match state.router.acquire_for_response_id_with_priority(
                resp_id,
                priority,
                exclude_mask,
            ) {
                Some(l) => l,
                None => break,
            }
        } else if let Some(ref adapter_info) = adapter_req_info {
            if exclude_mask == 0 {
                match state
                    .router
                    .acquire_for_adapters_or_queue(adapter_info, priority, 0)
                    .await
                {
                    Ok(l) => l,
                    Err(err) => return queue_error_response(err, &request_id),
                }
            } else {
                match state.router.acquire_for_adapters_with_priority(
                    adapter_info,
                    priority,
                    AcquireMode::Immediate,
                    exclude_mask,
                ) {
                    AcquireOutcome::Admitted(l) => l,
                    AcquireOutcome::ShouldQueue | AcquireOutcome::NoHealthyBackends => break,
                }
            }
        } else if exclude_mask == 0 {
            match state
                .router
                .acquire_or_queue(analysis.clone(), priority, 0)
                .await
            {
                Ok(l) => l,
                Err(err) => return queue_error_response(err, &request_id),
            }
        } else {
            match state.router.acquire_with_priority(
                analysis.clone(),
                priority,
                AcquireMode::Immediate,
                exclude_mask,
            ) {
                AcquireOutcome::Admitted(l) => l,
                AcquireOutcome::ShouldQueue | AcquireOutcome::NoHealthyBackends => break,
            }
        };
        exclude_mask |= 1u64 << lease.backend_idx();

        let (attempt_body, body_rewritten) =
            if let Some((ref alias, ref mut base_json)) = deferred_alias {
                let model_ids = lease.backend().telemetry.models_cache().model_ids;
                let resolved = alias.resolve_backend_model(&model_ids).or_else(|| {
                    if alias.is_wildcard() {
                        None
                    } else {
                        Some(alias.target_model.clone())
                    }
                });
                let serialized = match resolved.as_deref() {
                    Some(target) => rewrite_json_model_in_place(base_json, target),
                    None => rewrite_json_model_in_place(base_json, &alias.alias),
                };
                match serialized {
                    Some(rewritten) => (rewritten, true),
                    None => (body_bytes.clone(), false),
                }
            } else {
                (body_bytes.clone(), base_body_rewritten)
            };

        let upstream_url = format!("{}{}", lease.backend().url, path_and_query);
        let mut up_builder = Request::builder()
            .method(parts.method.clone())
            .uri(&upstream_url);

        if let Some(hdrs) = up_builder.headers_mut() {
            for (k, v) in &parts.headers {
                if is_stripped_request_header(k, &dynamic_hop) || k.as_str() == HEADER_REQUEST_ID {
                    continue;
                }
                if body_rewritten && *k == CONTENT_LENGTH {
                    continue;
                }
                hdrs.append(k.clone(), v.clone());
            }
            if body_rewritten {
                hdrs.insert(CONTENT_LENGTH, HeaderValue::from(attempt_body.len()));
            }
            if let Ok(hv) = HeaderValue::from_str(&request_id) {
                hdrs.insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
            }
        }

        let up_req = match up_builder.body(Full::new(attempt_body)) {
            Ok(r) => r,
            Err(err) => {
                lease.rollback_optimistic_cohort();
                lease.mark_completed();
                return attach_request_id(
                    json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        &format!("Invalid upstream request: {err}"),
                    ),
                    &request_id,
                );
            }
        };

        // Note: connect timeout is enforced on HttpConnector; no read timeout on response
        // streaming so long prefills or reasoning generations never get cut off prematurely.
        match state.client.request(up_req).await {
            Ok(up_resp) => {
                let backend_id = lease.backend().id.clone();
                let reason_str = lease.reason().as_str();
                let priority_str = lease.priority().as_str();
                let (up_parts, up_body) = up_resp.into_parts();
                if !up_parts.status.is_success() {
                    lease.rollback_optimistic_cohort();
                }
                let resp_dynamic_hop = collect_connection_headers(&up_parts.headers);

                let mut resp_builder = Response::builder().status(up_parts.status);
                if let Some(hdrs) = resp_builder.headers_mut() {
                    for (k, v) in &up_parts.headers {
                        if is_stripped_response_header(k, &resp_dynamic_hop)
                            || k.as_str() == HEADER_REQUEST_ID
                            || k.as_str() == HEADER_PRIORITY
                        {
                            continue;
                        }
                        hdrs.append(k.clone(), v.clone());
                    }
                    if let Ok(hv) = HeaderValue::from_str(&backend_id) {
                        hdrs.insert(HeaderName::from_static(HEADER_ROUTER_BACKEND), hv);
                    }
                    hdrs.insert(
                        HeaderName::from_static(HEADER_ROUTER_REASON),
                        HeaderValue::from_static(reason_str),
                    );
                    hdrs.insert(
                        HeaderName::from_static(HEADER_PRIORITY),
                        HeaderValue::from_static(priority_str),
                    );
                    if let Ok(hv) = HeaderValue::from_str(&request_id) {
                        hdrs.insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
                    }
                }

                // Evict deleted `/v1/responses/{id}` pin once upstream confirms deletion.
                if parts.method == Method::DELETE
                    && up_parts.status.is_success()
                    && let Some((resp_id, true)) = response_item_path
                {
                    state.router.remove_response_pin(resp_id);
                }

                // For HEAD / 204 / 304 responses without body bytes, mark first byte now.
                if parts.method == Method::HEAD
                    || up_parts.status == StatusCode::NO_CONTENT
                    || up_parts.status == StatusCode::NOT_MODIFIED
                {
                    lease.mark_first_byte();
                }

                let has_non_identity_encoding =
                    up_parts.headers.get_all(CONTENT_ENCODING).iter().any(|v| {
                        v.to_str()
                            .map(|enc| !enc.trim().eq_ignore_ascii_case("identity"))
                            .unwrap_or(true)
                    });
                let sniffer = if is_create_response
                    && up_parts.status.is_success()
                    && !has_non_identity_encoding
                {
                    let is_sse = up_parts
                        .headers
                        .get(CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));
                    Some(Box::new(ResponseIdSniffer::new(
                        Arc::clone(&state.router),
                        lease.backend_idx(),
                        is_sse,
                    )))
                } else {
                    None
                };

                let tracked = TrackedBody {
                    inner: up_body,
                    lease: Some(lease),
                    sniffer,
                };
                return resp_builder
                    .body(ProxyBody::Stream(Box::new(tracked)))
                    .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR));
            }
            Err(_) => {
                // Connection / send failure before response headers: roll back any optimistic
                // adapter cohort, mark backend unhealthy immediately, and fail over cleanly.
                lease.rollback_optimistic_cohort();
                lease
                    .backend()
                    .errors_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                lease.backend().telemetry.mark_unhealthy_now();
                lease.mark_completed();
                drop(lease);
                continue;
            }
        }
    }

    attach_request_id(
        json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "No healthy backends available",
        ),
        &request_id,
    )
}

fn queue_error_response(err: QueueError, request_id: &str) -> Response<ProxyBody> {
    let mut resp = match err {
        QueueError::QueueFull => {
            let mut r = json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                "Iris backfill queue is full; retry shortly",
            );
            r.headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
            r
        }
        QueueError::TimedOut => json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "Timed out waiting in Iris backfill queue for an available backend slot",
        ),
        QueueError::ShuttingDown => json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "Iris is shutting down",
        ),
        QueueError::NoHealthyBackends => json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "No healthy backends available",
        ),
    };
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
    }
    resp
}

pub(crate) fn attach_request_id(
    mut resp: Response<ProxyBody>,
    request_id: &str,
) -> Response<ProxyBody> {
    if let Ok(hv) = HeaderValue::from_str(request_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
    }
    resp
}

pub(crate) fn collect_connection_headers(headers: &http::HeaderMap) -> HashSet<String> {
    let mut out = HashSet::new();
    for val in headers.get_all(CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',') {
                let t = token.trim().to_ascii_lowercase();
                if !t.is_empty() {
                    out.insert(t);
                }
            }
        }
    }
    out
}

fn is_hop_by_hop(name_lower: &str, dynamic_hop: &HashSet<String>) -> bool {
    HOP_BY_HOP_HEADERS.contains(&name_lower) || dynamic_hop.contains(name_lower)
}

fn is_stripped_request_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    let lower = name.as_str();
    // Strip browser Origin / Sec-Fetch-* headers so Helios v0.7.10+ LAN endpoints do not
    // reject proxied browser OpenAI clients with 403 Forbidden, and strip internal Iris headers.
    if *name == HOST
        || lower == "origin"
        || lower.starts_with("sec-fetch-")
        || lower == HEADER_PRIORITY
    {
        return true;
    }
    is_hop_by_hop(lower, dynamic_hop)
}

fn is_stripped_response_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    is_hop_by_hop(name.as_str(), dynamic_hop)
}

fn json_response(status: StatusCode, payload: serde_json::Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .body(ProxyBody::from_bytes(Bytes::from(body)))
        .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR))
}

fn json_error(status: StatusCode, err_type: &str, message: &str) -> Response<ProxyBody> {
    json_response(
        status,
        serde_json::json!({
            "error": {
                "message": message,
                "type": err_type,
            }
        }),
    )
}

fn empty_error(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(ProxyBody::Full(None))
        .expect("static response builder")
}
