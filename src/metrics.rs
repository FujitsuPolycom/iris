use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::adapters::AdaptersCache;
use crate::router::{BackendNode, Router};

pub type HttpClient = Client<HttpConnector, Full<Bytes>>;

/// Backend health state tracked from background `/metrics` & `/v1/models` probes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthState {
    Healthy = 0,
    Sleeping = 1,
    #[default]
    #[serde(other)]
    Unhealthy = 2,
}

impl HealthState {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Healthy,
            1 => Self::Sleeping,
            _ => Self::Unhealthy,
        }
    }
}

/// Selene pool scope metadata advertised by Helios `GET /v1/model/info` (`data[0].flare.selene`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeleneScopeInfo {
    pub attached: bool,
    pub ready: bool,
    pub scope_id: Option<String>,
    pub offload_identity: Option<String>,
    pub compression: Option<String>,
}

impl SeleneScopeInfo {
    /// Return the active shared-Selene scope identifier when the pool is attached and ready.
    pub fn ready_scope_id(&self) -> Option<&str> {
        if !self.attached || !self.ready {
            return None;
        }
        self.scope_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
}

/// Extract `data[0].flare.selene` from a Helios `GET /v1/model/info` JSON response.
pub fn parse_selene_scope_info(payload: &serde_json::Value) -> Option<SeleneScopeInfo> {
    let selene = payload
        .get("data")?
        .as_array()?
        .first()?
        .get("flare")?
        .get("selene")?;
    if !selene.is_object() {
        return None;
    }
    let mut info: SeleneScopeInfo = serde_json::from_value(selene.clone()).ok()?;
    info.scope_id = info
        .scope_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    info.offload_identity = info
        .offload_identity
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Some(info)
}

/// Exact verified `flare` Prometheus gauges and counters (including Disaggregated PD handoff metrics).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FlareMetrics {
    pub scraped: bool,
    pub active_requests: u64,
    pub pending_requests: u64,
    pub parked_requests: u64,
    pub swapped_requests: u64,
    pub free_request_slots: u64,
    pub http_inflight_requests: u64,
    pub http_request_capacity: u64,
    pub kv_cache_usage_ratio: f64,
    pub free_kv_tokens: u64,
    pub total_kv_tokens: u64,
    pub cached_kv_tokens: u64,
    pub reserved_kv_pages: u64,
    pub sleeping: bool,
    pub preemptions_total: u64,
    pub generated_tokens_total: u64,
    pub prefill_tokens_total: u64,
    pub generated_tokens_last_minute: u64,
    pub uptime_seconds: f64,
    #[serde(skip)]
    pub uptime_observed: bool,
    pub first_response_median_seconds: f64,
    pub first_response_samples: u64,
    pub cache_hits_total: u64,
    pub cache_lookups_total: u64,
    pub cache_reused_tokens_total: u64,
    pub host_cache_inbound_waiting: u64,
    pub host_cache_pool_refusal_drops_total: u64,
    pub handoff_restore_hit_total: u64,
    pub handoff_restore_gpu_resident_total: u64,
    pub handoff_restore_fallback_total: u64,
    pub handoff_restore_strict_failed_total: u64,
    pub handoff_fallback_rpc_failed_total: u64,
    pub handoff_fallback_claim_failed_total: u64,
    pub handoff_fallback_scope_mismatch_total: u64,
    pub handoff_fallback_unsupported_media_total: u64,
    pub handoff_rpc_seconds_sum: f64,
    pub handoff_rpc_seconds_count: u64,
}

/// Hand-rolled, zero-regex, zero-allocation Prometheus text exposition parser
/// for the exact `flare 0.8.0` metrics vocabulary.
pub fn parse_flare_metrics(body: &str) -> FlareMetrics {
    let mut m = FlareMetrics::default();

    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, full_key, _, val)) = parse_prom_sample_full(line) else {
            continue;
        };
        if !val.is_finite() {
            continue;
        }
        match name {
            "flare_active_requests" => {
                m.scraped = true;
                m.active_requests = float_to_u64(val);
            }
            "flare_pending_requests" => {
                m.scraped = true;
                m.pending_requests = float_to_u64(val);
            }
            "flare_parked_requests" => {
                m.scraped = true;
                m.parked_requests = float_to_u64(val);
            }
            "flare_swapped_requests" => {
                m.scraped = true;
                m.swapped_requests = float_to_u64(val);
            }
            "flare_free_request_slots" => {
                m.scraped = true;
                m.free_request_slots = float_to_u64(val);
            }
            "flare_http_inflight_requests" => {
                m.scraped = true;
                m.http_inflight_requests = float_to_u64(val);
            }
            "flare_http_request_capacity" => {
                m.scraped = true;
                m.http_request_capacity = float_to_u64(val);
            }
            "flare_kv_cache_usage_ratio" => {
                m.scraped = true;
                m.kv_cache_usage_ratio = val.clamp(0.0, 1.0);
            }
            "flare_free_kv_tokens" => {
                m.scraped = true;
                m.free_kv_tokens = float_to_u64(val);
            }
            "flare_total_kv_tokens" => {
                m.scraped = true;
                m.total_kv_tokens = float_to_u64(val);
            }
            "flare_cached_kv_tokens" => {
                m.scraped = true;
                m.cached_kv_tokens = float_to_u64(val);
            }
            "flare_reserved_kv_pages" => {
                m.scraped = true;
                m.reserved_kv_pages = float_to_u64(val);
            }
            "flare_sleeping" => {
                m.scraped = true;
                m.sleeping = val >= 0.5;
            }
            "flare_preemptions_total" => {
                m.scraped = true;
                m.preemptions_total = float_to_u64(val);
            }
            "flare_generated_tokens_total" => {
                m.scraped = true;
                m.generated_tokens_total = float_to_u64(val);
            }
            "flare_prefill_tokens_total" => {
                m.scraped = true;
                m.prefill_tokens_total = float_to_u64(val);
            }
            "flare_generated_tokens_last_minute" => {
                m.scraped = true;
                m.generated_tokens_last_minute = float_to_u64(val);
            }
            "flare_uptime_seconds" => {
                m.scraped = true;
                m.uptime_observed = true;
                m.uptime_seconds = if val > 0.0 { val } else { 0.0 };
            }
            "flare_first_response_median_seconds" => {
                m.scraped = true;
                m.first_response_median_seconds = if val > 0.0 { val } else { 0.0 };
            }
            "flare_first_response_samples" => {
                m.scraped = true;
                m.first_response_samples = float_to_u64(val);
            }
            "flare_cache_hits_total" => {
                m.scraped = true;
                m.cache_hits_total = float_to_u64(val);
            }
            "flare_cache_lookups_total" => {
                m.scraped = true;
                m.cache_lookups_total = float_to_u64(val);
            }
            "flare_cache_reused_tokens_total" => {
                m.scraped = true;
                m.cache_reused_tokens_total = float_to_u64(val);
            }
            "flare_host_cache_inbound_waiting" => {
                m.scraped = true;
                m.host_cache_inbound_waiting = float_to_u64(val);
            }
            "flare_host_cache_pool_refusal_drops_total" => {
                m.scraped = true;
                m.host_cache_pool_refusal_drops_total = m
                    .host_cache_pool_refusal_drops_total
                    .saturating_add(float_to_u64(val));
            }
            "flare_handoff_restore_total" => {
                m.scraped = true;
                match prom_label_value(full_key, "outcome") {
                    Some("hit") => {
                        m.handoff_restore_hit_total = m
                            .handoff_restore_hit_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("gpu_resident") => {
                        m.handoff_restore_gpu_resident_total = m
                            .handoff_restore_gpu_resident_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("fallback") => {
                        m.handoff_restore_fallback_total = m
                            .handoff_restore_fallback_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("strict_failed") => {
                        m.handoff_restore_strict_failed_total = m
                            .handoff_restore_strict_failed_total
                            .saturating_add(float_to_u64(val));
                    }
                    _ => {}
                }
            }
            "flare_handoff_fallback_total" => {
                m.scraped = true;
                match prom_label_value(full_key, "reason") {
                    Some("rpc_failed") => {
                        m.handoff_fallback_rpc_failed_total = m
                            .handoff_fallback_rpc_failed_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("claim_failed") => {
                        m.handoff_fallback_claim_failed_total = m
                            .handoff_fallback_claim_failed_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("scope_mismatch") => {
                        m.handoff_fallback_scope_mismatch_total = m
                            .handoff_fallback_scope_mismatch_total
                            .saturating_add(float_to_u64(val));
                    }
                    Some("unsupported_media") => {
                        m.handoff_fallback_unsupported_media_total = m
                            .handoff_fallback_unsupported_media_total
                            .saturating_add(float_to_u64(val));
                    }
                    _ => {}
                }
            }
            "flare_handoff_rpc_seconds_sum" => {
                m.scraped = true;
                m.handoff_rpc_seconds_sum = if val > 0.0 { val } else { 0.0 };
            }
            "flare_handoff_rpc_seconds_count" => {
                m.scraped = true;
                m.handoff_rpc_seconds_count = float_to_u64(val);
            }
            _ => {}
        }
    }

    m
}

/// Extract an exact unescaped label value from a Prometheus series key (`name{k="v",...}`).
fn prom_label_value<'a>(series_key: &'a str, target: &str) -> Option<&'a str> {
    let start = series_key.find('{')? + 1;
    let end = series_key.rfind('}')?;
    if end <= start {
        return None;
    }
    let inner = &series_key[start..end];
    let bytes = inner.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b',') {
            i += 1;
        }
        let k_start = i;
        while i < bytes.len() && !matches!(bytes[i], b'=' | b' ' | b'\t' | b',') {
            i += 1;
        }
        let key = &inner[k_start..i];
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            break;
        }
        i += 1;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            break;
        }
        i += 1;
        let v_start = i;
        let mut escaped = false;
        while i < bytes.len() {
            let b = bytes[i];
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                let val = &inner[v_start..i];
                i += 1;
                if key == target {
                    return Some(val);
                }
                break;
            }
            i += 1;
        }
    }
    None
}

fn prom_bucket_le_order(series_key: &str) -> f64 {
    match prom_label_value(series_key, "le") {
        Some("+Inf") => f64::INFINITY,
        Some(raw) => raw.parse::<f64>().unwrap_or(f64::INFINITY),
        None => f64::INFINITY,
    }
}

/// Canonical histogram bucket series identity excluding the `le` label so multi-label
/// histograms never interleave or cross-contaminate bucket coverage checks.
fn prom_bucket_group_key(series_key: &str) -> String {
    let Some(open) = series_key.find('{') else {
        return series_key.to_owned();
    };
    let Some(close) = series_key.rfind('}') else {
        return series_key.to_owned();
    };
    if close <= open {
        return series_key.to_owned();
    }
    let name = &series_key[..open];
    let inner = &series_key[open + 1..close];
    let bytes = inner.as_bytes();
    let mut pairs: Vec<(&str, &str)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b',') {
            i += 1;
        }
        let k_start = i;
        while i < bytes.len() && !matches!(bytes[i], b'=' | b' ' | b'\t' | b',') {
            i += 1;
        }
        let k = &inner[k_start..i];
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            break;
        }
        i += 1;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            break;
        }
        i += 1;
        let v_start = i;
        let mut escaped = false;
        while i < bytes.len() {
            let b = bytes[i];
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                let v = &inner[v_start..i];
                i += 1;
                if k != "le" {
                    pairs.push((k, v));
                }
                break;
            }
            i += 1;
        }
    }
    pairs.sort_unstable();
    let mut out = String::with_capacity(series_key.len());
    out.push_str(name);
    if !pairs.is_empty() {
        out.push('{');
        for (idx, (k, v)) in pairs.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(k);
            out.push_str("=\"");
            out.push_str(v);
            out.push('"');
        }
        out.push('}');
    }
    out
}

/// Parses a single Prometheus sample line into `(metric_name, full_series_key, raw_value, value_f64)`.
fn parse_prom_sample_full(line: &str) -> Option<(&str, &str, &str, f64)> {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() && !matches!(bytes[i], b' ' | b'\t' | b'{') {
        i += 1;
    }
    if i == 0 || i >= bytes.len() {
        return None;
    }
    let name = &line[..i];

    // Optional label block `{...}`.
    if bytes[i] == b'{' {
        i += 1;
        let mut in_quotes = false;
        let mut escaped = false;
        let mut closed = false;
        while i < bytes.len() {
            let b = bytes[i];
            if in_quotes {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    in_quotes = false;
                }
            } else if b == b'"' {
                in_quotes = true;
            } else if b == b'}' {
                i += 1;
                closed = true;
                break;
            }
            i += 1;
        }
        if !closed {
            return None;
        }
    }
    let key = &line[..i];

    // Skip whitespace before sample value.
    let ws_start = i;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
        i += 1;
    }
    if i == ws_start || i >= bytes.len() {
        return None;
    }

    // Read sample value token up to next whitespace (optional timestamp follows).
    let val_start = i;
    while i < bytes.len() && !matches!(bytes[i], b' ' | b'\t') {
        i += 1;
    }
    let raw_val = &line[val_start..i];
    let val = raw_val.parse::<f64>().ok()?;
    if !val.is_finite() {
        return None;
    }
    Some((name, key, raw_val, val))
}

#[inline]
fn parse_exact_int(raw: &str) -> Option<i128> {
    if raw.contains(['.', 'e', 'E']) {
        return None;
    }
    raw.parse::<i128>().ok()
}

#[inline]
fn is_router_owned_metric(name: &str) -> bool {
    name.starts_with("iris_")
        || name.starts_with("flare_router_")
        || name == "flare_proxy_healthy_backends"
}

#[inline]
fn is_max_metric(family: &str) -> bool {
    matches!(
        family,
        "flare_kv_page_tokens"
            | "flare_speculative_draft_tokens"
            | "flare_decode_weight_bytes"
            | "flare_first_response_window_seconds"
            | "flare_first_response_capacity"
            | "flare_first_response_truncated"
            | "flare_host_cache_background_batch_bytes"
            | "flare_uptime_seconds"
            | "flare_constrained_max_inflight"
            | "flare_host_cache_pool_inbound_bytes_per_second"
            | "flare_input_decoded_source_capacity"
            | "flare_input_cache_staging_limit"
    )
}

#[inline]
fn clean_f64(v: f64) -> f64 {
    if !v.is_finite() || v == 0.0 { 0.0 } else { v }
}

struct SeriesAcc {
    all_int: bool,
    int_sum: i128,
    int_max: i128,
    float_sum: f64,
    float_max: f64,
}

impl SeriesAcc {
    fn new(raw_val: &str, val_f64: f64) -> Self {
        if let Some(iv) = parse_exact_int(raw_val) {
            Self {
                all_int: true,
                int_sum: iv,
                int_max: iv,
                float_sum: val_f64,
                float_max: val_f64,
            }
        } else {
            Self {
                all_int: false,
                int_sum: 0,
                int_max: 0,
                float_sum: val_f64,
                float_max: val_f64,
            }
        }
    }

    fn merge(&mut self, raw_val: &str, val_f64: f64) {
        if self.all_int {
            if let Some(iv) = parse_exact_int(raw_val) {
                self.int_sum = self.int_sum.saturating_add(iv);
                if iv > self.int_max {
                    self.int_max = iv;
                }
            } else {
                self.all_int = false;
            }
        }
        self.float_sum += val_f64;
        if val_f64 > self.float_max {
            self.float_max = val_f64;
        }
    }
}

fn resolve_family<'a>(metric_name: &'a str, compound_families: &HashSet<String>) -> &'a str {
    if let Some(base) = metric_name.strip_suffix("_bucket") {
        return base;
    }
    if let Some(base) = metric_name.strip_suffix("_sum")
        && compound_families.contains(base)
    {
        return base;
    }
    if let Some(base) = metric_name.strip_suffix("_count")
        && compound_families.contains(base)
    {
        return base;
    }
    metric_name
}

/// Pure-Rust, strict-OpenMetrics generic Prometheus exposition aggregator.
///
/// Groups all series contiguously by metric family (`base` name) in deterministic first-seen
/// order, preserves exact `# HELP` / `# TYPE` headers without duplicates, keeps exact `i128`
/// integer precision for integer counters/gauges, strips any upstream router-owned metrics,
/// and applies exact Flare semantic aggregation rules.
pub fn aggregate_prometheus_metrics(samples: &[(&str, &str)]) -> String {
    aggregate_prometheus_metrics_with_healthy_count(samples, samples.len())
}

/// Variant of [`aggregate_prometheus_metrics`] allowing the caller to supply the exact
/// routable healthy backend count (excluding draining nodes) for `flare_proxy_healthy_backends`.
pub fn aggregate_prometheus_metrics_with_healthy_count(
    samples: &[(&str, &str)],
    healthy_backends: usize,
) -> String {
    let mut helps: HashMap<String, String> = HashMap::new();
    let mut types: HashMap<String, String> = HashMap::new();
    let mut compound_families: HashSet<String> = HashSet::new();

    // Pass 1: Collect first-seen `# HELP` / `# TYPE` headers and identify histogram/summary families.
    for &(_backend_id, raw) in samples {
        for raw_line in raw.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            if let Some(rest) = line.strip_prefix("# HELP ") {
                if let Some(family) = rest.split_whitespace().next()
                    && !is_router_owned_metric(family)
                {
                    helps
                        .entry(family.to_owned())
                        .or_insert_with(|| line.to_owned());
                }
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split_whitespace();
                if let Some(family) = parts.next()
                    && !is_router_owned_metric(family)
                {
                    types
                        .entry(family.to_owned())
                        .or_insert_with(|| line.to_owned());
                    if let Some(ty) = parts.next()
                        && (ty == "histogram" || ty == "summary")
                    {
                        compound_families.insert(family.to_owned());
                    }
                }
            } else if !line.starts_with('#')
                && let Some((name, _, _, _)) = parse_prom_sample_full(line)
                && let Some(base) = name.strip_suffix("_bucket")
                && !is_router_owned_metric(base)
            {
                compound_families.insert(base.to_owned());
            }
        }
    }

    // Pass 2: Parse and accumulate all series grouped contiguously by metric family.
    let n = samples.len();
    let mut family_order: Vec<String> = Vec::new();
    let mut family_series: HashMap<String, Vec<String>> = HashMap::new();
    let mut series_acc: HashMap<String, SeriesAcc> = HashMap::new();

    let mut kv_ratio_per_backend: Vec<Option<f64>> = vec![None; n];
    let mut total_kv_tokens_per_backend: Vec<Option<f64>> = vec![None; n];
    let mut first_resp_median_per_backend: Vec<Option<f64>> = vec![None; n];
    let mut first_resp_samples_per_backend: Vec<Option<f64>> = vec![None; n];
    let mut sleeping_per_backend: Vec<Option<f64>> = vec![None; n];

    let mut has_request_kv_pages = false;
    let mut request_kv_pages_sum = 0.0f64;
    let mut has_reserved_kv_pages = false;
    let mut reserved_kv_pages_sum = 0.0f64;
    let mut has_total_kv_pages = false;
    let mut total_kv_pages_sum = 0.0f64;
    let mut hist_group_backends: HashMap<String, usize> = HashMap::new();
    let mut bucket_key_backends: HashMap<String, usize> = HashMap::new();

    for (idx, &(_backend_id, raw)) in samples.iter().enumerate() {
        let mut seen_hist_groups: HashSet<String> = HashSet::new();
        let mut seen_bucket_keys: HashSet<String> = HashSet::new();
        for raw_line in raw.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let Some((name, key, raw_val, val_f64)) = parse_prom_sample_full(line) else {
                continue;
            };
            let family = resolve_family(name, &compound_families);
            if is_router_owned_metric(name) || is_router_owned_metric(family) {
                continue;
            }
            if name.ends_with("_bucket") && compound_families.contains(family) {
                let group = prom_bucket_group_key(key);
                if seen_hist_groups.insert(group.clone()) {
                    *hist_group_backends.entry(group).or_insert(0) += 1;
                }
                if seen_bucket_keys.insert(key.to_owned()) {
                    *bucket_key_backends.entry(key.to_owned()).or_insert(0) += 1;
                }
            }

            // Capture cross-metric inputs for semantic ratio/weighted/logical aggregations.
            match key {
                "flare_kv_cache_usage_ratio" => kv_ratio_per_backend[idx] = Some(val_f64),
                "flare_total_kv_tokens" => total_kv_tokens_per_backend[idx] = Some(val_f64),
                "flare_request_kv_pages" => {
                    has_request_kv_pages = true;
                    request_kv_pages_sum += val_f64;
                }
                "flare_reserved_kv_pages" => {
                    has_reserved_kv_pages = true;
                    reserved_kv_pages_sum += val_f64;
                }
                "flare_total_kv_pages" => {
                    has_total_kv_pages = true;
                    total_kv_pages_sum += val_f64;
                }
                "flare_first_response_median_seconds" => {
                    first_resp_median_per_backend[idx] = Some(val_f64);
                }
                "flare_first_response_samples" => {
                    first_resp_samples_per_backend[idx] = Some(val_f64);
                }
                "flare_sleeping" => sleeping_per_backend[idx] = Some(val_f64),
                _ => {}
            }

            if let Some(acc) = series_acc.get_mut(key) {
                acc.merge(raw_val, val_f64);
            } else {
                if !family_series.contains_key(family) {
                    family_order.push(family.to_owned());
                    family_series.insert(family.to_owned(), Vec::new());
                }
                if let Some(list) = family_series.get_mut(family) {
                    list.push(key.to_owned());
                }
                series_acc.insert(key.to_owned(), SeriesAcc::new(raw_val, val_f64));
            }
        }
    }

    // Pass 3: Render contiguous OpenMetrics-compliant exposition.
    let mut out =
        String::with_capacity(samples.iter().map(|(_, s)| s.len()).max().unwrap_or(256) + 256);

    for family in &family_order {
        if let Some(help) = helps.get(family) {
            out.push_str(help);
            out.push('\n');
        }
        if let Some(ty) = types.get(family) {
            out.push_str(ty);
            out.push('\n');
        }

        let Some(keys) = family_series.get_mut(family) else {
            continue;
        };

        // Ensure histogram/summary `_bucket` lines always precede `_sum` and `_count`,
        // group by non-`le` labels, and sort `_bucket` lines numerically by `le` (`+Inf` last).
        if compound_families.contains(family) {
            keys.sort_by(|a, b| {
                let rank = |k: &str| -> u8 {
                    let mname = k.split('{').next().unwrap_or(k);
                    if mname.ends_with("_bucket") {
                        0
                    } else if mname.ends_with("_sum") {
                        2
                    } else if mname.ends_with("_count") {
                        3
                    } else {
                        1
                    }
                };
                let ra = rank(a);
                let rb = rank(b);
                ra.cmp(&rb).then_with(|| {
                    if ra == 0 {
                        prom_bucket_group_key(a)
                            .cmp(&prom_bucket_group_key(b))
                            .then_with(|| {
                                prom_bucket_le_order(a).total_cmp(&prom_bucket_le_order(b))
                            })
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
            });
        }

        for key in keys.iter() {
            if compound_families.contains(family) {
                let mname = key.split('{').next().unwrap_or(key);
                if mname.ends_with("_bucket") && prom_bucket_le_order(key).is_finite() {
                    let group = prom_bucket_group_key(key);
                    let group_cnt = hist_group_backends.get(&group).copied().unwrap_or(1);
                    let key_cnt = bucket_key_backends.get(key).copied().unwrap_or(0);
                    // Drop partial-coverage finite `le` bounds on mixed-version fleets so
                    // aggregated cumulative buckets remain strictly monotonic for `histogram_quantile()`.
                    if key_cnt < group_cnt {
                        continue;
                    }
                }
            }
            let Some(acc) = series_acc.get(key) else {
                continue;
            };
            match key.as_str() {
                "flare_kv_cache_usage_ratio" => {
                    let ratio = if has_total_kv_pages
                        && total_kv_pages_sum > 0.0
                        && (has_request_kv_pages || has_reserved_kv_pages)
                    {
                        ((request_kv_pages_sum + reserved_kv_pages_sum) / total_kv_pages_sum)
                            .clamp(0.0, 1.0)
                    } else {
                        let mut w_sum = 0.0f64;
                        let mut w_tot = 0.0f64;
                        let mut plain_sum = 0.0f64;
                        let mut plain_cnt = 0usize;
                        for i in 0..n {
                            if let Some(r) = kv_ratio_per_backend[i] {
                                let clamped = r.clamp(0.0, 1.0);
                                plain_sum += clamped;
                                plain_cnt += 1;
                                if let Some(toks) = total_kv_tokens_per_backend[i]
                                    && toks > 0.0
                                {
                                    w_sum += clamped * toks;
                                    w_tot += toks;
                                }
                            }
                        }
                        if w_tot > 0.0 {
                            (w_sum / w_tot).clamp(0.0, 1.0)
                        } else if plain_cnt > 0 {
                            (plain_sum / plain_cnt as f64).clamp(0.0, 1.0)
                        } else {
                            0.0
                        }
                    };
                    let _ = writeln!(out, "{key} {}", clean_f64(ratio));
                }
                "flare_sleeping" => {
                    let all_sleeping = n > 0
                        && sleeping_per_backend
                            .iter()
                            .all(|s| matches!(s, Some(v) if *v >= 0.5));
                    let _ = writeln!(out, "{key} {}", u8::from(all_sleeping));
                }
                "flare_first_response_median_seconds" => {
                    let mut w_sum = 0.0f64;
                    let mut w_tot = 0.0f64;
                    let mut pos_sum = 0.0f64;
                    let mut pos_cnt = 0usize;
                    for i in 0..n {
                        if let Some(med) = first_resp_median_per_backend[i] {
                            let s = first_resp_samples_per_backend[i].unwrap_or(0.0);
                            if s > 0.0 {
                                w_sum += med * s;
                                w_tot += s;
                            }
                            if med > 0.0 {
                                pos_sum += med;
                                pos_cnt += 1;
                            }
                        }
                    }
                    let val = if w_tot > 0.0 {
                        w_sum / w_tot
                    } else if pos_cnt > 0 {
                        pos_sum / pos_cnt as f64
                    } else {
                        0.0
                    };
                    let _ = writeln!(out, "{key} {}", clean_f64(val));
                }
                _ if is_max_metric(family) => {
                    if acc.all_int {
                        let _ = writeln!(out, "{key} {}", acc.int_max);
                    } else {
                        let _ = writeln!(out, "{key} {}", clean_f64(acc.float_max));
                    }
                }
                _ => {
                    if acc.all_int {
                        let _ = writeln!(out, "{key} {}", acc.int_sum);
                    } else {
                        let _ = writeln!(out, "{key} {}", clean_f64(acc.float_sum));
                    }
                }
            }
        }
    }

    out.push_str("# HELP flare_proxy_healthy_backends Number of routable healthy backends (excluding draining/sleeping/unhealthy).\n");
    out.push_str("# TYPE flare_proxy_healthy_backends gauge\n");
    let _ = writeln!(out, "flare_proxy_healthy_backends {healthy_backends}");

    out
}

const JSON_CONSTANT_KEYS: [&str; 5] = [
    "page_tokens",
    "learned_drafter",
    "decode_weight_bytes",
    "input_decoded_source_capacity",
    "input_cache_staging_limit",
];

fn sum_json_numbers(a: &serde_json::Number, b: &serde_json::Number) -> serde_json::Number {
    if let (Some(ua), Some(ub)) = (a.as_u64(), b.as_u64())
        && let Some(sum) = ua.checked_add(ub)
    {
        return serde_json::Number::from(sum);
    }
    if let (Some(ia), Some(ib)) = (a.as_i64(), b.as_i64())
        && let Some(sum) = ia.checked_add(ib)
    {
        return serde_json::Number::from(sum);
    }
    // Mixed signed/unsigned exact integer path via i128.
    let a_int = a
        .as_i64()
        .map(i128::from)
        .or_else(|| a.as_u64().map(i128::from));
    let b_int = b
        .as_i64()
        .map(i128::from)
        .or_else(|| b.as_u64().map(i128::from));
    if let (Some(ia), Some(ib)) = (a_int, b_int)
        && let Some(sum) = ia.checked_add(ib)
    {
        if sum >= 0 && sum <= u64::MAX as i128 {
            return serde_json::Number::from(sum as u64);
        }
        if sum >= i64::MIN as i128 && sum <= i64::MAX as i128 {
            return serde_json::Number::from(sum as i64);
        }
    }
    let fa = a.as_f64().unwrap_or(0.0);
    let fb = b.as_f64().unwrap_or(0.0);
    serde_json::Number::from_f64(clean_f64(fa + fb)).unwrap_or_else(|| serde_json::Number::from(0))
}

fn merge_json_value(existing: serde_json::Value, incoming: serde_json::Value) -> serde_json::Value {
    match (existing, incoming) {
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => {
            serde_json::Value::Number(sum_json_numbers(&a, &b))
        }
        (serde_json::Value::Bool(a), serde_json::Value::Bool(b)) => serde_json::Value::Bool(a || b),
        (serde_json::Value::Object(mut a), serde_json::Value::Object(b)) => {
            for (k, v) in b {
                if let Some(prev) = a.remove(&k) {
                    a.insert(k, merge_json_value(prev, v));
                } else {
                    a.insert(k, v);
                }
            }
            serde_json::Value::Object(a)
        }
        (serde_json::Value::Null, other) => other,
        (existing, _) => existing,
    }
}

/// Generic drop-in aggregator for native Flare `GET /metrics?format=json` payloads.
pub fn aggregate_json_metrics(payloads: &[serde_json::Value]) -> serde_json::Value {
    aggregate_json_metrics_with_healthy_count(payloads, payloads.len())
}

/// Variant of [`aggregate_json_metrics`] allowing the caller to supply the exact routable
/// healthy backend count (excluding draining nodes) for `proxy_healthy_backends`.
pub fn aggregate_json_metrics_with_healthy_count(
    payloads: &[serde_json::Value],
    healthy_backends: usize,
) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    if payloads.is_empty() {
        out.insert(
            "proxy_healthy_backends".to_owned(),
            serde_json::Value::from(healthy_backends),
        );
        return serde_json::Value::Object(out);
    }

    let mut has_first_response = false;
    let mut fr_samples: u64 = 0;
    let mut fr_weighted_num: f64 = 0.0;
    let mut fr_weighted_den: f64 = 0.0;
    let mut fr_window_seconds: Option<serde_json::Value> = None;
    let mut fr_capacity: u64 = 0;
    let mut fr_truncated = false;

    let mut has_sleep = false;
    let mut all_sleeping = true;
    let mut sleep_levels: Vec<serde_json::Value> = Vec::new();

    for payload in payloads {
        let Some(obj) = payload.as_object() else {
            continue;
        };

        if let Some(fr) = obj.get("first_response").and_then(|v| v.as_object()) {
            has_first_response = true;
            let s = fr.get("samples").and_then(|v| v.as_u64()).unwrap_or(0);
            fr_samples = fr_samples.saturating_add(s);
            if s > 0
                && let Some(med) = fr.get("median_seconds").and_then(|v| v.as_f64())
                && med.is_finite()
            {
                fr_weighted_num += med * s as f64;
                fr_weighted_den += s as f64;
            }
            if fr_window_seconds.is_none() {
                fr_window_seconds = fr.get("window_seconds").cloned();
            }
            let cap = fr.get("capacity").and_then(|v| v.as_u64()).unwrap_or(0);
            fr_capacity = fr_capacity.saturating_add(cap);
            if fr
                .get("truncated")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                fr_truncated = true;
            }
        }

        if let Some(sl) = obj.get("sleep").and_then(|v| v.as_object()) {
            has_sleep = true;
            let sleeping = sl
                .get("is_sleeping")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if !sleeping {
                all_sleeping = false;
            }
            sleep_levels.push(sl.get("level").cloned().unwrap_or(serde_json::Value::Null));
        } else {
            all_sleeping = false;
        }

        for (k, v) in obj {
            if k == "first_response" || k == "sleep" || k == "proxy_healthy_backends" {
                continue;
            }
            if JSON_CONSTANT_KEYS.contains(&k.as_str()) {
                out.entry(k.clone()).or_insert_with(|| v.clone());
                continue;
            }
            if let Some(prev) = out.remove(k) {
                out.insert(k.clone(), merge_json_value(prev, v.clone()));
            } else {
                out.insert(k.clone(), v.clone());
            }
        }
    }

    if has_first_response {
        let median_seconds = if fr_samples == 0 || fr_weighted_den <= 0.0 {
            0.0
        } else {
            clean_f64(fr_weighted_num / fr_weighted_den)
        };
        let mut fr_map = serde_json::Map::new();
        fr_map.insert(
            "median_seconds".to_owned(),
            serde_json::json!(median_seconds),
        );
        fr_map.insert("samples".to_owned(), serde_json::Value::from(fr_samples));
        if let Some(ws) = fr_window_seconds {
            fr_map.insert("window_seconds".to_owned(), ws);
        }
        fr_map.insert("capacity".to_owned(), serde_json::Value::from(fr_capacity));
        fr_map.insert(
            "truncated".to_owned(),
            serde_json::Value::Bool(fr_truncated),
        );
        out.insert(
            "first_response".to_owned(),
            serde_json::Value::Object(fr_map),
        );
    }

    if has_sleep {
        let agreed_level = if let Some(first) = sleep_levels.first() {
            if sleep_levels.len() == payloads.len() && sleep_levels.iter().all(|lv| lv == first) {
                first.clone()
            } else {
                serde_json::Value::Null
            }
        } else {
            serde_json::Value::Null
        };
        let mut sl_map = serde_json::Map::new();
        sl_map.insert(
            "is_sleeping".to_owned(),
            serde_json::Value::Bool(all_sleeping),
        );
        sl_map.insert("level".to_owned(), agreed_level);
        out.insert("sleep".to_owned(), serde_json::Value::Object(sl_map));
    }

    out.insert(
        "proxy_healthy_backends".to_owned(),
        serde_json::Value::from(healthy_backends),
    );
    serde_json::Value::Object(out)
}

#[inline]
fn float_to_u64(v: f64) -> u64 {
    if !v.is_finite() || v <= 0.0 {
        0
    } else if v >= u64::MAX as f64 {
        u64::MAX
    } else {
        v.round() as u64
    }
}

/// Cached `/v1/models` payload & extracted model IDs for a backend.
#[derive(Debug, Clone, Default)]
pub struct ModelsCache {
    pub raw_payload: Option<serde_json::Value>,
    pub model_ids: Vec<String>,
}

/// Outcome of applying a scraped [`FlareMetrics`] snapshot to [`AtomicTelemetry`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScrapeOutcome {
    pub health_transitioned: bool,
    pub restarted: bool,
    /// True when an older concurrent scrape finished after a newer scrape had already applied.
    pub stale: bool,
}

/// Lock-free atomic snapshot of per-backend telemetry read on every scheduling decision.
#[derive(Debug, Clone, Serialize)]
pub struct TelemetrySnapshot {
    pub health: HealthState,
    pub consecutive_failures: u32,
    pub last_scrape_unix_ms: u64,
    pub max_concurrency: usize,
    pub recent_preemptions: u64,
    pub recent_host_cache_refusals: u64,
    pub recent_handoff_fallbacks: u64,
    pub recent_handoff_strict_failures: u64,
    pub handoff_rpc_avg_ms: f64,
    pub disaggregated_decode: bool,
    pub completions_total: u64,
    pub scrape_completions_baseline: u64,
    pub external_active_requests: u64,
    pub decode_tok_per_sec: f64,
    pub prefill_tok_per_sec: f64,
    pub reused_tok_per_sec: f64,
    pub recent_cache_hit_ratio: Option<f64>,
    pub kv_eviction_pressure: bool,
    pub restarts_total: u64,
    pub flare: FlareMetrics,
}

struct RateUpdate {
    updated_rates: bool,
    decode_tps: f64,
    prefill_tps: f64,
    reused_tps: f64,
    handoff_rpc_avg_ms: f64,
    recent_handoff_fallbacks: u64,
    recent_handoff_strict_failures: u64,
    recent_cache_hit_ratio: Option<f64>,
    kv_eviction_pressure: bool,
    restarted: bool,
}

/// Monotonic EWMA token-rate, cache-reuse, eviction-pressure, and restart tracker
/// updated exclusively on background scrape ticks.
#[derive(Default)]
struct TokenRateState {
    has_baseline: bool,
    rate_baseline_valid: bool,
    last_applied_scrape_seq: u64,
    last_at: Option<Instant>,
    last_cache_lookup_at: Option<Instant>,
    last_generated_total: u64,
    last_prefill_total: u64,
    last_reused_total: u64,
    last_cache_hits_total: u64,
    last_cache_lookups_total: u64,
    last_cached_kv_tokens: u64,
    last_handoff_restore_hit_total: u64,
    last_handoff_restore_gpu_resident_total: u64,
    last_handoff_restore_fallback_total: u64,
    last_handoff_restore_strict_failed_total: u64,
    last_handoff_fallback_unsupported_media_total: u64,
    last_handoff_rpc_sum: f64,
    last_handoff_rpc_count: u64,
    last_uptime_seconds: Option<f64>,
    ewma_decode_tps: f64,
    ewma_prefill_tps: f64,
    ewma_reused_tps: f64,
    ewma_handoff_rpc_ms: f64,
    recent_handoff_fallbacks: u64,
    handoff_fallback_hold_ticks: u8,
    recent_handoff_strict_failures: u64,
    handoff_strict_hold_ticks: u8,
    pending_cache_lookups: u64,
    pending_cache_hits: u64,
    recent_cache_hit_ratio: Option<f64>,
    kv_eviction_pressure: bool,
    eviction_hold_ticks: u8,
}

impl TokenRateState {
    fn update(&mut self, m: &FlareMetrics, now: Instant) -> RateUpdate {
        const MIN_DT_SECS: f64 = 0.05;
        const EWMA_TAU_SECS: f64 = 1.0;
        const RECENT_HIT_MIN_LOOKUPS: u64 = 3;
        const RECENT_HIT_STALE_SECS: f64 = 30.0;
        const MIN_EVICTION_DROP_TOKENS: u64 = 4_096;
        const EVICTION_HOLD_TICKS: u8 = 3;
        const HANDOFF_ERROR_HOLD_TICKS: u8 = 12;

        let cur_uptime = if m.uptime_observed || m.uptime_seconds > 0.0 {
            Some(clean_f64(m.uptime_seconds))
        } else {
            None
        };
        let uptime_dropped = match (self.last_uptime_seconds, cur_uptime) {
            (Some(prev), Some(cur)) => prev > 1.0 && cur + 0.5 < prev,
            _ => false,
        };
        let counter_dropped = m.cache_reused_tokens_total < self.last_reused_total
            || m.cache_lookups_total < self.last_cache_lookups_total
            || m.cache_hits_total < self.last_cache_hits_total
            || m.generated_tokens_total < self.last_generated_total
            || m.prefill_tokens_total < self.last_prefill_total
            || m.handoff_rpc_seconds_count < self.last_handoff_rpc_count
            || m.handoff_restore_hit_total < self.last_handoff_restore_hit_total
            || m.handoff_restore_gpu_resident_total < self.last_handoff_restore_gpu_resident_total
            || m.handoff_restore_fallback_total < self.last_handoff_restore_fallback_total
            || m.handoff_restore_strict_failed_total
                < self.last_handoff_restore_strict_failed_total
            || m.handoff_fallback_unsupported_media_total
                < self.last_handoff_fallback_unsupported_media_total;
        let restarted = self.has_baseline && (uptime_dropped || counter_dropped);

        if restarted {
            self.has_baseline = true;
            self.rate_baseline_valid = true;
            self.last_at = Some(now);
            self.last_cache_lookup_at = None;
            self.last_generated_total = m.generated_tokens_total;
            self.last_prefill_total = m.prefill_tokens_total;
            self.last_reused_total = m.cache_reused_tokens_total;
            self.last_cache_hits_total = m.cache_hits_total;
            self.last_cache_lookups_total = m.cache_lookups_total;
            self.last_cached_kv_tokens = m.cached_kv_tokens;
            self.last_handoff_restore_hit_total = m.handoff_restore_hit_total;
            self.last_handoff_restore_gpu_resident_total = m.handoff_restore_gpu_resident_total;
            self.last_handoff_restore_fallback_total = m.handoff_restore_fallback_total;
            self.last_handoff_restore_strict_failed_total = m.handoff_restore_strict_failed_total;
            self.last_handoff_fallback_unsupported_media_total =
                m.handoff_fallback_unsupported_media_total;
            self.last_handoff_rpc_sum = m.handoff_rpc_seconds_sum;
            self.last_handoff_rpc_count = m.handoff_rpc_seconds_count;
            self.last_uptime_seconds = cur_uptime;
            self.ewma_decode_tps = 0.0;
            self.ewma_prefill_tps = 0.0;
            self.ewma_reused_tps = 0.0;
            self.ewma_handoff_rpc_ms = 0.0;
            self.recent_handoff_fallbacks = 0;
            self.handoff_fallback_hold_ticks = 0;
            self.recent_handoff_strict_failures = 0;
            self.handoff_strict_hold_ticks = 0;
            self.pending_cache_lookups = 0;
            self.pending_cache_hits = 0;
            self.recent_cache_hit_ratio = None;
            self.kv_eviction_pressure = false;
            self.eviction_hold_ticks = 0;
            return RateUpdate {
                updated_rates: true,
                decode_tps: 0.0,
                prefill_tps: 0.0,
                reused_tps: 0.0,
                handoff_rpc_avg_ms: 0.0,
                recent_handoff_fallbacks: 0,
                recent_handoff_strict_failures: 0,
                recent_cache_hit_ratio: None,
                kv_eviction_pressure: false,
                restarted: true,
            };
        }

        if !self.has_baseline || !self.rate_baseline_valid {
            let recovering_from_outage = self.has_baseline;
            self.has_baseline = true;
            self.rate_baseline_valid = true;
            self.last_at = Some(now);
            self.last_cache_lookup_at = None;
            self.last_generated_total = m.generated_tokens_total;
            self.last_prefill_total = m.prefill_tokens_total;
            self.last_reused_total = m.cache_reused_tokens_total;
            self.last_cache_hits_total = m.cache_hits_total;
            self.last_cache_lookups_total = m.cache_lookups_total;
            self.last_cached_kv_tokens = m.cached_kv_tokens;
            self.last_handoff_restore_hit_total = m.handoff_restore_hit_total;
            self.last_handoff_restore_gpu_resident_total = m.handoff_restore_gpu_resident_total;
            self.last_handoff_restore_fallback_total = m.handoff_restore_fallback_total;
            self.last_handoff_restore_strict_failed_total = m.handoff_restore_strict_failed_total;
            self.last_handoff_fallback_unsupported_media_total =
                m.handoff_fallback_unsupported_media_total;
            self.last_handoff_rpc_sum = m.handoff_rpc_seconds_sum;
            self.last_handoff_rpc_count = m.handoff_rpc_seconds_count;
            if let Some(up) = cur_uptime {
                self.last_uptime_seconds = Some(up);
            }
            self.ewma_decode_tps = 0.0;
            self.ewma_prefill_tps = 0.0;
            self.ewma_reused_tps = 0.0;
            let init_handoff_ms =
                if m.handoff_rpc_seconds_count > 0 && m.handoff_rpc_seconds_sum > 0.0 {
                    (m.handoff_rpc_seconds_sum / m.handoff_rpc_seconds_count as f64) * 1000.0
                } else {
                    0.0
                };
            self.ewma_handoff_rpc_ms = init_handoff_ms;
            self.recent_handoff_fallbacks = 0;
            self.handoff_fallback_hold_ticks = 0;
            self.recent_handoff_strict_failures = 0;
            self.handoff_strict_hold_ticks = 0;
            self.pending_cache_lookups = 0;
            self.pending_cache_hits = 0;
            self.recent_cache_hit_ratio = None;
            self.kv_eviction_pressure = false;
            self.eviction_hold_ticks = 0;
            return RateUpdate {
                updated_rates: recovering_from_outage || init_handoff_ms > 0.0,
                decode_tps: 0.0,
                prefill_tps: 0.0,
                reused_tps: 0.0,
                handoff_rpc_avg_ms: init_handoff_ms,
                recent_handoff_fallbacks: 0,
                recent_handoff_strict_failures: 0,
                recent_cache_hit_ratio: None,
                kv_eviction_pressure: false,
                restarted: false,
            };
        }

        let Some(prev_at) = self.last_at else {
            self.last_at = Some(now);
            return RateUpdate {
                updated_rates: false,
                decode_tps: self.ewma_decode_tps,
                prefill_tps: self.ewma_prefill_tps,
                reused_tps: self.ewma_reused_tps,
                handoff_rpc_avg_ms: self.ewma_handoff_rpc_ms,
                recent_handoff_fallbacks: self.recent_handoff_fallbacks,
                recent_handoff_strict_failures: self.recent_handoff_strict_failures,
                recent_cache_hit_ratio: self.recent_cache_hit_ratio,
                kv_eviction_pressure: self.kv_eviction_pressure,
                restarted: false,
            };
        };

        let dt = now.saturating_duration_since(prev_at).as_secs_f64();
        if !dt.is_finite() || dt < MIN_DT_SECS {
            if let Some(up) = cur_uptime
                && self.last_uptime_seconds.is_none_or(|prev| up > prev)
            {
                self.last_uptime_seconds = Some(up);
            }
            return RateUpdate {
                updated_rates: false,
                decode_tps: self.ewma_decode_tps,
                prefill_tps: self.ewma_prefill_tps,
                reused_tps: self.ewma_reused_tps,
                handoff_rpc_avg_ms: self.ewma_handoff_rpc_ms,
                recent_handoff_fallbacks: self.recent_handoff_fallbacks,
                recent_handoff_strict_failures: self.recent_handoff_strict_failures,
                recent_cache_hit_ratio: self.recent_cache_hit_ratio,
                kv_eviction_pressure: self.kv_eviction_pressure,
                restarted: false,
            };
        }

        let alpha = 1.0 - (-dt / EWMA_TAU_SECS).exp();
        let next_decode = blend_rate(
            self.ewma_decode_tps,
            m.generated_tokens_total,
            self.last_generated_total,
            dt,
            alpha,
        );
        let next_prefill = blend_rate(
            self.ewma_prefill_tps,
            m.prefill_tokens_total,
            self.last_prefill_total,
            dt,
            alpha,
        );
        let next_reused = blend_rate(
            self.ewma_reused_tps,
            m.cache_reused_tokens_total,
            self.last_reused_total,
            dt,
            alpha,
        );

        let delta_lookups = m
            .cache_lookups_total
            .saturating_sub(self.last_cache_lookups_total);
        if delta_lookups > 0 {
            let delta_hits = m
                .cache_hits_total
                .saturating_sub(self.last_cache_hits_total)
                .min(delta_lookups);
            self.pending_cache_lookups = self.pending_cache_lookups.saturating_add(delta_lookups);
            self.pending_cache_hits = self.pending_cache_hits.saturating_add(delta_hits);
            self.last_cache_lookup_at = Some(now);
            if self.pending_cache_lookups >= RECENT_HIT_MIN_LOOKUPS {
                let inst_hit = (self.pending_cache_hits as f64 / self.pending_cache_lookups as f64)
                    .clamp(0.0, 1.0);
                self.recent_cache_hit_ratio = Some(match self.recent_cache_hit_ratio {
                    None => inst_hit,
                    Some(prev) => prev + 0.5 * (inst_hit - prev),
                });
                self.pending_cache_lookups = 0;
                self.pending_cache_hits = 0;
            }
        } else if let Some(last_lookup) = self.last_cache_lookup_at
            && now.saturating_duration_since(last_lookup).as_secs_f64() >= RECENT_HIT_STALE_SECS
        {
            self.recent_cache_hit_ratio = None;
            self.pending_cache_lookups = 0;
            self.pending_cache_hits = 0;
            self.last_cache_lookup_at = None;
        }

        let drop_tokens = self
            .last_cached_kv_tokens
            .saturating_sub(m.cached_kv_tokens);
        let min_drop = (self.last_cached_kv_tokens / 20).max(MIN_EVICTION_DROP_TOKENS);
        let significant_cache_eviction =
            drop_tokens >= min_drop && !self.recent_cache_hit_ratio.is_some_and(|r| r >= 0.70);
        let cache_exhausted =
            m.cached_kv_tokens == 0 && m.free_kv_tokens < MIN_EVICTION_DROP_TOKENS;
        let hit_collapsing = self.recent_cache_hit_ratio.is_some_and(|r| r < 0.25);
        let eviction_triggered = m.kv_cache_usage_ratio > 0.90
            && m.total_kv_tokens > 0
            && (significant_cache_eviction || hit_collapsing || cache_exhausted);

        if eviction_triggered {
            self.kv_eviction_pressure = true;
            self.eviction_hold_ticks = EVICTION_HOLD_TICKS;
        } else if m.kv_cache_usage_ratio < 0.85 || m.total_kv_tokens == 0 {
            self.kv_eviction_pressure = false;
            self.eviction_hold_ticks = 0;
        } else if self.eviction_hold_ticks > 0 {
            self.eviction_hold_ticks -= 1;
            self.kv_eviction_pressure = self.eviction_hold_ticks > 0;
        } else {
            self.kv_eviction_pressure = false;
        }

        let delta_rpc_count = m
            .handoff_rpc_seconds_count
            .saturating_sub(self.last_handoff_rpc_count);
        let delta_rpc_sum = (m.handoff_rpc_seconds_sum - self.last_handoff_rpc_sum).max(0.0);
        if delta_rpc_count > 0 && delta_rpc_sum.is_finite() {
            let inst_ms = (delta_rpc_sum / delta_rpc_count as f64) * 1000.0;
            self.ewma_handoff_rpc_ms = if self.ewma_handoff_rpc_ms == 0.0 {
                inst_ms
            } else {
                self.ewma_handoff_rpc_ms + 0.5 * (inst_ms - self.ewma_handoff_rpc_ms)
            };
        }

        // Track infrastructure handoff fallbacks (excluding normal VLM `unsupported_media`
        // fallbacks) and strict failures with a multi-tick hold window so broken PD decode
        // replicas do not flap back into rotation on the next quiet 500ms scrape.
        let raw_fb_delta = m
            .handoff_restore_fallback_total
            .saturating_sub(self.last_handoff_restore_fallback_total);
        let unsup_media_delta = m
            .handoff_fallback_unsupported_media_total
            .saturating_sub(self.last_handoff_fallback_unsupported_media_total);
        let infra_fb_delta = raw_fb_delta.saturating_sub(unsup_media_delta);
        if infra_fb_delta > 0 {
            self.recent_handoff_fallbacks = infra_fb_delta;
            self.handoff_fallback_hold_ticks = HANDOFF_ERROR_HOLD_TICKS;
        } else if self.handoff_fallback_hold_ticks > 0 {
            self.handoff_fallback_hold_ticks -= 1;
            if self.handoff_fallback_hold_ticks == 0 {
                self.recent_handoff_fallbacks = 0;
            }
        } else {
            self.recent_handoff_fallbacks = 0;
        }

        let strict_delta = m
            .handoff_restore_strict_failed_total
            .saturating_sub(self.last_handoff_restore_strict_failed_total);
        if strict_delta > 0 {
            self.recent_handoff_strict_failures = strict_delta;
            self.handoff_strict_hold_ticks = HANDOFF_ERROR_HOLD_TICKS;
        } else if self.handoff_strict_hold_ticks > 0 {
            self.handoff_strict_hold_ticks -= 1;
            if self.handoff_strict_hold_ticks == 0 {
                self.recent_handoff_strict_failures = 0;
            }
        } else {
            self.recent_handoff_strict_failures = 0;
        }

        self.last_at = Some(now);
        self.last_generated_total = m.generated_tokens_total;
        self.last_prefill_total = m.prefill_tokens_total;
        self.last_reused_total = m.cache_reused_tokens_total;
        self.last_cache_hits_total = m.cache_hits_total;
        self.last_cache_lookups_total = m.cache_lookups_total;
        self.last_cached_kv_tokens = m.cached_kv_tokens;
        self.last_handoff_restore_hit_total = m.handoff_restore_hit_total;
        self.last_handoff_restore_gpu_resident_total = m.handoff_restore_gpu_resident_total;
        self.last_handoff_restore_fallback_total = m.handoff_restore_fallback_total;
        self.last_handoff_restore_strict_failed_total = m.handoff_restore_strict_failed_total;
        self.last_handoff_fallback_unsupported_media_total =
            m.handoff_fallback_unsupported_media_total;
        self.last_handoff_rpc_sum = m.handoff_rpc_seconds_sum;
        self.last_handoff_rpc_count = m.handoff_rpc_seconds_count;
        if let Some(up) = cur_uptime {
            self.last_uptime_seconds = Some(up);
        }
        self.ewma_decode_tps = next_decode;
        self.ewma_prefill_tps = next_prefill;
        self.ewma_reused_tps = next_reused;

        RateUpdate {
            updated_rates: true,
            decode_tps: next_decode,
            prefill_tps: next_prefill,
            reused_tps: next_reused,
            handoff_rpc_avg_ms: self.ewma_handoff_rpc_ms,
            recent_handoff_fallbacks: self.recent_handoff_fallbacks,
            recent_handoff_strict_failures: self.recent_handoff_strict_failures,
            recent_cache_hit_ratio: self.recent_cache_hit_ratio,
            kv_eviction_pressure: self.kv_eviction_pressure,
            restarted: false,
        }
    }

    /// Clear live rates on outage while keeping restart baselines (`last_uptime_seconds`,
    /// monotonic token/cache counters) so a restarted backend is still detected immediately
    /// when it comes back online, while a non-restart recovery re-anchors cleanly.
    fn reset_live_rates(&mut self) {
        self.rate_baseline_valid = false;
        self.last_cache_lookup_at = None;
        self.ewma_decode_tps = 0.0;
        self.ewma_prefill_tps = 0.0;
        self.ewma_reused_tps = 0.0;
        self.ewma_handoff_rpc_ms = 0.0;
        self.recent_handoff_fallbacks = 0;
        self.handoff_fallback_hold_ticks = 0;
        self.recent_handoff_strict_failures = 0;
        self.handoff_strict_hold_ticks = 0;
        self.pending_cache_lookups = 0;
        self.pending_cache_hits = 0;
        self.recent_cache_hit_ratio = None;
        self.kv_eviction_pressure = false;
        self.eviction_hold_ticks = 0;
    }
}

fn blend_rate(prev_ewma: f64, current: u64, previous: u64, dt: f64, alpha: f64) -> f64 {
    match current.checked_sub(previous) {
        Some(delta) => {
            let inst = delta as f64 / dt;
            let blended = if prev_ewma == 0.0 && inst > 0.0 {
                inst
            } else {
                prev_ewma + alpha * (inst - prev_ewma)
            };
            if blended < 0.1 { 0.0 } else { blended }
        }
        None => 0.0,
    }
}

/// Wait-free atomic telemetry store per backend.
pub struct AtomicTelemetry {
    health: AtomicU8,
    consecutive_failures: AtomicU32,
    last_scrape_unix_ms: AtomicU64,
    scrape_seq: AtomicU64,
    max_concurrency: AtomicUsize,
    dispatched_total: AtomicU64,
    completions_total: AtomicU64,
    scrape_completions_baseline: AtomicU64,
    external_active_requests: AtomicU64,
    scraped: AtomicBool,
    active_requests: AtomicU64,
    pending_requests: AtomicU64,
    parked_requests: AtomicU64,
    swapped_requests: AtomicU64,
    free_request_slots: AtomicU64,
    http_inflight_requests: AtomicU64,
    http_request_capacity: AtomicU64,
    kv_cache_usage_ratio_bits: AtomicU64,
    free_kv_tokens: AtomicU64,
    total_kv_tokens: AtomicU64,
    cached_kv_tokens: AtomicU64,
    reserved_kv_pages: AtomicU64,
    sleeping: AtomicBool,
    preemptions_total: AtomicU64,
    recent_preemptions: AtomicU64,
    generated_tokens_total: AtomicU64,
    prefill_tokens_total: AtomicU64,
    generated_tokens_last_minute: AtomicU64,
    uptime_seconds_bits: AtomicU64,
    first_response_median_seconds_bits: AtomicU64,
    first_response_samples: AtomicU64,
    decode_tok_per_sec_bits: AtomicU64,
    prefill_tok_per_sec_bits: AtomicU64,
    reused_tok_per_sec_bits: AtomicU64,
    recent_cache_hit_ratio_bits: AtomicU64,
    has_recent_cache_hit: AtomicBool,
    kv_eviction_pressure: AtomicBool,
    restarts_total: AtomicU64,
    cache_hits_total: AtomicU64,
    cache_lookups_total: AtomicU64,
    cache_reused_tokens_total: AtomicU64,
    host_cache_inbound_waiting: AtomicU64,
    host_cache_pool_refusal_drops_total: AtomicU64,
    recent_host_cache_refusals: AtomicU64,
    handoff_restore_hit_total: AtomicU64,
    handoff_restore_gpu_resident_total: AtomicU64,
    handoff_restore_fallback_total: AtomicU64,
    handoff_restore_strict_failed_total: AtomicU64,
    handoff_fallback_rpc_failed_total: AtomicU64,
    handoff_fallback_claim_failed_total: AtomicU64,
    handoff_fallback_scope_mismatch_total: AtomicU64,
    handoff_fallback_unsupported_media_total: AtomicU64,
    handoff_rpc_seconds_sum_bits: AtomicU64,
    handoff_rpc_seconds_count: AtomicU64,
    recent_handoff_fallbacks: AtomicU64,
    recent_handoff_strict_failures: AtomicU64,
    handoff_rpc_avg_ms_bits: AtomicU64,
    disaggregated_decode: AtomicBool,
    rate_state: Mutex<TokenRateState>,
    models: RwLock<ModelsCache>,
    selene_scope: RwLock<Option<SeleneScopeInfo>>,
    adapters: RwLock<AdaptersCache>,
    raw_prometheus: RwLock<Option<String>>,
}

impl Default for AtomicTelemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl AtomicTelemetry {
    pub fn new() -> Self {
        Self {
            health: AtomicU8::new(HealthState::Healthy as u8),
            consecutive_failures: AtomicU32::new(0),
            last_scrape_unix_ms: AtomicU64::new(0),
            scrape_seq: AtomicU64::new(0),
            max_concurrency: AtomicUsize::new(0),
            dispatched_total: AtomicU64::new(0),
            completions_total: AtomicU64::new(0),
            scrape_completions_baseline: AtomicU64::new(0),
            external_active_requests: AtomicU64::new(0),
            scraped: AtomicBool::new(false),
            active_requests: AtomicU64::new(0),
            pending_requests: AtomicU64::new(0),
            parked_requests: AtomicU64::new(0),
            swapped_requests: AtomicU64::new(0),
            free_request_slots: AtomicU64::new(0),
            http_inflight_requests: AtomicU64::new(0),
            http_request_capacity: AtomicU64::new(0),
            kv_cache_usage_ratio_bits: AtomicU64::new(0.0f64.to_bits()),
            free_kv_tokens: AtomicU64::new(0),
            total_kv_tokens: AtomicU64::new(0),
            cached_kv_tokens: AtomicU64::new(0),
            reserved_kv_pages: AtomicU64::new(0),
            sleeping: AtomicBool::new(false),
            preemptions_total: AtomicU64::new(0),
            recent_preemptions: AtomicU64::new(0),
            generated_tokens_total: AtomicU64::new(0),
            prefill_tokens_total: AtomicU64::new(0),
            generated_tokens_last_minute: AtomicU64::new(0),
            uptime_seconds_bits: AtomicU64::new(0.0f64.to_bits()),
            first_response_median_seconds_bits: AtomicU64::new(0.0f64.to_bits()),
            first_response_samples: AtomicU64::new(0),
            decode_tok_per_sec_bits: AtomicU64::new(0.0f64.to_bits()),
            prefill_tok_per_sec_bits: AtomicU64::new(0.0f64.to_bits()),
            reused_tok_per_sec_bits: AtomicU64::new(0.0f64.to_bits()),
            recent_cache_hit_ratio_bits: AtomicU64::new(0.0f64.to_bits()),
            has_recent_cache_hit: AtomicBool::new(false),
            kv_eviction_pressure: AtomicBool::new(false),
            restarts_total: AtomicU64::new(0),
            cache_hits_total: AtomicU64::new(0),
            cache_lookups_total: AtomicU64::new(0),
            cache_reused_tokens_total: AtomicU64::new(0),
            host_cache_inbound_waiting: AtomicU64::new(0),
            host_cache_pool_refusal_drops_total: AtomicU64::new(0),
            recent_host_cache_refusals: AtomicU64::new(0),
            handoff_restore_hit_total: AtomicU64::new(0),
            handoff_restore_gpu_resident_total: AtomicU64::new(0),
            handoff_restore_fallback_total: AtomicU64::new(0),
            handoff_restore_strict_failed_total: AtomicU64::new(0),
            handoff_fallback_rpc_failed_total: AtomicU64::new(0),
            handoff_fallback_claim_failed_total: AtomicU64::new(0),
            handoff_fallback_scope_mismatch_total: AtomicU64::new(0),
            handoff_fallback_unsupported_media_total: AtomicU64::new(0),
            handoff_rpc_seconds_sum_bits: AtomicU64::new(0.0f64.to_bits()),
            handoff_rpc_seconds_count: AtomicU64::new(0),
            recent_handoff_fallbacks: AtomicU64::new(0),
            recent_handoff_strict_failures: AtomicU64::new(0),
            handoff_rpc_avg_ms_bits: AtomicU64::new(0.0f64.to_bits()),
            disaggregated_decode: AtomicBool::new(false),
            rate_state: Mutex::new(TokenRateState::default()),
            models: RwLock::new(ModelsCache::default()),
            selene_scope: RwLock::new(None),
            adapters: RwLock::new(AdaptersCache::default()),
            raw_prometheus: RwLock::new(None),
        }
    }

    #[inline]
    pub fn health(&self) -> HealthState {
        HealthState::from_u8(self.health.load(Ordering::Acquire))
    }

    pub fn set_health(&self, state: HealthState) {
        if state == HealthState::Unhealthy {
            self.clear_token_rates();
        }
        self.health.store(state as u8, Ordering::Release);
        if state != HealthState::Unhealthy {
            self.consecutive_failures.store(0, Ordering::Release);
        }
    }

    #[inline]
    pub fn completions_total(&self) -> u64 {
        self.completions_total.load(Ordering::Acquire)
    }

    #[inline]
    pub fn last_scrape_unix_ms(&self) -> u64 {
        self.last_scrape_unix_ms.load(Ordering::Acquire)
    }

    #[inline]
    pub fn restarts_total(&self) -> u64 {
        self.restarts_total.load(Ordering::Relaxed)
    }

    /// Allocate a monotonically increasing scrape sequence number before issuing
    /// an HTTP `/metrics` request so out-of-order concurrent scrapes cannot regress
    /// counters or trigger false-positive restarts.
    #[inline]
    pub fn begin_scrape(&self) -> u64 {
        self.scrape_seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    #[inline]
    pub fn record_router_dispatch(&self) -> u64 {
        self.dispatched_total.fetch_add(1, Ordering::AcqRel) + 1
    }

    #[inline]
    pub fn record_router_completion(&self) -> u64 {
        self.completions_total.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Apply freshly scraped `FlareMetrics` atomically using the current completion counter
    /// as baseline. Returns true if health transitioned.
    pub fn update_flare_metrics(&self, m: &FlareMetrics) -> bool {
        let baseline = self.completions_total();
        self.update_flare_metrics_with_baseline(m, baseline)
    }

    /// Apply freshly scraped `FlareMetrics` atomically along with the router completion
    /// counter captured *before* the scrape started. Returns true if health transitioned.
    pub fn update_flare_metrics_with_baseline(
        &self,
        m: &FlareMetrics,
        scrape_completions_baseline: u64,
    ) -> bool {
        self.update_flare_metrics_with_baseline_at(m, scrape_completions_baseline, Instant::now())
    }

    /// Deterministic timestamp variant of [`Self::update_flare_metrics_with_baseline`] for
    /// monotonic instant token-rate tracking and unit testing.
    pub fn update_flare_metrics_with_baseline_at(
        &self,
        m: &FlareMetrics,
        scrape_completions_baseline: u64,
        now: Instant,
    ) -> bool {
        self.update_flare_metrics_with_outcome_at(m, scrape_completions_baseline, now)
            .health_transitioned
    }

    /// Apply freshly scraped `FlareMetrics` atomically and return both health-transition
    /// and backend-restart signals (`flare_uptime_seconds` / monotonic counter reset).
    pub fn update_flare_metrics_with_outcome_at(
        &self,
        m: &FlareMetrics,
        scrape_completions_baseline: u64,
        now: Instant,
    ) -> ScrapeOutcome {
        let seq = self.begin_scrape();
        self.update_flare_metrics_with_seq_at(m, scrape_completions_baseline, seq, now)
    }

    /// Apply freshly scraped `FlareMetrics` ordered by `scrape_seq` (captured via
    /// [`Self::begin_scrape`] before the HTTP request). Stale out-of-order scrapes are
    /// ignored without mutating gauges, rates, or restart counters.
    pub fn update_flare_metrics_with_seq_at(
        &self,
        m: &FlareMetrics,
        scrape_completions_baseline: u64,
        scrape_seq: u64,
        now: Instant,
    ) -> ScrapeOutcome {
        let mut rate_guard = self.rate_state.lock().unwrap_or_else(|e| e.into_inner());
        if scrape_seq != 0 && scrape_seq < rate_guard.last_applied_scrape_seq {
            return ScrapeOutcome {
                health_transitioned: false,
                restarted: false,
                stale: true,
            };
        }
        if scrape_seq != 0 {
            rate_guard.last_applied_scrape_seq = scrape_seq;
        }

        let prev_preempt = self
            .preemptions_total
            .swap(m.preemptions_total, Ordering::AcqRel);
        let delta = m.preemptions_total.saturating_sub(prev_preempt);
        self.recent_preemptions.store(delta, Ordering::Release);

        let prev_refusals = self
            .host_cache_pool_refusal_drops_total
            .swap(m.host_cache_pool_refusal_drops_total, Ordering::AcqRel);
        let refusal_delta = m
            .host_cache_pool_refusal_drops_total
            .saturating_sub(prev_refusals);
        self.recent_host_cache_refusals
            .store(refusal_delta, Ordering::Release);
        self.host_cache_inbound_waiting
            .store(m.host_cache_inbound_waiting, Ordering::Release);

        self.handoff_restore_fallback_total
            .store(m.handoff_restore_fallback_total, Ordering::Release);
        self.handoff_restore_strict_failed_total
            .store(m.handoff_restore_strict_failed_total, Ordering::Release);
        self.handoff_restore_hit_total
            .store(m.handoff_restore_hit_total, Ordering::Release);
        self.handoff_restore_gpu_resident_total
            .store(m.handoff_restore_gpu_resident_total, Ordering::Release);
        self.handoff_fallback_rpc_failed_total
            .store(m.handoff_fallback_rpc_failed_total, Ordering::Release);
        self.handoff_fallback_claim_failed_total
            .store(m.handoff_fallback_claim_failed_total, Ordering::Release);
        self.handoff_fallback_scope_mismatch_total
            .store(m.handoff_fallback_scope_mismatch_total, Ordering::Release);
        self.handoff_fallback_unsupported_media_total.store(
            m.handoff_fallback_unsupported_media_total,
            Ordering::Release,
        );
        self.handoff_rpc_seconds_sum_bits.store(
            clean_f64(m.handoff_rpc_seconds_sum).to_bits(),
            Ordering::Release,
        );
        self.handoff_rpc_seconds_count
            .store(m.handoff_rpc_seconds_count, Ordering::Release);

        self.active_requests
            .store(m.active_requests, Ordering::Release);
        self.pending_requests
            .store(m.pending_requests, Ordering::Release);
        self.parked_requests
            .store(m.parked_requests, Ordering::Release);
        self.swapped_requests
            .store(m.swapped_requests, Ordering::Release);
        self.free_request_slots
            .store(m.free_request_slots, Ordering::Release);
        self.http_inflight_requests
            .store(m.http_inflight_requests, Ordering::Release);
        self.http_request_capacity
            .store(m.http_request_capacity, Ordering::Release);
        self.kv_cache_usage_ratio_bits
            .store(m.kv_cache_usage_ratio.to_bits(), Ordering::Release);
        self.free_kv_tokens
            .store(m.free_kv_tokens, Ordering::Release);
        self.total_kv_tokens
            .store(m.total_kv_tokens, Ordering::Release);
        self.cached_kv_tokens
            .store(m.cached_kv_tokens, Ordering::Release);
        self.reserved_kv_pages
            .store(m.reserved_kv_pages, Ordering::Release);
        self.sleeping.store(m.sleeping, Ordering::Release);
        self.generated_tokens_total
            .store(m.generated_tokens_total, Ordering::Release);
        self.prefill_tokens_total
            .store(m.prefill_tokens_total, Ordering::Release);
        self.generated_tokens_last_minute
            .store(m.generated_tokens_last_minute, Ordering::Release);
        self.uptime_seconds_bits
            .store(clean_f64(m.uptime_seconds).to_bits(), Ordering::Release);
        self.first_response_median_seconds_bits.store(
            clean_f64(m.first_response_median_seconds).to_bits(),
            Ordering::Release,
        );
        self.first_response_samples
            .store(m.first_response_samples, Ordering::Release);

        let upd = rate_guard.update(m, now);
        if upd.updated_rates {
            self.decode_tok_per_sec_bits
                .store(clean_f64(upd.decode_tps).to_bits(), Ordering::Release);
            self.prefill_tok_per_sec_bits
                .store(clean_f64(upd.prefill_tps).to_bits(), Ordering::Release);
            self.reused_tok_per_sec_bits
                .store(clean_f64(upd.reused_tps).to_bits(), Ordering::Release);
            self.handoff_rpc_avg_ms_bits.store(
                clean_f64(upd.handoff_rpc_avg_ms).to_bits(),
                Ordering::Release,
            );
            self.recent_handoff_fallbacks
                .store(upd.recent_handoff_fallbacks, Ordering::Release);
            self.recent_handoff_strict_failures
                .store(upd.recent_handoff_strict_failures, Ordering::Release);
            match upd.recent_cache_hit_ratio {
                Some(r) => {
                    self.recent_cache_hit_ratio_bits
                        .store(r.clamp(0.0, 1.0).to_bits(), Ordering::Release);
                    self.has_recent_cache_hit.store(true, Ordering::Release);
                }
                None => {
                    self.has_recent_cache_hit.store(false, Ordering::Release);
                }
            }
            self.kv_eviction_pressure
                .store(upd.kv_eviction_pressure, Ordering::Release);
        }
        if upd.restarted {
            self.restarts_total.fetch_add(1, Ordering::Relaxed);
            self.recent_handoff_fallbacks.store(0, Ordering::Release);
            self.recent_handoff_strict_failures
                .store(0, Ordering::Release);
        }
        let is_disagg = m.handoff_restore_hit_total > 0
            || m.handoff_restore_gpu_resident_total > 0
            || m.handoff_rpc_seconds_count > 0
            || m.handoff_restore_strict_failed_total > 0
            || m.handoff_restore_fallback_total > 0;
        self.disaggregated_decode
            .store(is_disagg, Ordering::Release);
        let restarted = upd.restarted;

        self.cache_hits_total
            .store(m.cache_hits_total, Ordering::Release);
        self.cache_lookups_total
            .store(m.cache_lookups_total, Ordering::Release);
        self.cache_reused_tokens_total
            .store(m.cache_reused_tokens_total, Ordering::Release);
        self.scraped.store(m.scraped, Ordering::Release);
        self.last_scrape_unix_ms
            .store(now_unix_ms(), Ordering::Release);
        self.consecutive_failures.store(0, Ordering::Release);
        let inflight_at_scrape = self
            .dispatched_total
            .load(Ordering::Acquire)
            .saturating_sub(scrape_completions_baseline);
        let external_active = m.active_requests.saturating_sub(inflight_at_scrape);
        self.external_active_requests
            .store(external_active, Ordering::Release);
        // Publish baseline AFTER active/slot/http counters so Acquire/Release pairing
        // guarantees any reader observing the new baseline also observes the new counters.
        self.scrape_completions_baseline
            .store(scrape_completions_baseline, Ordering::Release);

        let next = if m.sleeping {
            HealthState::Sleeping
        } else {
            HealthState::Healthy
        };
        let prev = HealthState::from_u8(self.health.swap(next as u8, Ordering::AcqRel));
        drop(rate_guard);
        ScrapeOutcome {
            health_transitioned: prev != next,
            restarted,
            stale: false,
        }
    }

    /// Mark a generic OpenAI backend (without `/metrics`) healthy after a successful probe.
    pub fn mark_generic_healthy(&self) -> bool {
        self.clear_token_rates();
        self.disaggregated_decode.store(false, Ordering::Release);
        self.update_selene_scope(None);
        self.update_adapters(AdaptersCache::default());
        self.scraped.store(false, Ordering::Release);
        self.sleeping.store(false, Ordering::Release);
        self.last_scrape_unix_ms
            .store(now_unix_ms(), Ordering::Release);
        self.consecutive_failures.store(0, Ordering::Release);
        let prev = HealthState::from_u8(
            self.health
                .swap(HealthState::Healthy as u8, Ordering::AcqRel),
        );
        prev != HealthState::Healthy
    }

    /// Increment consecutive poll failures and transition to `Unhealthy` once `threshold` is reached.
    pub fn record_poll_failure(&self, threshold: u32) -> bool {
        let fails = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
        if fails >= threshold.max(1) {
            self.clear_token_rates();
            let prev = HealthState::from_u8(
                self.health
                    .swap(HealthState::Unhealthy as u8, Ordering::AcqRel),
            );
            return prev != HealthState::Unhealthy;
        }
        false
    }

    /// Immediately mark backend unhealthy on a live upstream connection failure.
    pub fn mark_unhealthy_now(&self) {
        self.clear_token_rates();
        self.health
            .store(HealthState::Unhealthy as u8, Ordering::Release);
    }

    fn clear_token_rates(&self) {
        let mut rate_guard = self.rate_state.lock().unwrap_or_else(|e| e.into_inner());
        rate_guard.reset_live_rates();
        self.decode_tok_per_sec_bits
            .store(0.0f64.to_bits(), Ordering::Release);
        self.prefill_tok_per_sec_bits
            .store(0.0f64.to_bits(), Ordering::Release);
        self.reused_tok_per_sec_bits
            .store(0.0f64.to_bits(), Ordering::Release);
        self.handoff_rpc_avg_ms_bits
            .store(0.0f64.to_bits(), Ordering::Release);
        self.recent_handoff_fallbacks.store(0, Ordering::Release);
        self.recent_handoff_strict_failures
            .store(0, Ordering::Release);
        self.has_recent_cache_hit.store(false, Ordering::Release);
        self.kv_eviction_pressure.store(false, Ordering::Release);
    }

    /// Update cached `/v1/models` payload and auto-detect `flare.max_concurrency`.
    pub fn update_models(&self, payload: serde_json::Value) {
        let mut ids = Vec::new();
        let mut detected_conc = 0usize;
        if let Some(items) = payload.get("data").and_then(|v| v.as_array()) {
            for item in items {
                if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                    ids.push(id.to_owned());
                }
                if detected_conc == 0
                    && let Some(mc) = item
                        .get("flare")
                        .and_then(|f| f.get("max_concurrency"))
                        .and_then(|v| v.as_u64())
                {
                    detected_conc = mc as usize;
                }
            }
        }
        if detected_conc > 0 {
            self.max_concurrency.store(detected_conc, Ordering::Release);
        }
        if let Ok(mut guard) = self.models.write() {
            guard.raw_payload = Some(payload);
            guard.model_ids = ids;
        }
    }

    pub fn set_max_concurrency(&self, max_conc: usize) {
        self.max_concurrency.store(max_conc, Ordering::Release);
    }

    pub fn models_cache(&self) -> ModelsCache {
        self.models.read().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn update_selene_scope(&self, info: Option<SeleneScopeInfo>) {
        if let Ok(mut guard) = self.selene_scope.write() {
            *guard = info;
        }
    }

    pub fn selene_scope(&self) -> Option<SeleneScopeInfo> {
        self.selene_scope.read().ok().and_then(|g| g.clone())
    }

    pub fn update_adapters(&self, cache: AdaptersCache) {
        if let Ok(mut guard) = self.adapters.write() {
            *guard = cache;
        }
    }

    pub fn adapters_cache(&self) -> AdaptersCache {
        self.adapters.read().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn update_raw_prometheus(&self, text: String) {
        if let Ok(mut guard) = self.raw_prometheus.write() {
            *guard = Some(text);
        }
    }

    pub fn raw_prometheus(&self) -> Option<String> {
        self.raw_prometheus.read().ok().and_then(|g| g.clone())
    }

    pub fn serves_model(&self, model: &str) -> Option<bool> {
        let guard = self.models.read().ok()?;
        if guard.model_ids.is_empty() {
            return None;
        }
        Some(guard.model_ids.iter().any(|m| m == model))
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        // Load baseline BEFORE scraped gauges so Acquire/Release pairing with
        // `update_flare_metrics_with_baseline` ensures a new baseline is never paired
        // with older `active_requests`/`free_request_slots`/`http_inflight_requests`.
        let scrape_completions_baseline = self.scrape_completions_baseline.load(Ordering::Acquire);
        let completions_total = self.completions_total.load(Ordering::Acquire);
        TelemetrySnapshot {
            health: self.health(),
            consecutive_failures: self.consecutive_failures.load(Ordering::Acquire),
            last_scrape_unix_ms: self.last_scrape_unix_ms.load(Ordering::Acquire),
            max_concurrency: self.max_concurrency.load(Ordering::Acquire),
            recent_preemptions: self.recent_preemptions.load(Ordering::Acquire),
            recent_host_cache_refusals: self.recent_host_cache_refusals.load(Ordering::Acquire),
            recent_handoff_fallbacks: self.recent_handoff_fallbacks.load(Ordering::Acquire),
            recent_handoff_strict_failures: self
                .recent_handoff_strict_failures
                .load(Ordering::Acquire),
            handoff_rpc_avg_ms: f64::from_bits(
                self.handoff_rpc_avg_ms_bits.load(Ordering::Acquire),
            ),
            disaggregated_decode: self.disaggregated_decode.load(Ordering::Acquire),
            completions_total,
            scrape_completions_baseline,
            external_active_requests: self.external_active_requests.load(Ordering::Acquire),
            decode_tok_per_sec: f64::from_bits(
                self.decode_tok_per_sec_bits.load(Ordering::Acquire),
            ),
            prefill_tok_per_sec: f64::from_bits(
                self.prefill_tok_per_sec_bits.load(Ordering::Acquire),
            ),
            reused_tok_per_sec: f64::from_bits(
                self.reused_tok_per_sec_bits.load(Ordering::Acquire),
            ),
            recent_cache_hit_ratio: if self.has_recent_cache_hit.load(Ordering::Acquire) {
                Some(f64::from_bits(
                    self.recent_cache_hit_ratio_bits.load(Ordering::Acquire),
                ))
            } else {
                None
            },
            kv_eviction_pressure: self.kv_eviction_pressure.load(Ordering::Acquire),
            restarts_total: self.restarts_total.load(Ordering::Relaxed),
            flare: FlareMetrics {
                scraped: self.scraped.load(Ordering::Acquire),
                active_requests: self.active_requests.load(Ordering::Acquire),
                pending_requests: self.pending_requests.load(Ordering::Acquire),
                parked_requests: self.parked_requests.load(Ordering::Acquire),
                swapped_requests: self.swapped_requests.load(Ordering::Acquire),
                free_request_slots: self.free_request_slots.load(Ordering::Acquire),
                http_inflight_requests: self.http_inflight_requests.load(Ordering::Acquire),
                http_request_capacity: self.http_request_capacity.load(Ordering::Acquire),
                kv_cache_usage_ratio: f64::from_bits(
                    self.kv_cache_usage_ratio_bits.load(Ordering::Acquire),
                ),
                free_kv_tokens: self.free_kv_tokens.load(Ordering::Acquire),
                total_kv_tokens: self.total_kv_tokens.load(Ordering::Acquire),
                cached_kv_tokens: self.cached_kv_tokens.load(Ordering::Acquire),
                reserved_kv_pages: self.reserved_kv_pages.load(Ordering::Acquire),
                sleeping: self.sleeping.load(Ordering::Acquire),
                preemptions_total: self.preemptions_total.load(Ordering::Acquire),
                generated_tokens_total: self.generated_tokens_total.load(Ordering::Acquire),
                prefill_tokens_total: self.prefill_tokens_total.load(Ordering::Acquire),
                generated_tokens_last_minute: self
                    .generated_tokens_last_minute
                    .load(Ordering::Acquire),
                uptime_seconds: f64::from_bits(self.uptime_seconds_bits.load(Ordering::Acquire)),
                uptime_observed: false,
                first_response_median_seconds: f64::from_bits(
                    self.first_response_median_seconds_bits
                        .load(Ordering::Acquire),
                ),
                first_response_samples: self.first_response_samples.load(Ordering::Acquire),
                cache_hits_total: self.cache_hits_total.load(Ordering::Acquire),
                cache_lookups_total: self.cache_lookups_total.load(Ordering::Acquire),
                cache_reused_tokens_total: self.cache_reused_tokens_total.load(Ordering::Acquire),
                host_cache_inbound_waiting: self.host_cache_inbound_waiting.load(Ordering::Acquire),
                host_cache_pool_refusal_drops_total: self
                    .host_cache_pool_refusal_drops_total
                    .load(Ordering::Acquire),
                handoff_restore_hit_total: self.handoff_restore_hit_total.load(Ordering::Acquire),
                handoff_restore_gpu_resident_total: self
                    .handoff_restore_gpu_resident_total
                    .load(Ordering::Acquire),
                handoff_restore_fallback_total: self
                    .handoff_restore_fallback_total
                    .load(Ordering::Acquire),
                handoff_restore_strict_failed_total: self
                    .handoff_restore_strict_failed_total
                    .load(Ordering::Acquire),
                handoff_fallback_rpc_failed_total: self
                    .handoff_fallback_rpc_failed_total
                    .load(Ordering::Acquire),
                handoff_fallback_claim_failed_total: self
                    .handoff_fallback_claim_failed_total
                    .load(Ordering::Acquire),
                handoff_fallback_scope_mismatch_total: self
                    .handoff_fallback_scope_mismatch_total
                    .load(Ordering::Acquire),
                handoff_fallback_unsupported_media_total: self
                    .handoff_fallback_unsupported_media_total
                    .load(Ordering::Acquire),
                handoff_rpc_seconds_sum: f64::from_bits(
                    self.handoff_rpc_seconds_sum_bits.load(Ordering::Acquire),
                ),
                handoff_rpc_seconds_count: self.handoff_rpc_seconds_count.load(Ordering::Acquire),
            },
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Perform one `/metrics` + optional `/v1/models` poll against a single backend.
pub async fn poll_backend_once(
    client: &HttpClient,
    backend: &BackendNode,
    fetch_models: bool,
    unhealthy_threshold: u32,
    probe_timeout: Duration,
) {
    poll_backend_once_with_router(
        client,
        backend,
        None,
        fetch_models,
        unhealthy_threshold,
        probe_timeout,
    )
    .await;
}

/// Perform one `/metrics` + optional `/v1/models` poll against a single backend,
/// automatically clearing stale warm-prefix entries on `router` when a backend restart
/// is detected (`flare_uptime_seconds` drop or monotonic cache-counter reset).
pub async fn poll_backend_once_with_router(
    client: &HttpClient,
    backend: &BackendNode,
    router: Option<&Router>,
    fetch_models: bool,
    unhealthy_threshold: u32,
    probe_timeout: Duration,
) {
    let metrics_url = format!("{}/metrics", backend.url);
    let mut metrics_ok = false;
    let mut transitioned = false;
    let mut restarted = false;

    let scrape_seq = backend.telemetry.begin_scrape();
    let comp_before = backend.telemetry.completions_total();
    let prev_snap = router.map(|_| backend.telemetry.snapshot());
    if let Some((status, body)) = http_get_bytes(client, &metrics_url, "*/*", probe_timeout).await
        && status.is_success()
    {
        let text = String::from_utf8_lossy(&body);
        let parsed = parse_flare_metrics(&text);
        if parsed.scraped {
            let outcome = backend.telemetry.update_flare_metrics_with_seq_at(
                &parsed,
                comp_before,
                scrape_seq,
                Instant::now(),
            );
            if !outcome.stale {
                backend.telemetry.update_raw_prometheus(text.into_owned());
                transitioned = outcome.health_transitioned;
                restarted = outcome.restarted;
                if outcome.restarted
                    && let Some(r) = router
                {
                    r.on_backend_restarted(backend.index);
                }
                if let Some(r) = router
                    && r.backfill_queue_depth() > 0
                    && !backend.is_draining()
                    && backend.telemetry.health() == HealthState::Healthy
                {
                    let wake_slots = if transitioned {
                        (parsed.free_request_slots as usize).max(1)
                    } else if let Some(ref prev) = prev_snap {
                        let cur_ext = backend.telemetry.snapshot().external_active_requests;
                        let ext_freed =
                            prev.external_active_requests.saturating_sub(cur_ext) as usize;
                        let slot_unblocked =
                            if prev.flare.scraped && prev.flare.free_request_slots == 0 {
                                parsed.free_request_slots as usize
                            } else {
                                0
                            };
                        let http_unblocked = if prev.flare.scraped
                            && prev.flare.http_request_capacity > 0
                            && prev.flare.http_inflight_requests >= prev.flare.http_request_capacity
                            && parsed.http_request_capacity > 0
                        {
                            parsed
                                .http_request_capacity
                                .saturating_sub(parsed.http_inflight_requests)
                                as usize
                        } else {
                            0
                        };
                        ext_freed.max(slot_unblocked).max(http_unblocked)
                    } else {
                        0
                    };
                    if wake_slots > 0 {
                        r.notify_slots_available(wake_slots);
                    }
                }
            }
            metrics_ok = true;
        }
    }

    // Fetch `/v1/models`, `/v1/model/info` (Selene scope_id), and `/v1/adapters` (diffusion
    // adapter descriptors + active_cohort) on startup, health transitions, restarts, or refresh.
    if fetch_models || transitioned || restarted || !metrics_ok {
        let models_url = format!("{}/v1/models", backend.url);
        let mut models_ok = false;
        if let Some((status, body)) =
            http_get_bytes(client, &models_url, "*/*", probe_timeout).await
            && status.is_success()
        {
            if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&body) {
                backend.telemetry.update_models(json);
            }
            if !metrics_ok {
                let became_healthy = backend.telemetry.mark_generic_healthy();
                if became_healthy
                    && let Some(r) = router
                    && r.backfill_queue_depth() > 0
                    && !backend.is_draining()
                {
                    r.notify_slots_available(usize::MAX);
                }
            }
            models_ok = true;
        }

        if metrics_ok || models_ok {
            let model_info_url = format!("{}/v1/model/info", backend.url);
            if let Some((status, body)) =
                http_get_bytes(client, &model_info_url, "application/json", probe_timeout).await
            {
                if status.is_success()
                    && let Ok(json) = serde_json::from_slice::<serde_json::Value>(&body)
                {
                    backend
                        .telemetry
                        .update_selene_scope(parse_selene_scope_info(&json));
                } else if status == http::StatusCode::NOT_FOUND {
                    backend.telemetry.update_selene_scope(None);
                }
            }

            let adapters_url = format!("{}/v1/adapters", backend.url);
            let cohort_seq_before = backend.cohort_dispatch_seq();
            if let Some((status, body)) =
                http_get_bytes(client, &adapters_url, "application/json", probe_timeout).await
            {
                if status.is_success()
                    && let Ok(json) = serde_json::from_slice::<serde_json::Value>(&body)
                    && let Some(cache) = AdaptersCache::from_json(json)
                {
                    backend.telemetry.update_adapters(cache);
                    backend.sync_scraped_cohort(cohort_seq_before);
                } else if status == http::StatusCode::NOT_FOUND {
                    backend.telemetry.update_adapters(AdaptersCache::default());
                    backend.sync_scraped_cohort(cohort_seq_before);
                }
            }
            return;
        }

        // Final lightweight probe on `/health` for generic servers without `/v1/models`.
        let health_url = format!("{}/health", backend.url);
        if let Some((status, _)) = http_get_bytes(client, &health_url, "*/*", probe_timeout).await
            && status.is_success()
        {
            let became_healthy = backend.telemetry.mark_generic_healthy();
            if became_healthy
                && let Some(r) = router
                && r.backfill_queue_depth() > 0
                && !backend.is_draining()
            {
                r.notify_slots_available(usize::MAX);
            }
            return;
        }
        backend.telemetry.record_poll_failure(unhealthy_threshold);
    } else if !backend.telemetry.adapters_cache().descriptors.is_empty() {
        // Keep diffusion `active_cohort` fresh on every poll tick when adapters are attached.
        let adapters_url = format!("{}/v1/adapters", backend.url);
        let cohort_seq_before = backend.cohort_dispatch_seq();
        if let Some((status, body)) =
            http_get_bytes(client, &adapters_url, "application/json", probe_timeout).await
            && status.is_success()
            && let Ok(json) = serde_json::from_slice::<serde_json::Value>(&body)
            && let Some(cache) = AdaptersCache::from_json(json)
        {
            backend.telemetry.update_adapters(cache);
            backend.sync_scraped_cohort(cohort_seq_before);
        }
    }
}

/// Fetch raw UTF-8 text from an upstream backend endpoint with a custom `Accept` header.
pub async fn fetch_backend_text(
    client: &HttpClient,
    url: &str,
    accept: &str,
    timeout: Duration,
) -> Option<String> {
    let (status, bytes) = http_get_bytes(client, url, accept, timeout).await?;
    if !status.is_success() {
        return None;
    }
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

async fn http_get_bytes(
    client: &HttpClient,
    url: &str,
    accept: &str,
    timeout: Duration,
) -> Option<(http::StatusCode, Bytes)> {
    let req = Request::builder()
        .method("GET")
        .uri(url)
        .header("accept", accept)
        .body(Full::new(Bytes::new()))
        .ok()?;
    let resp = tokio::time::timeout(timeout, client.request(req))
        .await
        .ok()?
        .ok()?;
    let status = resp.status();
    let collected = tokio::time::timeout(timeout, resp.into_body().collect())
        .await
        .ok()?
        .ok()?;
    Some((status, collected.to_bytes()))
}

/// Spawn one background scraper task per backend with a static `unhealthy_threshold`.
pub fn spawn_scrapers(
    client: HttpClient,
    backends: Vec<Arc<BackendNode>>,
    interval: Duration,
    unhealthy_threshold: u32,
) -> Vec<JoinHandle<()>> {
    spawn_scrapers_live(
        client,
        backends,
        interval,
        Arc::new(AtomicU32::new(unhealthy_threshold)),
    )
}

/// Spawn one background scraper task per backend reading a live-reloadable `unhealthy_threshold`.
pub fn spawn_scrapers_live(
    client: HttpClient,
    backends: Vec<Arc<BackendNode>>,
    interval: Duration,
    unhealthy_threshold: Arc<AtomicU32>,
) -> Vec<JoinHandle<()>> {
    if interval.is_zero() {
        return Vec::new();
    }
    let probe_timeout = interval.clamp(Duration::from_millis(500), Duration::from_secs(3));
    let models_every_ticks: u64 = (5_000 / interval.as_millis().max(1) as u64).max(1);

    backends
        .into_iter()
        .map(|backend| {
            let client = client.clone();
            let threshold = Arc::clone(&unhealthy_threshold);
            tokio::spawn(async move {
                // Initial immediate poll with `/v1/models`.
                let thr = threshold.load(Ordering::Acquire);
                poll_backend_once(&client, &backend, true, thr, probe_timeout).await;
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await; // consume immediate first tick
                let mut tick_count: u64 = 0;
                loop {
                    ticker.tick().await;
                    tick_count = tick_count.wrapping_add(1);
                    let fetch_models = tick_count.is_multiple_of(models_every_ticks);
                    let thr = threshold.load(Ordering::Acquire);
                    poll_backend_once(&client, &backend, fetch_models, thr, probe_timeout).await;
                }
            })
        })
        .collect()
}

/// Spawn one background scraper task per backend for `router`, reading its live-reloadable
/// `unhealthy_threshold` and automatically clearing warm prefix entries on detected restarts.
pub fn spawn_scrapers_for_router(
    client: HttpClient,
    router: Arc<Router>,
    interval: Duration,
) -> Vec<JoinHandle<()>> {
    if interval.is_zero() {
        return Vec::new();
    }
    let probe_timeout = interval.clamp(Duration::from_millis(500), Duration::from_secs(3));
    let models_every_ticks: u64 = (5_000 / interval.as_millis().max(1) as u64).max(1);
    let threshold = router.unhealthy_threshold_atomic();

    router
        .backends()
        .iter()
        .cloned()
        .map(|backend| {
            let client = client.clone();
            let router = Arc::clone(&router);
            let threshold = Arc::clone(&threshold);
            tokio::spawn(async move {
                let thr = threshold.load(Ordering::Acquire);
                poll_backend_once_with_router(
                    &client,
                    &backend,
                    Some(&router),
                    true,
                    thr,
                    probe_timeout,
                )
                .await;
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                let mut tick_count: u64 = 0;
                loop {
                    ticker.tick().await;
                    tick_count = tick_count.wrapping_add(1);
                    let fetch_models = tick_count.is_multiple_of(models_every_ticks);
                    let thr = threshold.load(Ordering::Acquire);
                    poll_backend_once_with_router(
                        &client,
                        &backend,
                        Some(&router),
                        fetch_models,
                        thr,
                        probe_timeout,
                    )
                    .await;
                }
            })
        })
        .collect()
}
