use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};

use crate::metrics::{FlareMetrics, HealthState, HttpClient};
use crate::router::TtftSummary;

pub const DEFAULT_TOP_URL: &str = "http://127.0.0.1:8052";
pub const DEFAULT_INTERVAL_MS: u64 = 250;
pub const MIN_INTERVAL_MS: u64 = 100;
pub const MAX_INTERVAL_MS: u64 = 10_000;
pub const INTERACTIVE_MAX_INTERVAL_MS: u64 = 5_000;
pub const HISTORY_LEN: usize = 60;

const SPARK_CHARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const INTERVAL_STEPS_MS: [u64; 7] = [100, 150, 250, 500, 1_000, 2_000, 5_000];

/// Parsed target router specification (`url` or `label=url`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetSpec {
    pub label: String,
    pub url: String,
}

/// Configuration for `iris top`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopConfig {
    pub urls: Vec<String>,
    pub interval_ms: u64,
    pub once: bool,
    pub no_color: bool,
}

/// Parse an `iris top` target (`http://host:port`, `host:port`, or `label=http://host:port`).
pub fn parse_target_spec(raw: &str) -> Result<TargetSpec, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("target URL cannot be empty".to_owned());
    }
    let (explicit_label, url_raw) = if let Some((lhs, rhs)) = trimmed.split_once('=') {
        if !lhs.contains("://") && !lhs.contains('/') {
            let label = lhs.trim();
            if label.is_empty() {
                return Err(format!("empty target label in '{raw}'"));
            }
            (Some(label.to_owned()), rhs.trim())
        } else {
            (None, trimmed)
        }
    } else {
        (None, trimmed)
    };
    let url = normalize_target_url(url_raw)?;
    let label = match explicit_label {
        Some(l) => l,
        None => url
            .parse::<http::Uri>()
            .ok()
            .and_then(|u| u.authority().map(|a| a.as_str().to_owned()))
            .unwrap_or_else(|| url.clone()),
    };
    Ok(TargetSpec { label, url })
}

/// Normalize a user-supplied router URL (`http://host:port`, `http://host:port/`, or `host:port`).
pub fn normalize_target_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("target URL cannot be empty".to_owned());
    }
    if trimmed.starts_with("https://") {
        return Err(format!(
            "unsupported URL scheme in '{trimmed}': iris top uses plain HTTP/1.1 (`http://`)"
        ));
    }
    let with_scheme = if trimmed.starts_with("http://") {
        trimmed.to_owned()
    } else if trimmed.contains("://") {
        return Err(format!(
            "unsupported URL scheme in '{trimmed}': expected `http://host:port`"
        ));
    } else {
        format!("http://{trimmed}")
    };

    let mut cleaned = with_scheme.trim_end_matches('/').to_owned();
    for suffix in ["/proxy/status", "/status"] {
        if let Some(prefix) = cleaned.strip_suffix(suffix) {
            cleaned = prefix.trim_end_matches('/').to_owned();
        }
    }
    if !cleaned.starts_with("http://") {
        return Err(format!(
            "invalid target URL '{raw}': missing host (expected `http://host:port`)"
        ));
    }

    let uri: http::Uri = cleaned
        .parse()
        .map_err(|e| format!("invalid target URL '{raw}': {e}"))?;
    if uri.scheme_str() != Some("http")
        || uri.authority().is_none()
        || uri.host().unwrap_or("").is_empty()
    {
        return Err(format!(
            "invalid target URL '{raw}': missing host (expected `http://host:port`)"
        ));
    }
    Ok(cleaned)
}

/// Clamp polling interval to the supported `[100, 10000]` ms range.
pub fn clamp_interval_ms(ms: u64) -> u64 {
    ms.clamp(MIN_INTERVAL_MS, MAX_INTERVAL_MS)
}

/// Respect `--no-color` flag as well as the standard `NO_COLOR` environment variable.
pub fn resolve_no_color(flag_no_color: bool) -> bool {
    flag_no_color || std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty())
}

fn default_weight() -> f64 {
    1.0
}

/// Deserialized snapshot of `GET /status` (compatible with `v0.1.0` through `v0.5.0+`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusSnapshot {
    pub status: String,
    pub uptime_s: f64,
    pub policy: String,
    pub shared_selene: bool,
    pub max_prefix_imbalance: u64,
    pub prefill_busy_threshold: u64,
    pub healthy_backends: usize,
    pub draining_backends: usize,
    pub total_backends: usize,
    pub prefix_lru_entries: usize,
    pub prefix_lru_capacity: usize,
    pub total_inflight_requests: usize,
    pub total_inflight_prefill_tokens: u64,
    pub total_decode_tok_per_sec: Option<f64>,
    pub total_prefill_tok_per_sec: Option<f64>,
    pub total_reused_tok_per_sec: Option<f64>,
    pub total_routed: u64,
    pub total_prefix_hits: u64,
    pub prefix_hit_rate: f64,
    pub total_soft_pd_steers: u64,
    pub ttft: Option<TtftSummary>,
    pub aliases: Vec<AliasStatus>,
    pub backends: Vec<BackendStatus>,
}

/// Alias entry inside `/status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AliasStatus {
    pub alias: String,
    pub target_model: String,
    pub target_models: Vec<String>,
    pub core_parameters: HashMap<String, serde_json::Value>,
}

impl AliasStatus {
    pub fn effective_targets(&self) -> Vec<&str> {
        if !self.target_models.is_empty() {
            self.target_models.iter().map(String::as_str).collect()
        } else if !self.target_model.is_empty() {
            vec![self.target_model.as_str()]
        } else {
            Vec::new()
        }
    }
}

/// Per-backend entry inside `/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BackendStatus {
    pub id: String,
    pub url: String,
    #[serde(default = "default_weight")]
    pub weight: f64,
    pub health: HealthState,
    pub draining: bool,
    pub inflight_requests: usize,
    pub inflight_prefill_tokens: u64,
    pub decode_tok_per_sec: Option<f64>,
    pub prefill_tok_per_sec: Option<f64>,
    pub reused_tok_per_sec: Option<f64>,
    pub recent_cache_hit_ratio: Option<f64>,
    pub kv_eviction_pressure: bool,
    pub restarts_total: u64,
    pub routed_total: u64,
    pub prefix_hits_total: u64,
    pub soft_pd_steers_total: u64,
    pub least_loaded_total: u64,
    pub fallback_total: u64,
    pub failovers_total: u64,
    pub aborts_total: u64,
    pub errors_total: u64,
    pub max_concurrency: usize,
    pub models: Vec<String>,
    pub telemetry: FlareMetrics,
}

impl Default for BackendStatus {
    fn default() -> Self {
        Self {
            id: String::new(),
            url: String::new(),
            weight: 1.0,
            health: HealthState::Unhealthy,
            draining: false,
            inflight_requests: 0,
            inflight_prefill_tokens: 0,
            decode_tok_per_sec: None,
            prefill_tok_per_sec: None,
            reused_tok_per_sec: None,
            recent_cache_hit_ratio: None,
            kv_eviction_pressure: false,
            restarts_total: 0,
            routed_total: 0,
            prefix_hits_total: 0,
            soft_pd_steers_total: 0,
            least_loaded_total: 0,
            fallback_total: 0,
            failovers_total: 0,
            aborts_total: 0,
            errors_total: 0,
            max_concurrency: 0,
            models: Vec::new(),
            telemetry: FlareMetrics::default(),
        }
    }
}

impl BackendStatus {
    pub fn effective_active(&self) -> u64 {
        let inflight = self.inflight_requests as u64;
        if self.telemetry.scraped {
            self.telemetry.active_requests.max(inflight)
        } else {
            inflight
        }
    }

    pub fn slot_capacity(&self) -> u64 {
        if self.max_concurrency > 0 {
            self.max_concurrency as u64
        } else if self.telemetry.scraped {
            self.telemetry
                .active_requests
                .saturating_add(self.telemetry.free_request_slots)
        } else {
            0
        }
    }

    pub fn tok_per_sec(&self) -> f64 {
        if let Some(inst) = self.decode_tok_per_sec
            && inst.is_finite()
            && inst >= 0.0
        {
            inst
        } else {
            self.telemetry.generated_tokens_last_minute as f64 / 60.0
        }
    }

    pub fn prefill_tok_per_sec(&self) -> f64 {
        self.prefill_tok_per_sec
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0)
    }

    pub fn reused_tok_per_sec(&self) -> f64 {
        self.reused_tok_per_sec
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0)
    }

    pub fn active_kv_tokens(&self) -> u64 {
        if self.telemetry.total_kv_tokens == 0 {
            return 0;
        }
        let ratio = self.telemetry.kv_cache_usage_ratio.clamp(0.0, 1.0);
        (self.telemetry.total_kv_tokens as f64 * ratio).round() as u64
    }

    pub fn cache_hit_rate(&self) -> Option<f64> {
        if let Some(r) = self.recent_cache_hit_ratio
            && r.is_finite()
        {
            return Some(r.clamp(0.0, 1.0));
        }
        if self.telemetry.cache_lookups_total == 0 {
            None
        } else {
            Some(
                (self.telemetry.cache_hits_total as f64
                    / self.telemetry.cache_lookups_total as f64)
                    .clamp(0.0, 1.0),
            )
        }
    }

    pub fn selene_pressure(&self) -> u64 {
        self.telemetry
            .host_cache_inbound_waiting
            .saturating_add(self.telemetry.host_cache_pool_refusal_drops_total)
    }

    pub fn has_alarm(&self) -> bool {
        self.kv_eviction_pressure
            || self.telemetry.parked_requests > 0
            || self.telemetry.swapped_requests > 0
            || self.telemetry.preemptions_total > 0
            || self.selene_pressure() > 0
            || self.errors_total > 0
    }
}

impl StatusSnapshot {
    pub fn total_tok_per_sec(&self) -> f64 {
        if let Some(total) = self.total_decode_tok_per_sec
            && total.is_finite()
            && total >= 0.0
        {
            total
        } else {
            self.backends.iter().map(BackendStatus::tok_per_sec).sum()
        }
    }

    pub fn total_prefill_tok_per_sec(&self) -> f64 {
        if let Some(total) = self.total_prefill_tok_per_sec
            && total.is_finite()
            && total >= 0.0
        {
            total
        } else {
            self.backends
                .iter()
                .map(BackendStatus::prefill_tok_per_sec)
                .sum()
        }
    }

    pub fn total_reused_tok_per_sec(&self) -> f64 {
        if let Some(total) = self.total_reused_tok_per_sec
            && total.is_finite()
            && total >= 0.0
        {
            total
        } else {
            self.backends
                .iter()
                .map(BackendStatus::reused_tok_per_sec)
                .sum()
        }
    }

    pub fn effective_draining_backends(&self) -> usize {
        self.draining_backends
            .max(self.backends.iter().filter(|b| b.draining).count())
    }

    pub fn total_generated_last_minute(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.generated_tokens_last_minute)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_slots(&self) -> u64 {
        self.backends
            .iter()
            .map(BackendStatus::slot_capacity)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_effective_active(&self) -> u64 {
        self.backends
            .iter()
            .map(BackendStatus::effective_active)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_pending(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.pending_requests)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_kv_tokens(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.total_kv_tokens)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_active_kv_tokens(&self) -> u64 {
        self.backends
            .iter()
            .map(BackendStatus::active_kv_tokens)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_cached_kv_tokens(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.cached_kv_tokens)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_free_kv_tokens(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.free_kv_tokens)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_cache_reused_tokens(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.telemetry.cache_reused_tokens_total)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_least_loaded(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.least_loaded_total)
            .fold(0u64, u64::saturating_add)
    }

    pub fn total_errors(&self) -> u64 {
        self.backends
            .iter()
            .map(|b| b.errors_total)
            .fold(0u64, u64::saturating_add)
    }
}

/// 60-sample ring buffer backing the live activity sparklines.
#[derive(Debug, Clone, Default)]
pub struct MetricHistory {
    /// Stored at 10x scale (`0.1 tok/s` resolution) so low-rate activity renders smoothly.
    pub tok_per_sec_x10: VecDeque<u64>,
    pub active_reqs: VecDeque<u64>,
    pub inflight_prefill: VecDeque<u64>,
    pub peak_tok_per_sec: f64,
    pub peak_active_reqs: u64,
    pub peak_inflight_prefill: u64,
}

impl MetricHistory {
    pub fn push_snapshot(&mut self, snap: &StatusSnapshot) {
        let tok_s = snap.total_tok_per_sec();
        let tok_x10 = (tok_s * 10.0).round().max(0.0) as u64;
        let active = snap.total_effective_active();
        let prefill = snap.total_inflight_prefill_tokens;

        push_bounded(&mut self.tok_per_sec_x10, tok_x10, HISTORY_LEN);
        push_bounded(&mut self.active_reqs, active, HISTORY_LEN);
        push_bounded(&mut self.inflight_prefill, prefill, HISTORY_LEN);

        if tok_s > self.peak_tok_per_sec {
            self.peak_tok_per_sec = tok_s;
        }
        if active > self.peak_active_reqs {
            self.peak_active_reqs = active;
        }
        if prefill > self.peak_inflight_prefill {
            self.peak_inflight_prefill = prefill;
        }
    }

    pub fn reset(&mut self) {
        self.tok_per_sec_x10.clear();
        self.active_reqs.clear();
        self.inflight_prefill.clear();
        self.peak_tok_per_sec = 0.0;
        self.peak_active_reqs = 0;
        self.peak_inflight_prefill = 0;
    }

    pub fn len(&self) -> usize {
        self.tok_per_sec_x10.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tok_per_sec_x10.is_empty()
    }
}

fn push_bounded(buf: &mut VecDeque<u64>, value: u64, cap: usize) {
    if buf.len() >= cap {
        buf.pop_front();
    }
    buf.push_back(value);
}

/// Format token counts compactly with `K`, `M`, `B` suffixes.
pub fn format_tokens(n: u64) -> String {
    if n >= 1_000_000_000 {
        format!("{:.2}B", n as f64 / 1_000_000_000.0)
    } else if n >= 100_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000_000 {
        format!("{:.2}M", n as f64 / 1_000_000.0)
    } else if n >= 100_000 {
        format!("{:.0}K", n as f64 / 1_000.0)
    } else if n >= 1_000 {
        format!("{:.1}K", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}

/// Format `tok/s` cleanly (`42.5`, `1.25K`, `12.4K`, `1.50M`).
pub fn format_tok_rate(rate: f64) -> String {
    if !rate.is_finite() || rate <= 0.05 {
        "0.0".to_owned()
    } else if rate >= 1_000_000_000.0 {
        format!("{:.2}B", rate / 1_000_000_000.0)
    } else if rate >= 10_000_000.0 {
        format!("{:.1}M", rate / 1_000_000.0)
    } else if rate >= 1_000_000.0 {
        format!("{:.2}M", rate / 1_000_000.0)
    } else if rate >= 10_000.0 {
        format!("{:.1}K", rate / 1_000.0)
    } else if rate >= 1_000.0 {
        format!("{:.2}K", rate / 1_000.0)
    } else {
        format!("{rate:.1}")
    }
}

/// Format latency in milliseconds cleanly (`42.5ms`, `320ms`, `1.45s`).
pub fn format_latency_ms(ms: f64) -> String {
    if !ms.is_finite() || ms <= 0.0 {
        "—".to_owned()
    } else if ms >= 10_000.0 {
        format!("{:.1}s", ms / 1_000.0)
    } else if ms >= 1_000.0 {
        format!("{:.2}s", ms / 1_000.0)
    } else if ms >= 100.0 {
        format!("{ms:.0}ms")
    } else {
        format!("{ms:.1}ms")
    }
}

/// Format router uptime in compact human form.
pub fn format_uptime(secs: f64) -> String {
    let total = if secs.is_finite() && secs >= 0.0 {
        secs as u64
    } else {
        0
    };
    let days = total / 86_400;
    let hours = (total % 86_400) / 3_600;
    let mins = (total % 3_600) / 60;
    let s = total % 60;
    if days > 0 {
        format!("{days}d {hours:02}h")
    } else if hours > 0 {
        format!("{hours}h {mins:02}m")
    } else if mins > 0 {
        format!("{mins}m {s:02}s")
    } else {
        format!("{s}s")
    }
}

/// Format backend weight pill (`w=5` or `w=1.5`).
pub fn format_weight(weight: f64) -> String {
    if (weight - weight.round()).abs() < 1e-6 {
        format!("w={}", weight.round() as u64)
    } else {
        format!("w={weight:.1}")
    }
}

/// Render a bounded Unicode sparkline string of exact character width `width`.
pub fn render_sparkline(samples: &VecDeque<u64>, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let slice_len = samples.len().min(width);
    let skip = samples.len().saturating_sub(slice_len);
    let max_val = samples.iter().skip(skip).copied().max().unwrap_or(0);

    let mut out = String::with_capacity(width * 3);
    for _ in 0..(width - slice_len) {
        out.push('·');
    }
    for &v in samples.iter().skip(skip) {
        if v == 0 || max_val == 0 {
            out.push(SPARK_CHARS[0]);
        } else {
            let scaled = ((v as f64 / max_val as f64) * 7.0).round() as usize;
            out.push(SPARK_CHARS[scaled.min(7)]);
        }
    }
    out
}

/// Backend table sort order toggled via `s`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortMode {
    Config,
    Load,
    Weight,
    Id,
}

impl SortMode {
    pub fn next(self) -> Self {
        match self {
            Self::Config => Self::Load,
            Self::Load => Self::Weight,
            Self::Weight => Self::Id,
            Self::Id => Self::Config,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Config => "order",
            Self::Load => "load",
            Self::Weight => "weight",
            Self::Id => "id",
        }
    }
}

/// Per-cluster state retained across tab switches in multi-URL `iris top`.
#[derive(Debug, Clone)]
pub struct TargetState {
    pub label: String,
    pub url: String,
    pub snapshot: Option<StatusSnapshot>,
    pub connected: bool,
    pub last_error: Option<String>,
    pub poll_count: u64,
    pub history: MetricHistory,
}

impl TargetState {
    pub fn new(spec: TargetSpec) -> Self {
        Self {
            label: spec.label,
            url: spec.url,
            snapshot: None,
            connected: false,
            last_error: None,
            poll_count: 0,
            history: MetricHistory::default(),
        }
    }

    pub fn apply_snapshot(&mut self, snap: StatusSnapshot) {
        self.history.push_snapshot(&snap);
        self.snapshot = Some(snap);
        self.connected = true;
        self.last_error = None;
        self.poll_count = self.poll_count.saturating_add(1);
    }

    pub fn apply_error(&mut self, err: String) {
        self.connected = false;
        self.last_error = Some(err);
    }
}

/// Live dashboard application state (supports single or multi-URL cluster switching).
#[derive(Debug, Clone)]
pub struct TopApp {
    pub target_url: String,
    pub interval_ms: u64,
    pub no_color: bool,
    pub paused: bool,
    pub compact_mode: bool,
    pub sort_mode: SortMode,
    pub snapshot: Option<StatusSnapshot>,
    pub connected: bool,
    pub last_error: Option<String>,
    pub poll_count: u64,
    pub history: MetricHistory,
    pub targets: Vec<TargetState>,
    pub active_target: usize,
    pub once_mode: bool,
}

impl TopApp {
    pub fn new(target_url: String, interval_ms: u64, no_color: bool) -> Self {
        let label = target_url
            .parse::<http::Uri>()
            .ok()
            .and_then(|u| u.authority().map(|a| a.as_str().to_owned()))
            .unwrap_or_else(|| target_url.clone());
        Self::new_multi(
            vec![TargetSpec {
                label,
                url: target_url,
            }],
            interval_ms,
            no_color,
        )
    }

    pub fn new_multi(specs: Vec<TargetSpec>, interval_ms: u64, no_color: bool) -> Self {
        let targets: Vec<TargetState> = if specs.is_empty() {
            vec![TargetState::new(TargetSpec {
                label: "127.0.0.1:8052".to_owned(),
                url: DEFAULT_TOP_URL.to_owned(),
            })]
        } else {
            specs.into_iter().map(TargetState::new).collect()
        };
        let target_url = targets[0].url.clone();
        Self {
            target_url,
            interval_ms: clamp_interval_ms(interval_ms),
            no_color,
            paused: false,
            compact_mode: false,
            sort_mode: SortMode::Config,
            snapshot: None,
            connected: false,
            last_error: None,
            poll_count: 0,
            history: MetricHistory::default(),
            targets,
            active_target: 0,
            once_mode: false,
        }
    }

    fn load_active_from_slot(&mut self) {
        if let Some(slot) = self.targets.get(self.active_target) {
            self.target_url = slot.url.clone();
            self.snapshot = slot.snapshot.clone();
            self.connected = slot.connected;
            self.last_error = slot.last_error.clone();
            self.poll_count = slot.poll_count;
            self.history = slot.history.clone();
        }
    }

    pub fn apply_snapshot(&mut self, snap: StatusSnapshot) {
        self.apply_snapshot_for(self.active_target, snap);
    }

    pub fn apply_snapshot_for(&mut self, idx: usize, snap: StatusSnapshot) {
        if let Some(slot) = self.targets.get_mut(idx) {
            slot.apply_snapshot(snap);
            if idx == self.active_target {
                self.load_active_from_slot();
            }
        }
    }

    pub fn apply_error(&mut self, err: String) {
        self.apply_error_for(self.active_target, err);
    }

    pub fn apply_error_for(&mut self, idx: usize, err: String) {
        if let Some(slot) = self.targets.get_mut(idx) {
            slot.apply_error(err);
            if idx == self.active_target {
                self.load_active_from_slot();
            }
        }
    }

    pub fn select_target(&mut self, idx: usize) {
        if idx < self.targets.len() && idx != self.active_target {
            self.active_target = idx;
            self.load_active_from_slot();
        }
    }

    pub fn next_target(&mut self) {
        if self.targets.len() > 1 {
            let next = (self.active_target + 1) % self.targets.len();
            self.select_target(next);
        }
    }

    pub fn prev_target(&mut self) {
        if self.targets.len() > 1 {
            let prev = (self.active_target + self.targets.len() - 1) % self.targets.len();
            self.select_target(prev);
        }
    }

    pub fn step_faster(&mut self) {
        if let Some(&next) = INTERVAL_STEPS_MS
            .iter()
            .rev()
            .find(|&&v| v < self.interval_ms)
        {
            self.interval_ms = next;
        } else {
            self.interval_ms = MIN_INTERVAL_MS;
        }
    }

    pub fn step_slower(&mut self) {
        if let Some(&next) = INTERVAL_STEPS_MS.iter().find(|&&v| v > self.interval_ms) {
            self.interval_ms = next;
        } else {
            self.interval_ms = INTERACTIVE_MAX_INTERVAL_MS;
        }
    }

    /// Process a key event. Returns `true` when the user requested exit.
    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        if key.kind != KeyEventKind::Press {
            return false;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            return true;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('Q') | KeyCode::Esc => return true,
            KeyCode::Tab | KeyCode::Char(']') => {
                self.next_target();
            }
            KeyCode::BackTab | KeyCode::Char('[') => {
                self.prev_target();
            }
            KeyCode::Char(c @ '1'..='9') => {
                let idx = (c as usize) - ('1' as usize);
                self.select_target(idx);
            }
            KeyCode::Char('p') | KeyCode::Char('P') | KeyCode::Char(' ') => {
                self.paused = !self.paused;
            }
            KeyCode::Char('r') | KeyCode::Char('R') => {
                if let Some(slot) = self.targets.get_mut(self.active_target) {
                    slot.history.reset();
                    if let Some(ref snap) = slot.snapshot {
                        slot.history.push_snapshot(snap);
                    }
                }
                self.load_active_from_slot();
            }
            KeyCode::Char('+') | KeyCode::Char('=') => {
                self.step_faster();
            }
            KeyCode::Char('-') | KeyCode::Char('_') => {
                self.step_slower();
            }
            KeyCode::Char('f') | KeyCode::Char('F') => {
                self.compact_mode = !self.compact_mode;
            }
            KeyCode::Char('s') | KeyCode::Char('S') => {
                self.sort_mode = self.sort_mode.next();
            }
            _ => {}
        }
        false
    }
}

/// Build a lightweight HTTP/1.1 client reusing `hyper` + `hyper-util`.
pub fn build_http_client(timeout: Duration) -> HttpClient {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    connector.set_connect_timeout(Some(timeout));
    Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(4)
        .pool_idle_timeout(Duration::from_secs(30))
        .build(connector)
}

/// Fetch one `/status` JSON snapshot from a running `iris` instance.
pub async fn fetch_status(
    client: &HttpClient,
    base_url: &str,
    timeout: Duration,
) -> Result<StatusSnapshot, String> {
    let url = format!("{base_url}/status");
    let req = Request::builder()
        .method("GET")
        .uri(&url)
        .header("accept", "application/json")
        .body(Full::new(Bytes::new()))
        .map_err(|e| format!("request build error: {e}"))?;

    let resp = tokio::time::timeout(timeout, client.request(req))
        .await
        .map_err(|_| format!("timeout after {}ms", timeout.as_millis()))?
        .map_err(|e| format!("connect error: {e}"))?;

    let status = resp.status();
    let collected = tokio::time::timeout(timeout, resp.into_body().collect())
        .await
        .map_err(|_| "body read timeout".to_owned())?
        .map_err(|e| format!("body read error: {e}"))?;
    let body = collected.to_bytes();

    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }

    serde_json::from_slice::<StatusSnapshot>(&body)
        .map_err(|e| format!("invalid /status JSON: {e}"))
}
