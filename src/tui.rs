use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::time::Duration;

use bytes::Bytes;
use crossterm::cursor::{Hide, Show};
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use ratatui::Terminal;
use ratatui::backend::{CrosstermBackend, TestBackend};
use ratatui::buffer::{Buffer, CellDiffOption};
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Cell, Paragraph, Row, Table, Wrap};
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

/// Deserialized snapshot of `GET /status` (compatible with `v0.1.0` through `v0.4.0+`).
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

    pub fn active_kv_tokens(&self) -> u64 {
        if self.telemetry.total_kv_tokens == 0 {
            return 0;
        }
        let ratio = self.telemetry.kv_cache_usage_ratio.clamp(0.0, 1.0);
        (self.telemetry.total_kv_tokens as f64 * ratio).round() as u64
    }

    pub fn cache_hit_rate(&self) -> Option<f64> {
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
        self.telemetry.parked_requests > 0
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

/// Format `tok/s` cleanly.
pub fn format_tok_rate(rate: f64) -> String {
    if !rate.is_finite() || rate <= 0.05 {
        "0.0".to_owned()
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

/// Iris Prism RGB palette (automatically degrades to `Color::Reset` when `--no-color`).
#[derive(Debug, Clone, Copy)]
struct Palette {
    color: bool,
    cyan: Color,
    blue: Color,
    violet: Color,
    magenta: Color,
    amber: Color,
    orange: Color,
    emerald: Color,
    rose: Color,
    text: Color,
    dim: Color,
    border: Color,
    pill_fg: Color,
}

impl Palette {
    fn new(no_color: bool) -> Self {
        if no_color {
            Self {
                color: false,
                cyan: Color::Reset,
                blue: Color::Reset,
                violet: Color::Reset,
                magenta: Color::Reset,
                amber: Color::Reset,
                orange: Color::Reset,
                emerald: Color::Reset,
                rose: Color::Reset,
                text: Color::Reset,
                dim: Color::Reset,
                border: Color::Reset,
                pill_fg: Color::Reset,
            }
        } else {
            Self {
                color: true,
                cyan: Color::Rgb(56, 189, 248),     // #38bdf8
                blue: Color::Rgb(96, 165, 250),     // #60a5fa
                violet: Color::Rgb(192, 132, 252),  // #c084fc
                magenta: Color::Rgb(232, 121, 249), // #e879f9
                amber: Color::Rgb(251, 191, 36),    // #fbbf24
                orange: Color::Rgb(251, 146, 60),   // #fb923c
                emerald: Color::Rgb(52, 211, 153),  // #34d399
                rose: Color::Rgb(251, 113, 133),    // #fb7185
                text: Color::Rgb(241, 245, 249),    // #f1f5f9
                dim: Color::Rgb(148, 163, 184),     // #94a3b8
                border: Color::Rgb(71, 85, 105),    // #475569
                pill_fg: Color::Rgb(15, 23, 42),    // #0f172a
            }
        }
    }

    fn backend_accent(&self, idx: usize) -> Color {
        if !self.color {
            return Color::Reset;
        }
        const ACCENTS: [Color; 6] = [
            Color::Rgb(56, 189, 248),  // cyan
            Color::Rgb(192, 132, 252), // violet
            Color::Rgb(52, 211, 153),  // emerald
            Color::Rgb(251, 191, 36),  // amber
            Color::Rgb(96, 165, 250),  // blue
            Color::Rgb(251, 113, 133), // rose
        ];
        ACCENTS[idx % ACCENTS.len()]
    }

    fn prism_stop(&self, t: f64) -> Color {
        if !self.color {
            return Color::Reset;
        }
        const STOPS: [(u8, u8, u8); 5] = [
            (56, 189, 248),  // cyan #38bdf8
            (96, 165, 250),  // blue #60a5fa
            (232, 121, 249), // magenta #e879f9
            (251, 191, 36),  // amber #fbbf24
            (52, 211, 153),  // emerald #34d399
        ];
        let clamped = t.clamp(0.0, 1.0);
        let scaled = clamped * (STOPS.len() - 1) as f64;
        let idx = (scaled.floor() as usize).min(STOPS.len() - 2);
        let frac = scaled - idx as f64;
        let (r0, g0, b0) = STOPS[idx];
        let (r1, g1, b1) = STOPS[idx + 1];
        let lerp = |a: u8, b: u8| -> u8 { (a as f64 + (b as f64 - a as f64) * frac).round() as u8 };
        Color::Rgb(lerp(r0, r1), lerp(g0, g1), lerp(b0, b1))
    }

    fn pill(&self, text: String, bg: Color) -> Span<'static> {
        if self.color {
            Span::styled(
                format!(" {text} "),
                Style::default()
                    .fg(self.pill_fg)
                    .bg(bg)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::raw(format!("[{text}]"))
        }
    }

    fn bold(&self, fg: Color) -> Style {
        if self.color {
            Style::default().fg(fg).add_modifier(Modifier::BOLD)
        } else {
            Style::default().add_modifier(Modifier::BOLD)
        }
    }

    fn fg(&self, fg: Color) -> Style {
        if self.color {
            Style::default().fg(fg)
        } else {
            Style::default()
        }
    }

    fn dim_style(&self) -> Style {
        if self.color {
            Style::default().fg(self.dim)
        } else {
            Style::default()
        }
    }
}

/// Render the full Iris Prism dashboard into a ratatui `Frame`.
pub fn draw(frame: &mut ratatui::Frame<'_>, app: &TopApp) {
    let area = frame.area();
    if area.width < 20 || area.height < 8 {
        let msg = Paragraph::new("iris top: terminal too small")
            .alignment(Alignment::Center)
            .wrap(Wrap { trim: true });
        frame.render_widget(msg, area);
        return;
    }

    let pal = Palette::new(app.no_color);

    let header_height: u16 = if app.targets.len() > 1 { 4 } else { 3 };
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(header_height), Constraint::Min(5)])
        .split(area);

    render_header(frame, root[0], app, &pal);

    let Some(snap) = app.snapshot.as_ref() else {
        render_connecting(frame, root[1], app, &pal);
        return;
    };

    let body = root[1];
    let kpi_height: u16 = if body.height >= 18 { 5 } else { 4 };
    let backend_rows = snap.backends.len().clamp(1, 10) as u16;
    let ideal_table_height = backend_rows.saturating_add(3);
    let min_bottom_height: u16 = if body.height >= 20 { 8 } else { 6 };
    let max_table_height = body
        .height
        .saturating_sub(kpi_height)
        .saturating_sub(min_bottom_height)
        .max(4);
    let table_height = ideal_table_height.min(max_table_height).max(4);

    let sections = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(kpi_height),
            Constraint::Length(table_height),
            Constraint::Min(4),
        ])
        .split(body);

    render_kpi_cards(frame, sections[0], snap, app, &pal);
    render_backends_table(frame, sections[1], snap, app, &pal);
    render_bottom_panels(frame, sections[2], snap, app, &pal);
}

fn render_header(frame: &mut ratatui::Frame<'_>, area: Rect, app: &TopApp, pal: &Palette) {
    let multi = app.targets.len() > 1;
    let constraints: Vec<Constraint> = if multi {
        vec![
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ]
    } else {
        vec![
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ]
    };
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);

    // Line 1: Prismatic `✦ IRIS` logo, URL, policy/selene pills, uptime, live status badge.
    let mut left_spans: Vec<Span<'static>> = Vec::new();
    let logo_chars = ['✦', ' ', 'I', 'R', 'I', 'S'];
    for (i, ch) in logo_chars.iter().enumerate() {
        let t = i as f64 / (logo_chars.len() - 1) as f64;
        left_spans.push(Span::styled(ch.to_string(), pal.bold(pal.prism_stop(t))));
    }
    left_spans.push(Span::styled(
        format!(" v{} ", env!("CARGO_PKG_VERSION")),
        pal.dim_style(),
    ));
    left_spans.push(Span::styled(
        format!(" {} ", app.target_url),
        pal.bold(pal.text),
    ));

    if let Some(snap) = app.snapshot.as_ref() {
        let policy_name = if snap.policy.is_empty() {
            "unknown"
        } else {
            snap.policy.as_str()
        };
        let policy_color = match policy_name {
            "soft-pd" => pal.magenta,
            "prefix" => pal.cyan,
            "least-loaded" => pal.blue,
            _ => pal.violet,
        };
        left_spans.push(Span::raw(" "));
        left_spans.push(pal.pill(policy_name.to_owned(), policy_color));

        if snap.shared_selene {
            left_spans.push(Span::raw(" "));
            left_spans.push(pal.pill("shared-selene".to_owned(), pal.emerald));
        }

        if area.width >= 92 {
            left_spans.push(Span::styled(
                format!("  up {}", format_uptime(snap.uptime_s)),
                pal.fg(pal.dim),
            ));
        }
    }

    let status_span = if !app.connected {
        let err_hint = app
            .last_error
            .as_deref()
            .map(|e| format!(" ({})", truncate_chars(e, 26)))
            .unwrap_or_default();
        Span::styled(format!("● RECONNECTING{err_hint}"), pal.bold(pal.rose))
    } else if app.paused {
        Span::styled(
            format!("⏸ PAUSED {}ms", app.interval_ms),
            pal.bold(pal.amber),
        )
    } else {
        Span::styled(
            format!("● LIVE {}ms", app.interval_ms),
            pal.bold(pal.emerald),
        )
    };

    let line1_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Min(20),
            Constraint::Length(status_span.width() as u16 + 1),
        ])
        .split(rows[0]);
    frame.render_widget(Paragraph::new(Line::from(left_spans)), line1_cols[0]);
    frame.render_widget(
        Paragraph::new(Line::from(status_span)).alignment(Alignment::Right),
        line1_cols[1],
    );

    // Optional multi-cluster tab bar when polling >1 iris URL.
    let (keys_row, rule_row) = if multi {
        let mut tab_spans: Vec<Span<'static>> = vec![Span::styled(" Clusters: ", pal.dim_style())];
        for (i, t) in app.targets.iter().enumerate() {
            let (dot, dot_color, summary) = if !t.connected {
                let tag = if t.last_error.is_some() { "err" } else { "…" };
                ("●", pal.rose, tag.to_owned())
            } else if let Some(ref s) = t.snapshot {
                let drn = s.effective_draining_backends();
                let color = if s.healthy_backends == 0 {
                    pal.rose
                } else if drn > 0 || s.healthy_backends < s.total_backends {
                    pal.amber
                } else {
                    pal.emerald
                };
                let glyph = if drn > 0 { "◌" } else { "●" };
                (
                    glyph,
                    color,
                    format!("{}/{}", s.healthy_backends, s.total_backends),
                )
            } else {
                ("●", pal.dim, "…".to_owned())
            };
            let label = truncate_chars(&t.label, 18);
            if i == app.active_target {
                let pill_text = format!("{}:{} {}", i + 1, label, summary);
                tab_spans.push(pal.pill(pill_text, pal.cyan));
            } else {
                tab_spans.push(Span::styled(
                    format!(" {}:{}", i + 1, label),
                    pal.dim_style(),
                ));
                tab_spans.push(Span::styled(format!(" {dot}"), pal.bold(dot_color)));
                tab_spans.push(Span::styled(format!("{summary} "), pal.dim_style()));
            }
            if i + 1 < app.targets.len() {
                tab_spans.push(Span::raw(" "));
            }
        }
        frame.render_widget(Paragraph::new(Line::from(tab_spans)), rows[1]);
        (rows[2], rows[3])
    } else {
        (rows[1], rows[2])
    };

    // Compact hotkey legend + view/sort pills (tightened at < 94 cols so Tab switch stays visible).
    let view_label = if app.compact_mode { "compact" } else { "wide" };
    let narrow_keys = multi && area.width < 94;
    let mut keys_spans = if narrow_keys {
        vec![
            Span::styled(" [q]", pal.bold(pal.cyan)),
            Span::styled("quit ", pal.dim_style()),
            Span::styled("[p]", pal.bold(pal.amber)),
            Span::styled("pause ", pal.dim_style()),
            Span::styled("[r]", pal.bold(pal.violet)),
            Span::styled("rst ", pal.dim_style()),
            Span::styled("[+/-]", pal.bold(pal.emerald)),
            Span::styled("rate ", pal.dim_style()),
            Span::styled("[f]", pal.bold(pal.magenta)),
            Span::styled(format!("{view_label} "), pal.dim_style()),
            Span::styled("[s]", pal.bold(pal.blue)),
            Span::styled(format!("{} ", app.sort_mode.label()), pal.dim_style()),
            Span::styled("[Tab/1-9]", pal.bold(pal.cyan)),
            Span::styled("switch", pal.dim_style()),
        ]
    } else {
        let mut spans = vec![
            Span::styled(" [q]", pal.bold(pal.cyan)),
            Span::styled(" quit ", pal.dim_style()),
            Span::styled("[p/spc]", pal.bold(pal.amber)),
            Span::styled(" pause ", pal.dim_style()),
            Span::styled("[r]", pal.bold(pal.violet)),
            Span::styled(" reset ", pal.dim_style()),
            Span::styled("[+/-]", pal.bold(pal.emerald)),
            Span::styled(" rate ", pal.dim_style()),
            Span::styled("[f]", pal.bold(pal.magenta)),
            Span::styled(format!(" {view_label} "), pal.dim_style()),
            Span::styled("[s]", pal.bold(pal.blue)),
            Span::styled(format!(" sort:{}", app.sort_mode.label()), pal.dim_style()),
        ];
        if multi {
            spans.push(Span::styled(" [Tab/1-9]", pal.bold(pal.cyan)));
            spans.push(Span::styled(" switch", pal.dim_style()));
        }
        spans
    };
    if let Some(err) = app.last_error.as_deref()
        && !app.connected
        && area.width >= 100
    {
        keys_spans.push(Span::styled(
            format!("  │ err: {}", truncate_chars(err, 42)),
            pal.fg(pal.rose),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(keys_spans)), keys_row);

    // Full-width prismatic rainbow accent rule.
    let w = area.width as usize;
    let mut rule_spans = Vec::with_capacity(w);
    for i in 0..w {
        let t = if w <= 1 {
            0.0
        } else {
            i as f64 / (w - 1) as f64
        };
        rule_spans.push(Span::styled("━", pal.fg(pal.prism_stop(t))));
    }
    frame.render_widget(Paragraph::new(Line::from(rule_spans)), rule_row);
}

fn render_connecting(frame: &mut ratatui::Frame<'_>, area: Rect, app: &TopApp, pal: &Palette) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.cyan))
        .title(Span::styled(" ✦ Connecting to Iris ", pal.bold(pal.cyan)));
    let mut lines = vec![
        Line::from(""),
        Line::from(vec![
            Span::styled("Polling ", pal.dim_style()),
            Span::styled(format!("{}/status", app.target_url), pal.bold(pal.text)),
            Span::styled(format!(" every {} ms...", app.interval_ms), pal.dim_style()),
        ]),
    ];
    if let Some(err) = app.last_error.as_deref() {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            format!("Last error: {err}"),
            pal.bold(pal.rose),
        )));
    }
    if !app.once_mode {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            "Press q / Esc / Ctrl-C to exit.",
            pal.dim_style(),
        )));
    }
    let p = Paragraph::new(lines)
        .block(block)
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true });
    frame.render_widget(p, area);
}

fn render_kpi_cards(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(area);

    // Card 1: Fleet & Load
    let health_color = if snap.total_backends == 0 || snap.healthy_backends == 0 {
        pal.rose
    } else if snap.healthy_backends < snap.total_backends {
        pal.amber
    } else {
        pal.emerald
    };
    let active = snap.total_effective_active();
    let total_slots = snap.total_slots();
    let slot_ratio = if total_slots > 0 {
        (active as f64 / total_slots as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let slot_color = load_color(slot_ratio, pal);
    let bar_w = cols[0].width.saturating_sub(10).clamp(6, 20) as usize;
    let draining = snap.effective_draining_backends();
    let narrow_fleet = cols[0].width < 28;
    let fleet_line3 = if narrow_fleet && draining > 0 {
        vec![
            Span::styled("inf ", pal.dim_style()),
            Span::styled(
                snap.total_inflight_requests.to_string(),
                pal.bold(if snap.total_inflight_requests > 0 {
                    pal.cyan
                } else {
                    pal.dim
                }),
            ),
            Span::styled("·p ", pal.dim_style()),
            Span::styled(
                snap.total_pending().to_string(),
                pal.bold(if snap.total_pending() > 0 {
                    pal.amber
                } else {
                    pal.dim
                }),
            ),
            Span::styled("·drn ", pal.dim_style()),
            Span::styled(draining.to_string(), pal.bold(pal.amber)),
        ]
    } else {
        let mut spans = vec![
            Span::styled("inflight ", pal.dim_style()),
            Span::styled(
                snap.total_inflight_requests.to_string(),
                pal.bold(if snap.total_inflight_requests > 0 {
                    pal.cyan
                } else {
                    pal.dim
                }),
            ),
            Span::styled(" · pend ", pal.dim_style()),
            Span::styled(
                snap.total_pending().to_string(),
                pal.bold(if snap.total_pending() > 0 {
                    pal.amber
                } else {
                    pal.dim
                }),
            ),
        ];
        if draining > 0 {
            spans.push(Span::styled(" · drn ", pal.dim_style()));
            spans.push(Span::styled(draining.to_string(), pal.bold(pal.amber)));
        }
        spans
    };
    let fleet_lines = vec![
        Line::from(vec![
            Span::styled(
                format!("{}/{}", snap.healthy_backends, snap.total_backends),
                pal.bold(health_color),
            ),
            Span::styled(" up  ", pal.dim_style()),
            Span::styled(format!("{active}/{total_slots}"), pal.bold(slot_color)),
            Span::styled(" slots", pal.dim_style()),
        ]),
        gauge_line(slot_ratio, bar_w, slot_color, pal),
        Line::from(fleet_line3),
    ];
    let fleet_block = card_block("Fleet & Load", pal.emerald, pal);
    frame.render_widget(Paragraph::new(fleet_lines).block(fleet_block), cols[0]);

    // Card 2: Pure-VRAM KV Pool
    let kv_total = snap.total_kv_tokens();
    let kv_active = snap.total_active_kv_tokens();
    let kv_cached = snap.total_cached_kv_tokens();
    let kv_free = snap.total_free_kv_tokens();
    let kv_reused = snap.total_cache_reused_tokens();
    let kv_bar_w = cols[1].width.saturating_sub(4).clamp(8, 26) as usize;
    let kv_lines = vec![
        Line::from(vec![
            Span::styled(
                format!("{} tok", format_tokens(kv_total)),
                pal.bold(pal.violet),
            ),
            Span::styled(" · ", pal.dim_style()),
            Span::styled(
                format!("{} reused", format_tokens(kv_reused)),
                pal.bold(pal.emerald),
            ),
        ]),
        stacked_kv_bar(kv_active, kv_cached, kv_total, kv_bar_w, pal),
        Line::from(vec![
            Span::styled("■", pal.fg(pal.magenta)),
            Span::styled(format!("{} ", format_tokens(kv_active)), pal.dim_style()),
            Span::styled("▓", pal.fg(pal.blue)),
            Span::styled(format!("{} ", format_tokens(kv_cached)), pal.dim_style()),
            Span::styled("░", pal.fg(pal.emerald)),
            Span::styled(format_tokens(kv_free), pal.dim_style()),
        ]),
    ];
    let kv_block = card_block("Pure-VRAM KV Pool", pal.violet, pal);
    frame.render_widget(Paragraph::new(kv_lines).block(kv_block), cols[1]);

    // Card 3: Throughput & Prefill
    let tok_s = snap.total_tok_per_sec();
    let pf_tok_s = snap.total_prefill_tok_per_sec();
    let prefill = snap.total_inflight_prefill_tokens;
    let prefill_busy = snap.prefill_busy_threshold > 0 && prefill >= snap.prefill_busy_threshold;
    let prefill_span = if prefill_busy {
        Span::styled(
            format!("🔥 {} tok", format_tokens(prefill)),
            pal.bold(pal.orange),
        )
    } else if prefill > 0 {
        Span::styled(
            format!("{} tok", format_tokens(prefill)),
            pal.bold(pal.amber),
        )
    } else {
        Span::styled("0 tok", pal.dim_style())
    };
    let mut tp_line2 = vec![Span::styled("Prefill: ", pal.dim_style()), prefill_span];
    if pf_tok_s >= 1.0 {
        tp_line2.push(Span::styled(
            format!(" · {}/s", format_tok_rate(pf_tok_s)),
            pal.bold(pal.violet),
        ));
    }
    let tp_line3 = if let Some(ref ttft) = snap.ttft
        && ttft.window_samples > 0
    {
        let p50_color = if ttft.p50_ms < 250.0 {
            pal.emerald
        } else if ttft.p50_ms < 1000.0 {
            pal.amber
        } else {
            pal.rose
        };
        let p95_color = if ttft.p95_ms < 500.0 {
            pal.cyan
        } else if ttft.p95_ms < 2000.0 {
            pal.amber
        } else {
            pal.rose
        };
        if cols[2].width < 26 {
            Line::from(vec![
                Span::styled("TTFT ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p50_ms), pal.bold(p50_color)),
                Span::styled("/", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p95_ms), pal.bold(p95_color)),
            ])
        } else {
            Line::from(vec![
                Span::styled("TTFT ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p50_ms), pal.bold(p50_color)),
                Span::styled(" / p95 ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p95_ms), pal.bold(p95_color)),
            ])
        }
    } else {
        Line::from(vec![
            Span::styled("gen/m ", pal.dim_style()),
            Span::styled(
                format_tokens(snap.total_generated_last_minute()),
                pal.fg(pal.text),
            ),
            Span::styled(" · thr ", pal.dim_style()),
            Span::styled(format_tokens(snap.prefill_busy_threshold), pal.dim_style()),
        ])
    };
    let tp_lines = vec![
        Line::from(vec![
            Span::styled(
                format!("{} tok/s", format_tok_rate(tok_s)),
                pal.bold(pal.cyan),
            ),
            Span::styled(
                format!("  pk {}", format_tok_rate(app.history.peak_tok_per_sec)),
                pal.dim_style(),
            ),
        ]),
        Line::from(tp_line2),
        tp_line3,
    ];
    let tp_block = card_block("Throughput & Prefill", pal.cyan, pal);
    frame.render_widget(Paragraph::new(tp_lines).block(tp_block), cols[2]);

    // Card 4: Prefix Brain
    let hit_rate = snap.prefix_hit_rate.clamp(0.0, 1.0);
    let hit_color = if hit_rate >= 0.5 {
        pal.emerald
    } else if hit_rate >= 0.2 {
        pal.cyan
    } else {
        pal.amber
    };
    let lru_ratio = if snap.prefix_lru_capacity > 0 {
        (snap.prefix_lru_entries as f64 / snap.prefix_lru_capacity as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let pfx_bar_w = cols[3].width.saturating_sub(10).clamp(6, 20) as usize;
    let total_err = snap.total_errors();
    let mut mix_spans = vec![
        Span::styled(
            format!("H:{}", snap.total_prefix_hits),
            pal.bold(pal.emerald),
        ),
        Span::styled(" ", pal.dim_style()),
        Span::styled(
            format!("S:{}", snap.total_soft_pd_steers),
            pal.bold(pal.magenta),
        ),
        Span::styled(" ", pal.dim_style()),
        Span::styled(
            format!("L:{}", snap.total_least_loaded()),
            pal.bold(pal.blue),
        ),
    ];
    if total_err > 0 {
        mix_spans.push(Span::styled(" ", pal.dim_style()));
        mix_spans.push(Span::styled(format!("E:{total_err}"), pal.bold(pal.rose)));
    }
    let pfx_lines = vec![
        Line::from(vec![
            Span::styled(format!("{:.1}%", hit_rate * 100.0), pal.bold(hit_color)),
            Span::styled(" hit  ", pal.dim_style()),
            Span::styled(
                format!(
                    "LRU {}/{}",
                    format_tokens(snap.prefix_lru_entries as u64),
                    format_tokens(snap.prefix_lru_capacity as u64)
                ),
                pal.fg(if lru_ratio > 0.85 { pal.amber } else { pal.dim }),
            ),
        ]),
        gauge_line(hit_rate, pfx_bar_w, hit_color, pal),
        Line::from(mix_spans),
    ];
    let pfx_block = card_block("Prefix Brain", pal.amber, pal);
    frame.render_widget(Paragraph::new(pfx_lines).block(pfx_block), cols[3]);
}

fn card_block(title: &str, accent: Color, pal: &Palette) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(accent))
        .title(Span::styled(format!(" {title} "), pal.bold(accent)))
}

fn gauge_line(ratio: f64, width: usize, fill_color: Color, pal: &Palette) -> Line<'static> {
    let clamped = ratio.clamp(0.0, 1.0);
    let filled = (clamped * width as f64).round() as usize;
    let filled = filled.min(width);
    let empty = width.saturating_sub(filled);
    Line::from(vec![
        Span::styled("█".repeat(filled), pal.fg(fill_color)),
        Span::styled("░".repeat(empty), pal.fg(pal.border)),
        Span::styled(format!(" {:>4.0}%", clamped * 100.0), pal.fg(fill_color)),
    ])
}

fn stacked_kv_bar(
    active: u64,
    cached: u64,
    total: u64,
    width: usize,
    pal: &Palette,
) -> Line<'static> {
    if total == 0 || width == 0 {
        return Line::from(Span::styled("░".repeat(width), pal.fg(pal.border)));
    }
    let act_ratio = (active as f64 / total as f64).clamp(0.0, 1.0);
    let cch_ratio = (cached as f64 / total as f64).clamp(0.0, (1.0 - act_ratio).max(0.0));
    let mut act_w = (act_ratio * width as f64).round() as usize;
    if active > 0 && act_w == 0 {
        act_w = 1;
    }
    act_w = act_w.min(width);
    let mut cch_w = (cch_ratio * width as f64).round() as usize;
    if cached > 0 && cch_w == 0 && act_w < width {
        cch_w = 1;
    }
    cch_w = cch_w.min(width.saturating_sub(act_w));
    let free_w = width.saturating_sub(act_w + cch_w);

    Line::from(vec![
        Span::styled("█".repeat(act_w), pal.fg(pal.magenta)),
        Span::styled("▓".repeat(cch_w), pal.fg(pal.blue)),
        Span::styled("░".repeat(free_w), pal.fg(pal.emerald)),
    ])
}

fn load_color(ratio: f64, pal: &Palette) -> Color {
    if ratio > 0.85 {
        pal.rose
    } else if ratio > 0.60 {
        pal.amber
    } else {
        pal.emerald
    }
}

fn render_backends_table(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let wide = !app.compact_mode && area.width >= 112;

    let mut ordered: Vec<(usize, &BackendStatus)> = snap.backends.iter().enumerate().collect();
    match app.sort_mode {
        SortMode::Config => {}
        SortMode::Load => {
            ordered.sort_by(|(_, a), (_, b)| {
                b.effective_active()
                    .cmp(&a.effective_active())
                    .then_with(|| b.inflight_prefill_tokens.cmp(&a.inflight_prefill_tokens))
                    .then_with(|| a.id.cmp(&b.id))
            });
        }
        SortMode::Weight => {
            ordered.sort_by(|(_, a), (_, b)| {
                b.weight.total_cmp(&a.weight).then_with(|| a.id.cmp(&b.id))
            });
        }
        SortMode::Id => {
            ordered.sort_by(|(_, a), (_, b)| a.id.cmp(&b.id));
        }
    }

    let header_cells: Vec<Cell<'static>> = if wide {
        vec![
            Cell::from("Backend"),
            Cell::from("Wt"),
            Cell::from("Slots"),
            Cell::from("Prefill"),
            Cell::from("KV Pool (act/tot · cch)"),
            Cell::from("Cache%"),
            Cell::from("tok/s"),
            Cell::from("Mix (H/L/S)"),
            Cell::from("Alarms"),
        ]
    } else {
        vec![
            Cell::from("Backend"),
            Cell::from("Wt"),
            Cell::from("Slots"),
            Cell::from("Prefill"),
            Cell::from("KV"),
            Cell::from("Hit%"),
            Cell::from("tok/s"),
            Cell::from("Mix"),
            Cell::from("Alm"),
        ]
    };
    let header = Row::new(header_cells)
        .style(pal.bold(pal.cyan))
        .bottom_margin(0);

    let rows: Vec<Row<'static>> = ordered
        .iter()
        .map(|&(orig_idx, b)| {
            let accent = pal.backend_accent(orig_idx);
            let (dot, dot_color) = if b.draining {
                ("◌", pal.amber)
            } else {
                match b.health {
                    HealthState::Healthy => ("●", pal.emerald),
                    HealthState::Sleeping => ("◐", pal.amber),
                    HealthState::Unhealthy => ("●", pal.rose),
                }
            };
            let id_limit = if wide { 12 } else { 11 };
            let id_cell = Cell::from(Line::from(vec![
                Span::styled(format!("{dot} "), pal.bold(dot_color)),
                Span::styled(truncate_chars(&b.id, id_limit), pal.bold(accent)),
            ]));

            let wt_color = if b.weight > 1.0 + 1e-6 {
                pal.amber
            } else if (b.weight - 1.0).abs() <= 1e-6 {
                pal.cyan
            } else {
                pal.dim
            };
            let wt_cell = Cell::from(Span::styled(format_weight(b.weight), pal.bold(wt_color)));

            // Slots mini-bar
            let act = b.effective_active();
            let cap = b.slot_capacity();
            let slot_ratio = if cap > 0 {
                (act as f64 / cap as f64).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let s_color = load_color(slot_ratio, pal);
            let slots_cell = if wide {
                let bw = 5usize;
                let filled = ((slot_ratio * bw as f64).round() as usize).min(bw);
                Cell::from(Line::from(vec![
                    Span::styled("█".repeat(filled), pal.fg(s_color)),
                    Span::styled("░".repeat(bw - filled), pal.fg(pal.border)),
                    Span::styled(format!(" {act:>2}/{cap:<2}"), pal.bold(s_color)),
                ]))
            } else {
                Cell::from(Span::styled(format!("{act}/{cap}"), pal.bold(s_color)))
            };

            // Prefill badge
            let pf = b.inflight_prefill_tokens;
            let pf_busy = snap.prefill_busy_threshold > 0 && pf >= snap.prefill_busy_threshold;
            let pf_cell = if pf_busy {
                Cell::from(Span::styled(
                    format!("🔥 {}", format_tokens(pf)),
                    pal.bold(pal.orange),
                ))
            } else if pf > 0 {
                Cell::from(Span::styled(format_tokens(pf), pal.bold(pal.amber)))
            } else {
                Cell::from(Span::styled("—", pal.dim_style()))
            };

            // KV proportion bar + used/total + cached
            let kv_tot = b.telemetry.total_kv_tokens;
            let kv_act = b.active_kv_tokens();
            let kv_cch = b.telemetry.cached_kv_tokens;
            let kv_cell = if kv_tot == 0 {
                Cell::from(Span::styled("—", pal.dim_style()))
            } else if wide {
                let mut bar = stacked_kv_bar(kv_act, kv_cch, kv_tot, 5, pal);
                bar.spans.push(Span::styled(
                    format!(" {}/{} ", format_tokens(kv_act), format_tokens(kv_tot)),
                    pal.fg(pal.text),
                ));
                bar.spans.push(Span::styled(
                    format!("C:{}", format_tokens(kv_cch)),
                    pal.fg(pal.blue),
                ));
                Cell::from(bar)
            } else {
                let pct = (b.telemetry.kv_cache_usage_ratio.clamp(0.0, 1.0) * 100.0).round() as u64;
                let mut bar = stacked_kv_bar(kv_act, kv_cch, kv_tot, 4, pal);
                bar.spans
                    .push(Span::styled(format!(" {pct:>2}%"), pal.fg(pal.text)));
                Cell::from(bar)
            };

            // Cache hit %
            let cache_cell = match b.cache_hit_rate() {
                Some(r) => {
                    let c = if r >= 0.75 {
                        pal.emerald
                    } else if r >= 0.40 {
                        pal.cyan
                    } else {
                        pal.amber
                    };
                    Cell::from(Span::styled(format!("{:.0}%", r * 100.0), pal.bold(c)))
                }
                None => Cell::from(Span::styled("—", pal.dim_style())),
            };

            // tok/s
            let rate = b.tok_per_sec();
            let rate_cell = Cell::from(Span::styled(
                format_tok_rate(rate),
                if rate > 0.05 {
                    pal.bold(pal.cyan)
                } else {
                    pal.dim_style()
                },
            ));

            // Routing mix
            let mix_cell = if wide {
                Cell::from(Line::from(vec![
                    Span::styled(format!("H:{}", b.prefix_hits_total), pal.fg(pal.emerald)),
                    Span::raw(" "),
                    Span::styled(format!("L:{}", b.least_loaded_total), pal.fg(pal.blue)),
                    Span::raw(" "),
                    Span::styled(format!("S:{}", b.soft_pd_steers_total), pal.fg(pal.magenta)),
                ]))
            } else {
                Cell::from(Line::from(vec![
                    Span::styled(format!("{}", b.prefix_hits_total), pal.fg(pal.emerald)),
                    Span::styled("/", pal.dim_style()),
                    Span::styled(format!("{}", b.least_loaded_total), pal.fg(pal.blue)),
                    Span::styled("/", pal.dim_style()),
                    Span::styled(format!("{}", b.soft_pd_steers_total), pal.fg(pal.magenta)),
                ]))
            };

            // Pressure alarms
            let alarm_cell = format_alarm_cell(b, wide, pal);

            Row::new(vec![
                id_cell, wt_cell, slots_cell, pf_cell, kv_cell, cache_cell, rate_cell, mix_cell,
                alarm_cell,
            ])
        })
        .collect();

    let widths: Vec<Constraint> = if wide {
        vec![
            Constraint::Length(14),
            Constraint::Length(4),
            Constraint::Length(11),
            Constraint::Length(8),
            Constraint::Length(25),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(13),
            Constraint::Min(23),
        ]
    } else {
        vec![
            Constraint::Min(13),
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(9),
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(9),
            Constraint::Length(7),
        ]
    };

    let mode_tag = if wide { "wide" } else { "compact" };
    let title = format!(
        " Fleet Backends ({}) · {} · sort:{} ",
        snap.backends.len(),
        mode_tag,
        app.sort_mode.label()
    );
    let table = Table::new(rows, widths)
        .header(header)
        .column_spacing(1)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(pal.fg(pal.blue))
                .title(Span::styled(title, pal.bold(pal.blue))),
        );
    frame.render_widget(table, area);
}

fn format_alarm_cell(b: &BackendStatus, wide: bool, pal: &Palette) -> Cell<'static> {
    if !b.draining && !b.has_alarm() {
        return Cell::from(Span::styled(
            if wide { "✓ ok" } else { "✓" },
            pal.dim_style(),
        ));
    }
    let mut parts: Vec<Span<'static>> = Vec::new();
    let mut push_part = |label: String, color: Color| {
        if !parts.is_empty() {
            parts.push(Span::raw(" "));
        }
        parts.push(Span::styled(label, pal.bold(color)));
    };
    if b.draining {
        push_part(
            if wide {
                "DRAIN".to_owned()
            } else {
                "DRN".to_owned()
            },
            pal.amber,
        );
    }
    if b.telemetry.parked_requests > 0 {
        push_part(format!("pk:{}", b.telemetry.parked_requests), pal.amber);
    }
    if b.telemetry.swapped_requests > 0 {
        push_part(format!("sw:{}", b.telemetry.swapped_requests), pal.orange);
    }
    if b.telemetry.preemptions_total > 0 {
        push_part(format!("pr:{}", b.telemetry.preemptions_total), pal.rose);
    }
    let sel = b.selene_pressure();
    if sel > 0 {
        push_part(format!("sl:{sel}"), pal.magenta);
    }
    if b.errors_total > 0 {
        push_part(format!("e:{}", b.errors_total), pal.rose);
    }
    Cell::from(Line::from(parts))
}

fn render_bottom_panels(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    render_sparklines_panel(frame, cols[0], snap, app, pal);
    render_traffic_and_aliases_panel(frame, cols[1], snap, pal);
}

fn render_sparklines_panel(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let title = format!(
        " Live Activity ({}/{} samples) ",
        app.history.len(),
        HISTORY_LEN
    );
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.magenta))
        .title(Span::styled(title, pal.bold(pal.magenta)));
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width < 12 || inner.height < 3 {
        return;
    }

    let tok_now = snap.total_tok_per_sec();
    let act_now = snap.total_effective_active();
    let pf_now = snap.total_inflight_prefill_tokens;

    let metrics = [
        (
            "tok/s",
            format_tok_rate(tok_now),
            format!("pk {}", format_tok_rate(app.history.peak_tok_per_sec)),
            &app.history.tok_per_sec_x10,
            pal.cyan,
        ),
        (
            "active reqs",
            act_now.to_string(),
            format!("pk {}", app.history.peak_active_reqs),
            &app.history.active_reqs,
            pal.magenta,
        ),
        (
            "prefill tok",
            format_tokens(pf_now),
            format!("pk {}", format_tokens(app.history.peak_inflight_prefill)),
            &app.history.inflight_prefill,
            pal.amber,
        ),
    ];

    let mut lines: Vec<Line<'static>> = Vec::new();
    let two_line_per_metric = inner.height >= 6;
    if two_line_per_metric {
        let spark_w = (inner.width as usize).min(HISTORY_LEN);
        for (label, now_s, peak_s, data, color) in metrics {
            lines.push(Line::from(vec![
                Span::styled(format!("{label:<12} "), pal.bold(color)),
                Span::styled(format!("{now_s:<8}"), pal.bold(pal.text)),
                Span::styled(peak_s, pal.dim_style()),
            ]));
            lines.push(Line::from(Span::styled(
                render_sparkline(data, spark_w),
                pal.fg(color),
            )));
        }
    } else {
        // Ultra-compact single-line per metric for tiny terminals.
        let spark_w = inner.width.saturating_sub(20).clamp(6, HISTORY_LEN as u16) as usize;
        for (label, now_s, _peak_s, data, color) in metrics {
            lines.push(Line::from(vec![
                Span::styled(format!("{label:<11} "), pal.bold(color)),
                Span::styled(render_sparkline(data, spark_w), pal.fg(color)),
                Span::styled(format!(" {now_s}"), pal.bold(pal.text)),
            ]));
        }
    }

    frame.render_widget(Paragraph::new(lines), inner);
}

fn render_traffic_and_aliases_panel(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    pal: &Palette,
) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.cyan))
        .title(Span::styled(
            format!(" Traffic Share ({} reqs) & Aliases ", snap.total_routed),
            pal.bold(pal.cyan),
        ));
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width < 12 || inner.height < 2 {
        return;
    }

    let mut lines: Vec<Line<'static>> = Vec::new();
    let total = snap.total_routed;
    let label_w = (inner.width as usize / 3).clamp(8, 16);
    let stats_w = 14usize;
    let bar_w = (inner.width as usize)
        .saturating_sub(label_w + stats_w + 2)
        .clamp(4, 28);

    let max_backend_lines = inner
        .height
        .saturating_sub(if snap.aliases.is_empty() { 0 } else { 2 })
        .max(1) as usize;

    for (idx, b) in snap.backends.iter().take(max_backend_lines).enumerate() {
        let accent = pal.backend_accent(idx);
        let share = if total > 0 {
            (b.routed_total as f64 / total as f64).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let mut filled = ((share * bar_w as f64).round() as usize).min(bar_w);
        if b.routed_total > 0 && filled == 0 && bar_w > 0 {
            filled = 1;
        }
        let empty = bar_w.saturating_sub(filled);
        let name = truncate_chars(&b.id, label_w);
        lines.push(Line::from(vec![
            Span::styled(format!("{name:<label_w$} "), pal.bold(accent)),
            Span::styled("█".repeat(filled), pal.fg(accent)),
            Span::styled("░".repeat(empty), pal.fg(pal.border)),
            Span::styled(
                format!(" {:>4} ({:>4.1}%)", b.routed_total, share * 100.0),
                pal.fg(pal.text),
            ),
        ]));
    }

    // Alias pills section
    if lines.len() < inner.height as usize {
        if snap.aliases.is_empty() {
            lines.push(Line::from(Span::styled(
                "Aliases: (none configured)",
                pal.dim_style(),
            )));
        } else {
            for (i, a) in snap.aliases.iter().enumerate() {
                if lines.len() >= inner.height as usize {
                    break;
                }
                let pill_color = pal.backend_accent(i + 1);
                let targets = a.effective_targets();
                let target_str = if targets.is_empty() {
                    "*".to_owned()
                } else {
                    format!("[{}]", targets.join(", "))
                };
                let mut spans = vec![
                    pal.pill(a.alias.clone(), pill_color),
                    Span::styled(" → ", pal.bold(pal.amber)),
                    Span::styled(target_str, pal.fg(pal.text)),
                ];
                if !a.core_parameters.is_empty() {
                    let mut keys: Vec<&String> = a.core_parameters.keys().collect();
                    keys.sort();
                    let params: Vec<String> = keys
                        .into_iter()
                        .map(|k| format!("{k}={}", a.core_parameters[k]))
                        .collect();
                    spans.push(Span::styled(
                        format!(" {{{}}}", params.join(", ")),
                        pal.fg(pal.violet),
                    ));
                }
                lines.push(Line::from(spans));
            }
        }
    }

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), inner);
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 1 {
        return "…".to_owned();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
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

/// Render a single frame into a string (with 24-bit ANSI escapes when `!app.no_color`,
/// or pure plain UTF-8 text when `app.no_color`).
pub fn render_once_frame(app: &TopApp, width: u16, height: u16) -> String {
    let backend = TestBackend::new(width, height);
    let mut terminal = match Terminal::new(backend) {
        Ok(t) => t,
        Err(never) => match never {},
    };
    match terminal.draw(|f| draw(f, app)) {
        Ok(_) => {}
        Err(never) => match never {},
    }
    render_buffer_to_string(terminal.backend().buffer(), !app.no_color)
}

/// Convert a ratatui `Buffer` to an ANSI-colored or plain UTF-8 string.
pub fn render_buffer_to_string(buf: &Buffer, color: bool) -> String {
    let area = buf.area;
    let mut out = String::with_capacity(area.width as usize * area.height as usize * 4);

    for y in area.top()..area.bottom() {
        let mut last_non_space = area.left();
        for x in area.left()..area.right() {
            let cell = &buf[(x, y)];
            if cell.symbol() != " " || (color && cell.bg != Color::Reset) {
                last_non_space = x + 1;
            }
        }

        let mut cur_fg = Color::Reset;
        let mut cur_bg = Color::Reset;
        let mut cur_mod = Modifier::empty();
        let mut styled_open = false;

        for x in area.left()..last_non_space {
            let cell = &buf[(x, y)];
            if cell.diff_option == CellDiffOption::Skip {
                continue;
            }
            if color && (cell.fg != cur_fg || cell.bg != cur_bg || cell.modifier != cur_mod) {
                write_sgr(&mut out, cell.fg, cell.bg, cell.modifier);
                cur_fg = cell.fg;
                cur_bg = cell.bg;
                cur_mod = cell.modifier;
                styled_open =
                    cur_fg != Color::Reset || cur_bg != Color::Reset || !cur_mod.is_empty();
            }
            out.push_str(cell.symbol());
        }

        if color && styled_open {
            out.push_str("\x1b[0m");
        }
        out.push('\n');
    }

    out
}

fn write_sgr(out: &mut String, fg: Color, bg: Color, modifier: Modifier) {
    out.push_str("\x1b[0");
    if modifier.contains(Modifier::BOLD) {
        out.push_str(";1");
    }
    if modifier.contains(Modifier::DIM) {
        out.push_str(";2");
    }
    if modifier.contains(Modifier::ITALIC) {
        out.push_str(";3");
    }
    if modifier.contains(Modifier::UNDERLINED) {
        out.push_str(";4");
    }
    match fg {
        Color::Rgb(r, g, b) => {
            let _ = write!(out, ";38;2;{r};{g};{b}");
        }
        Color::Indexed(i) => {
            let _ = write!(out, ";38;5;{i}");
        }
        Color::Reset => {}
        other => {
            if let Some(code) = basic_fg_code(other) {
                let _ = write!(out, ";{code}");
            }
        }
    }
    match bg {
        Color::Rgb(r, g, b) => {
            let _ = write!(out, ";48;2;{r};{g};{b}");
        }
        Color::Indexed(i) => {
            let _ = write!(out, ";48;5;{i}");
        }
        Color::Reset => {}
        other => {
            if let Some(code) = basic_bg_code(other) {
                let _ = write!(out, ";{code}");
            }
        }
    }
    out.push('m');
}

fn basic_fg_code(c: Color) -> Option<u8> {
    match c {
        Color::Black => Some(30),
        Color::Red => Some(31),
        Color::Green => Some(32),
        Color::Yellow => Some(33),
        Color::Blue => Some(34),
        Color::Magenta => Some(35),
        Color::Cyan => Some(36),
        Color::Gray => Some(37),
        Color::DarkGray => Some(90),
        Color::LightRed => Some(91),
        Color::LightGreen => Some(92),
        Color::LightYellow => Some(93),
        Color::LightBlue => Some(94),
        Color::LightMagenta => Some(95),
        Color::LightCyan => Some(96),
        Color::White => Some(97),
        _ => None,
    }
}

fn basic_bg_code(c: Color) -> Option<u8> {
    basic_fg_code(c).map(|fg| fg + 10)
}

/// RAII guard guaranteeing raw mode and alternate screen are unconditionally restored.
struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        if let Err(e) = execute!(io::stdout(), EnterAlternateScreen, Hide) {
            let _ = disable_raw_mode();
            return Err(e);
        }
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = disable_raw_mode();
    }
}

fn install_panic_restore_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = disable_raw_mode();
        prev(info);
    }));
}

async fn poll_urls_parallel(
    client: HttpClient,
    urls: Vec<String>,
    timeout: Duration,
) -> Vec<Result<StatusSnapshot, String>> {
    let mut handles = Vec::with_capacity(urls.len());
    for url in urls {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            fetch_status(&client, &url, timeout).await
        }));
    }
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        match h.await {
            Ok(res) => out.push(res),
            Err(e) => out.push(Err(format!("poll task error: {e}"))),
        }
    }
    out
}

/// Entry point for `iris top`.
pub async fn run_top(cfg: TopConfig) -> Result<(), Box<dyn std::error::Error>> {
    let raw_urls = if cfg.urls.is_empty() {
        vec![DEFAULT_TOP_URL.to_owned()]
    } else {
        cfg.urls
    };
    let mut specs = Vec::with_capacity(raw_urls.len());
    for raw in &raw_urls {
        specs.push(parse_target_spec(raw)?);
    }

    let interval_ms = clamp_interval_ms(cfg.interval_ms);
    let no_color = resolve_no_color(cfg.no_color);
    let timeout = Duration::from_secs(3);
    let client = build_http_client(timeout);
    let mut app = TopApp::new_multi(specs, interval_ms, no_color);
    let target_urls: Vec<String> = app.targets.iter().map(|t| t.url.clone()).collect();

    if cfg.once {
        app.once_mode = true;
        let results = poll_urls_parallel(client.clone(), target_urls, timeout).await;
        let mut any_ok = false;
        let mut first_err: Option<String> = None;
        for (i, res) in results.into_iter().enumerate() {
            match res {
                Ok(snap) => {
                    any_ok = true;
                    app.apply_snapshot_for(i, snap);
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(format!(
                            "failed to fetch {}/status: {err}",
                            app.targets[i].url
                        ));
                    }
                    app.apply_error_for(i, err);
                }
            }
        }
        if !any_ok {
            return Err(first_err
                .unwrap_or_else(|| "failed to fetch status from target".to_owned())
                .into());
        }

        let mut stdout = io::stdout().lock();
        let multi = app.targets.len() > 1;
        for idx in 0..app.targets.len() {
            app.select_target(idx);
            let extra_rows = app
                .snapshot
                .as_ref()
                .map(|s| s.backends.len().clamp(1, 10) as u16)
                .unwrap_or(2);
            let header_extra = u16::from(multi);
            let ideal_height = (20 + extra_rows + header_extra).clamp(23, 34);
            let (width, height) = match crossterm::terminal::size() {
                Ok((w, h)) if w >= 80 && h >= 24 => (w.min(160), h.min(ideal_height)),
                _ => (124, ideal_height),
            };
            let rendered = render_once_frame(&app, width, height);
            if idx > 0 {
                stdout.write_all(b"\n")?;
            }
            stdout.write_all(rendered.as_bytes())?;
        }
        stdout.flush()?;
        return Ok(());
    }

    install_panic_restore_hook();
    let _guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut ui_tick = tokio::time::interval(Duration::from_millis(33));
    ui_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // Kick off the initial poll asynchronously so an unreachable target never blocks input/exit.
    let mut inflight_poll: Option<tokio::task::JoinHandle<Vec<Result<StatusSnapshot, String>>>> =
        Some(tokio::spawn(poll_urls_parallel(
            client.clone(),
            target_urls.clone(),
            timeout,
        )));
    let mut next_poll_at = tokio::time::Instant::now() + Duration::from_millis(app.interval_ms);

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        terminal.draw(|f| draw(f, &app))?;

        tokio::select! {
            _ = &mut ctrl_c => {
                break;
            }
            res = async {
                match inflight_poll.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            } => {
                inflight_poll = None;
                if let Ok(results) = res {
                    for (i, r) in results.into_iter().enumerate() {
                        match r {
                            Ok(snap) => app.apply_snapshot_for(i, snap),
                            Err(err) => app.apply_error_for(i, err),
                        }
                    }
                }
                next_poll_at = tokio::time::Instant::now() + Duration::from_millis(app.interval_ms);
            }
            _ = tokio::time::sleep_until(next_poll_at), if !app.paused && inflight_poll.is_none() => {
                inflight_poll = Some(tokio::spawn(poll_urls_parallel(
                    client.clone(),
                    target_urls.clone(),
                    timeout,
                )));
            }
            _ = ui_tick.tick() => {
                let mut should_quit = false;
                while event::poll(Duration::ZERO)? {
                    match event::read()? {
                        Event::Key(key) => {
                            let prev_interval = app.interval_ms;
                            let was_paused = app.paused;
                            if app.handle_key(key) {
                                should_quit = true;
                                break;
                            }
                            if app.interval_ms != prev_interval || (was_paused && !app.paused) {
                                next_poll_at = tokio::time::Instant::now()
                                    + Duration::from_millis(app.interval_ms.min(50));
                            }
                        }
                        Event::Resize(_, _) => {}
                        _ => {}
                    }
                }
                if should_quit {
                    break;
                }
            }
        }
    }

    if let Some(handle) = inflight_poll {
        handle.abort();
    }
    Ok(())
}
