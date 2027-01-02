use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::ValueEnum;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use http::header::{ACCEPT, AUTHORIZATION, HeaderValue};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};

use crate::metrics::{FlareMetrics, HealthState, HttpClient};
use crate::router::{BackfillQueueStatus, RequestPriority, TtftSummary, validate_backend_id};

pub const DEFAULT_TOP_URL: &str = "http://127.0.0.1:8052";
pub const DEFAULT_INTERVAL_MS: u64 = 250;
pub const MIN_INTERVAL_MS: u64 = 100;
pub const MAX_INTERVAL_MS: u64 = 10_000;
pub const INTERACTIVE_MAX_INTERVAL_MS: u64 = 5_000;
pub const HISTORY_LEN: usize = 60;
pub const GRAPH_WINDOW_SECS: f64 = 120.0;
pub const MAX_GRAPH_POINTS: usize = 1_200;

const SPARK_CHARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const INTERVAL_STEPS_MS: [u64; 7] = [100, 150, 250, 500, 1_000, 2_000, 5_000];

/// Parsed target router specification (`url`, `label=url`, or `label=url,admin=admin_url`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetSpec {
    pub label: String,
    pub url: String,
    pub admin_url: Option<String>,
}

/// Color theme for `iris top` (`slate` toned-down default; cycle live with `t`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum TopTheme {
    /// Toned-down dark slate with calm uniform borders and semantic status accents (default).
    #[default]
    Slate,
    /// Cool muted arctic Nordic palette.
    Nord,
    /// Warm retro amber/gold terminal palette.
    Amber,
    /// High-contrast grayscale monochrome (zero chroma).
    #[value(alias = "monochrome")]
    Mono,
    /// Full vibrant multi-color Iris Prism rainbow theme.
    #[value(alias = "rainbow")]
    Prism,
}

impl TopTheme {
    pub fn next(self) -> Self {
        match self {
            Self::Slate => Self::Nord,
            Self::Nord => Self::Amber,
            Self::Amber => Self::Mono,
            Self::Mono => Self::Prism,
            Self::Prism => Self::Slate,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Slate => "slate",
            Self::Nord => "nord",
            Self::Amber => "amber",
            Self::Mono => "mono",
            Self::Prism => "prism",
        }
    }

    pub fn parse_name(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "slate" => Ok(Self::Slate),
            "nord" => Ok(Self::Nord),
            "amber" => Ok(Self::Amber),
            "mono" | "monochrome" => Ok(Self::Mono),
            "prism" | "rainbow" => Ok(Self::Prism),
            other => Err(format!(
                "unknown theme '{other}': expected one of slate, nord, amber, mono, prism"
            )),
        }
    }
}

/// Visual style for the `Live Activity` panel in `iris top` (toggle live with `g`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum ActivityStyle {
    /// Compact 1-row Unicode block sparklines (default).
    #[default]
    #[value(alias = "bar", alias = "spark", alias = "sparklines")]
    Bars,
    /// HyperFlare-style Braille line charts (`ratatui::widgets::Chart`) over a rolling 120s window.
    #[value(alias = "graph", alias = "charts", alias = "chart", alias = "flare")]
    Graphs,
}

impl ActivityStyle {
    pub fn toggle(self) -> Self {
        match self {
            Self::Bars => Self::Graphs,
            Self::Graphs => Self::Bars,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Bars => "bars",
            Self::Graphs => "graphs",
        }
    }

    pub fn parse_name(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "bars" | "bar" | "spark" | "sparklines" => Ok(Self::Bars),
            "graphs" | "graph" | "charts" | "chart" | "flare" => Ok(Self::Graphs),
            other => Err(format!(
                "unknown activity style '{other}': expected one of bars, graphs"
            )),
        }
    }
}

/// Persisted `iris top` user preferences (`top.json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TopPrefs {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activity_style: Option<String>,
}

const MAX_TOP_PREFS_BYTES: u64 = 64 * 1024;
static PREFS_WRITE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Resolve the default per-user `iris top` preferences file path using pure `std::env`:
/// - Windows: `%APPDATA%\iris\top.json` (fallback `%USERPROFILE%\.config\iris\top.json`)
/// - Unix/macOS: `$XDG_CONFIG_HOME/iris/top.json` (when absolute) or `$HOME/.config/iris/top.json`
pub fn default_top_prefs_path() -> Option<PathBuf> {
    resolve_top_prefs_path_from_env(
        std::env::var_os("APPDATA"),
        std::env::var_os("USERPROFILE"),
        std::env::var_os("XDG_CONFIG_HOME"),
        std::env::var_os("HOME"),
    )
}

/// Pure env-injected helper for [`default_top_prefs_path`] (testable without mutating env vars).
pub fn resolve_top_prefs_path_from_env(
    appdata: Option<OsString>,
    userprofile: Option<OsString>,
    xdg_config_home: Option<OsString>,
    home: Option<OsString>,
) -> Option<PathBuf> {
    #[cfg(windows)]
    {
        let _ = (xdg_config_home, home);
        if let Some(dir) = appdata.filter(|v| !v.is_empty()) {
            return Some(PathBuf::from(dir).join("iris").join("top.json"));
        }
        if let Some(profile) = userprofile.filter(|v| !v.is_empty()) {
            return Some(
                PathBuf::from(profile)
                    .join(".config")
                    .join("iris")
                    .join("top.json"),
            );
        }
        None
    }
    #[cfg(not(windows))]
    {
        let _ = (appdata, userprofile);
        if let Some(xdg) = xdg_config_home.filter(|v| !v.is_empty()) {
            let pb = PathBuf::from(xdg);
            if pb.is_absolute() {
                return Some(pb.join("iris").join("top.json"));
            }
        }
        if let Some(h) = home.filter(|v| !v.is_empty()) {
            return Some(
                PathBuf::from(h)
                    .join(".config")
                    .join("iris")
                    .join("top.json"),
            );
        }
        None
    }
}

/// Load saved `iris top` preferences from `path`, returning `TopPrefs::default()` on missing or invalid data.
pub fn load_saved_prefs_from_path(path: &Path) -> TopPrefs {
    use std::io::Read as _;

    let Ok(file) = std::fs::File::open(path) else {
        return TopPrefs::default();
    };
    if !file.metadata().is_ok_and(|m| m.is_file()) {
        return TopPrefs::default();
    }
    let mut bytes = Vec::new();
    if file
        .take(MAX_TOP_PREFS_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
    {
        return TopPrefs::default();
    }
    if bytes.len() as u64 > MAX_TOP_PREFS_BYTES {
        return TopPrefs::default();
    }
    serde_json::from_slice(&bytes).unwrap_or_default()
}

/// Load a previously saved `iris top` theme from the default per-user preferences path.
/// Missing, unreadable, corrupt, or unknown entries gracefully return `None`.
pub fn load_saved_theme() -> Option<TopTheme> {
    let path = default_top_prefs_path()?;
    load_saved_theme_from_path(&path)
}

/// Load a saved `iris top` theme from `path`, returning `None` on missing or invalid data.
pub fn load_saved_theme_from_path(path: &Path) -> Option<TopTheme> {
    let prefs = load_saved_prefs_from_path(path);
    let name = prefs.theme.as_deref()?;
    TopTheme::parse_name(name).ok()
}

/// Load a previously saved `iris top` activity style from the default per-user preferences path.
pub fn load_saved_activity_style() -> Option<ActivityStyle> {
    let path = default_top_prefs_path()?;
    load_saved_activity_style_from_path(&path)
}

/// Load a saved `iris top` activity style from `path`, returning `None` on missing or invalid data.
pub fn load_saved_activity_style_from_path(path: &Path) -> Option<ActivityStyle> {
    let prefs = load_saved_prefs_from_path(path);
    let name = prefs.activity_style.as_deref()?;
    ActivityStyle::parse_name(name).ok()
}

/// Atomically persist `prefs` to `path` (creates parent directory if needed, uses exclusive
/// temp-file creation `O_EXCL`, closes handle before rename/unlink for Windows compatibility,
/// and cleans up temporary files on error).
pub fn save_prefs_to_path(path: &Path, prefs: &TopPrefs) -> Result<(), String> {
    use std::io::Write as _;

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| format!("failed to create config dir '{}': {e}", parent.display()))?;

    let mut payload =
        serde_json::to_vec_pretty(prefs).map_err(|e| format!("failed to serialize prefs: {e}"))?;
    payload.push(b'\n');

    let seq = PREFS_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".top.json.{}.{seq}.tmp", std::process::id());
    let tmp_path = parent.join(tmp_name);

    let mut tmp_file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|e| format!("failed to create '{}': {e}", tmp_path.display()))?;
    if let Err(e) = tmp_file.write_all(&payload) {
        drop(tmp_file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("failed to write '{}': {e}", tmp_path.display()));
    }
    drop(tmp_file);

    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("failed to save '{}': {e}", path.display()));
    }
    Ok(())
}

/// Atomically persist `theme` to `path`, preserving any existing valid `activity_style`.
pub fn save_theme_to_path(path: &Path, theme: TopTheme) -> Result<(), String> {
    let existing = load_saved_prefs_from_path(path);
    let prefs = TopPrefs {
        theme: Some(theme.label().to_owned()),
        activity_style: existing
            .activity_style
            .as_deref()
            .and_then(|s| ActivityStyle::parse_name(s).ok())
            .map(|s| s.label().to_owned()),
    };
    save_prefs_to_path(path, &prefs)
}

/// Configuration for `iris top`.
#[derive(Clone, PartialEq, Eq)]
pub struct TopConfig {
    pub urls: Vec<String>,
    pub interval_ms: u64,
    pub once: bool,
    pub no_color: bool,
    pub theme: TopTheme,
    pub activity_style: ActivityStyle,
    pub admin_token: Option<String>,
}

impl fmt::Debug for TopConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopConfig")
            .field("urls", &self.urls)
            .field("interval_ms", &self.interval_ms)
            .field("once", &self.once)
            .field("no_color", &self.no_color)
            .field("theme", &self.theme)
            .field("activity_style", &self.activity_style)
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

/// Parse an `iris top` target (`http://host:port`, `host:port`, or
/// `label=http://host:port[,admin=http://host:port]`).
pub fn parse_target_spec(raw: &str) -> Result<TargetSpec, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("target URL cannot be empty".to_owned());
    }
    let mut segments = trimmed.split(',');
    let head = segments.next().unwrap_or("").trim();
    if head.is_empty() {
        return Err(format!("missing target URL in '{raw}'"));
    }

    let mut admin_url: Option<String> = None;
    for seg in segments {
        let part = seg.trim();
        if part.is_empty() {
            return Err(format!("empty option segment in '{raw}'"));
        }
        let Some((k, v)) = part.split_once('=') else {
            return Err(format!(
                "invalid target option '{part}' in '{raw}': expected `admin=<url>`"
            ));
        };
        match k.trim() {
            "admin" => {
                if admin_url.is_some() {
                    return Err(format!("duplicate `admin=` option in '{raw}'"));
                }
                admin_url = Some(normalize_target_url(v.trim())?);
            }
            other => {
                return Err(format!(
                    "unknown target option '{other}' in '{raw}': only `admin=<url>` is supported"
                ));
            }
        }
    }

    let (explicit_label, url_raw) = if let Some((lhs, rhs)) = head.split_once('=') {
        if !lhs.contains("://") && !lhs.contains('/') && !lhs.contains('?') && !lhs.contains('#') {
            let label = lhs.trim();
            if label.is_empty() {
                return Err(format!("empty target label in '{raw}'"));
            }
            (Some(label.to_owned()), rhs.trim())
        } else {
            (None, head)
        }
    } else {
        (None, head)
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
    Ok(TargetSpec {
        label,
        url,
        admin_url,
    })
}

/// Normalize a user-supplied router URL (`http://host:port`, `http://host:port/`, or `host:port`).
pub fn normalize_target_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("target URL cannot be empty".to_owned());
    }
    if trimmed.contains('#') {
        return Err(format!(
            "invalid target URL '{raw}': URL fragments ('#') are not allowed"
        ));
    }
    let with_scheme = if let Some((scheme, rest)) = trimmed.split_once("://") {
        if scheme.eq_ignore_ascii_case("https") {
            return Err(format!(
                "unsupported URL scheme in '{trimmed}': iris top uses plain HTTP/1.1 (`http://`)"
            ));
        }
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(format!(
                "unsupported URL scheme in '{trimmed}': expected `http://host:port`"
            ));
        }
        format!("http://{rest}")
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
    if uri.query().is_some() {
        return Err(format!(
            "invalid target URL '{raw}': query strings ('?') are not allowed"
        ));
    }
    if uri.authority().is_some_and(|a| a.as_str().contains('@')) {
        return Err(format!(
            "invalid target URL '{raw}': embedded URL userinfo ('@') is not allowed"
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
    pub response_pin_lru_entries: usize,
    pub response_pin_lru_capacity: usize,
    pub continuation_pin_lru_entries: usize,
    pub continuation_pin_lru_capacity: usize,
    pub total_inflight_requests: usize,
    pub total_inflight_prefill_tokens: u64,
    pub total_decode_tok_per_sec: Option<f64>,
    pub total_prefill_tok_per_sec: Option<f64>,
    pub total_reused_tok_per_sec: Option<f64>,
    pub total_routed: u64,
    pub total_prefix_hits: u64,
    pub total_response_pins: u64,
    pub total_continuation_pins: u64,
    pub total_adapter_cohort_hits: u64,
    pub prefix_hit_rate: f64,
    pub total_soft_pd_steers: u64,
    pub total_priority_high: u64,
    pub total_priority_normal: u64,
    pub total_priority_low: u64,
    pub backfill_queue: BackfillQueueStatus,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_priority: Option<RequestPriority>,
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
    pub reserve: usize,
    pub soft_cap: usize,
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
    pub response_pins_total: u64,
    pub continuation_pins_total: u64,
    pub adapter_cohort_hits_total: u64,
    pub soft_pd_steers_total: u64,
    pub disaggregated_decode: bool,
    pub recent_handoff_fallbacks: u64,
    pub recent_handoff_strict_failures: u64,
    pub handoff_rpc_avg_ms: f64,
    pub selene_scope_ready: bool,
    pub adapters_count: usize,
    pub active_adapters_count: usize,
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
            reserve: 0,
            soft_cap: 0,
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
            response_pins_total: 0,
            continuation_pins_total: 0,
            adapter_cohort_hits_total: 0,
            soft_pd_steers_total: 0,
            disaggregated_decode: false,
            recent_handoff_fallbacks: 0,
            recent_handoff_strict_failures: 0,
            handoff_rpc_avg_ms: 0.0,
            selene_scope_ready: false,
            adapters_count: 0,
            active_adapters_count: 0,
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
            || self.recent_handoff_strict_failures > 0
            || self.recent_handoff_fallbacks > 0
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

/// One timestamped fleet activity sample for HyperFlare-style Braille line charts.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ActivityPoint {
    pub decode_tok_s: f64,
    pub prefill_tok_s: f64,
    pub active_reqs: f64,
    pub inflight_prefill: f64,
}

/// 60-sample sparkline ring buffer plus 120-second timestamped series for Braille line charts.
#[derive(Debug, Clone, Default)]
pub struct MetricHistory {
    /// Stored at 10x scale (`0.1 tok/s` resolution) so low-rate activity renders smoothly.
    pub tok_per_sec_x10: VecDeque<u64>,
    pub active_reqs: VecDeque<u64>,
    pub inflight_prefill: VecDeque<u64>,
    pub peak_tok_per_sec: f64,
    pub peak_prefill_tok_per_sec: f64,
    pub peak_active_reqs: u64,
    pub peak_inflight_prefill: u64,
    start: Option<Instant>,
    /// Rolling 120-second history (`(elapsed_secs, point)`) for Braille line charts.
    pub graph_points: VecDeque<(f64, ActivityPoint)>,
}

impl MetricHistory {
    pub fn push_snapshot(&mut self, snap: &StatusSnapshot) {
        self.push_snapshot_at(Instant::now(), snap);
    }

    pub fn push_snapshot_at(&mut self, now: Instant, snap: &StatusSnapshot) {
        let tok_s = {
            let v = snap.total_tok_per_sec();
            if v.is_finite() { v.max(0.0) } else { 0.0 }
        };
        let pf_tok_s = {
            let v = snap.total_prefill_tok_per_sec();
            if v.is_finite() { v.max(0.0) } else { 0.0 }
        };
        let tok_x10 = (tok_s * 10.0).round().max(0.0) as u64;
        let active = snap.total_effective_active();
        let prefill = snap.total_inflight_prefill_tokens;

        push_bounded(&mut self.tok_per_sec_x10, tok_x10, HISTORY_LEN);
        push_bounded(&mut self.active_reqs, active, HISTORY_LEN);
        push_bounded(&mut self.inflight_prefill, prefill, HISTORY_LEN);

        if tok_s > self.peak_tok_per_sec {
            self.peak_tok_per_sec = tok_s;
        }
        if pf_tok_s > self.peak_prefill_tok_per_sec {
            self.peak_prefill_tok_per_sec = pf_tok_s;
        }
        if active > self.peak_active_reqs {
            self.peak_active_reqs = active;
        }
        if prefill > self.peak_inflight_prefill {
            self.peak_inflight_prefill = prefill;
        }

        let origin = *self.start.get_or_insert(now);
        let mut elapsed = now.saturating_duration_since(origin).as_secs_f64();
        if let Some(&(last_t, _)) = self.graph_points.back()
            && elapsed < last_t
        {
            elapsed = last_t;
        }
        self.graph_points.push_back((
            elapsed,
            ActivityPoint {
                decode_tok_s: tok_s,
                prefill_tok_s: pf_tok_s,
                active_reqs: active as f64,
                inflight_prefill: prefill as f64,
            },
        ));
        while self.graph_points.len() > MAX_GRAPH_POINTS {
            self.graph_points.pop_front();
        }
        while self.graph_points.len() > 1
            && self
                .graph_points
                .front()
                .is_some_and(|(at, _)| elapsed - at > GRAPH_WINDOW_SECS)
        {
            self.graph_points.pop_front();
        }
    }

    pub fn reset(&mut self) {
        self.tok_per_sec_x10.clear();
        self.active_reqs.clear();
        self.inflight_prefill.clear();
        self.peak_tok_per_sec = 0.0;
        self.peak_prefill_tok_per_sec = 0.0;
        self.peak_active_reqs = 0;
        self.peak_inflight_prefill = 0;
        self.start = None;
        self.graph_points.clear();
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

/// Sort backends consistently for both rendering and `↑`/`↓` interactive selection.
pub fn ordered_backends<'a>(
    snap: &'a StatusSnapshot,
    sort_mode: SortMode,
) -> Vec<(usize, &'a BackendStatus)> {
    let mut ordered: Vec<(usize, &'a BackendStatus)> = snap.backends.iter().enumerate().collect();
    match sort_mode {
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
    ordered
}

/// Visual severity for transient operator notices in `iris top`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeKind {
    Info,
    Success,
    Warning,
    Error,
}

/// Transient status toast shown along the bottom border of the backends table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionNotice {
    pub kind: NoticeKind,
    pub text: String,
    pub expires_at: Option<Instant>,
}

/// Interactive action emitted by [`TopApp::handle_key_action`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopAction {
    None,
    Quit,
    ToggleBackendDrain {
        target_idx: usize,
        admin_url: String,
        backend_id: String,
        /// `true` = drain (turn OFF), `false` = undrain (turn ON).
        drain: bool,
        clear_prefix: bool,
    },
}

/// Destructive/mutating TUI action awaiting explicit `[y/Enter]` confirmation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingConfirm {
    ToggleBackendDrain {
        target_idx: usize,
        target_label: String,
        admin_url: String,
        backend_id: String,
        /// `true` = drain (turn OFF), `false` = undrain (turn ON).
        drain: bool,
        clear_prefix: bool,
        /// `true` when the backend is already draining (so `D` only clears prefix/pin LRU).
        already_draining: bool,
        /// `true` when draining this backend leaves zero active healthy backends.
        is_last_active: bool,
    },
    ResetHistory {
        target_idx: usize,
        target_label: String,
    },
    Quit,
}

/// Parsed response from `POST /admin/backends/{id}/{drain|undrain}` matching `BackendDrainStatus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendToggleResult {
    pub id: String,
    pub draining: bool,
    #[serde(default)]
    pub health: Option<HealthState>,
    #[serde(default)]
    pub inflight_requests: usize,
    #[serde(default)]
    pub healthy_backends: Option<usize>,
    #[serde(default)]
    pub draining_backends: Option<usize>,
    #[serde(default)]
    pub prefix_cleared: bool,
}

/// Per-cluster state retained across tab switches in multi-URL `iris top`.
#[derive(Debug, Clone)]
pub struct TargetState {
    pub label: String,
    pub url: String,
    pub admin_url: Option<String>,
    pub snapshot: Option<StatusSnapshot>,
    pub selected_backend_id: Option<String>,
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
            admin_url: spec.admin_url,
            snapshot: None,
            selected_backend_id: None,
            connected: false,
            last_error: None,
            poll_count: 0,
            history: MetricHistory::default(),
        }
    }

    pub fn effective_admin_url(&self) -> &str {
        self.admin_url.as_deref().unwrap_or(&self.url)
    }

    pub fn apply_snapshot(&mut self, snap: StatusSnapshot) {
        self.apply_snapshot_at(Instant::now(), snap);
    }

    pub fn apply_snapshot_at(&mut self, now: Instant, snap: StatusSnapshot) {
        self.history.push_snapshot_at(now, &snap);
        let still_exists = self
            .selected_backend_id
            .as_deref()
            .is_some_and(|id| snap.backends.iter().any(|b| b.id == id));
        if !still_exists {
            self.selected_backend_id = None;
        }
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
    pub theme: TopTheme,
    pub activity_style: ActivityStyle,
    pub paused: bool,
    pub compact_mode: bool,
    pub sort_mode: SortMode,
    pub snapshot: Option<StatusSnapshot>,
    pub selected_backend_id: Option<String>,
    pub connected: bool,
    pub last_error: Option<String>,
    pub poll_count: u64,
    pub history: MetricHistory,
    pub targets: Vec<TargetState>,
    pub active_target: usize,
    pub once_mode: bool,
    pub notice: Option<ActionNotice>,
    pub pending_confirm: Option<PendingConfirm>,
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
                admin_url: None,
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
                admin_url: None,
            })]
        } else {
            specs.into_iter().map(TargetState::new).collect()
        };
        let target_url = targets[0].url.clone();
        Self {
            target_url,
            interval_ms: clamp_interval_ms(interval_ms),
            no_color,
            theme: TopTheme::default(),
            activity_style: ActivityStyle::default(),
            paused: false,
            compact_mode: false,
            sort_mode: SortMode::Config,
            snapshot: None,
            selected_backend_id: None,
            connected: false,
            last_error: None,
            poll_count: 0,
            history: MetricHistory::default(),
            targets,
            active_target: 0,
            once_mode: false,
            notice: None,
            pending_confirm: None,
        }
    }

    fn load_active_from_slot(&mut self) {
        if let Some(slot) = self.targets.get(self.active_target) {
            self.target_url = slot.url.clone();
            self.snapshot = slot.snapshot.clone();
            self.selected_backend_id = slot.selected_backend_id.clone();
            self.connected = slot.connected;
            self.last_error = slot.last_error.clone();
            self.poll_count = slot.poll_count;
            self.history = slot.history.clone();
        }
    }

    pub fn set_notice(&mut self, kind: NoticeKind, text: String, ttl: Option<Duration>) {
        self.notice = Some(ActionNotice {
            kind,
            text,
            expires_at: ttl.map(|d| Instant::now() + d),
        });
    }

    pub fn clear_expired_notice(&mut self) {
        if self
            .notice
            .as_ref()
            .and_then(|n| n.expires_at)
            .is_some_and(|exp| Instant::now() >= exp)
        {
            self.notice = None;
        }
    }

    pub fn selected_backend(&self) -> Option<&BackendStatus> {
        let snap = self.snapshot.as_ref()?;
        if let Some(id) = self.selected_backend_id.as_deref()
            && let Some(found) = snap.backends.iter().find(|b| b.id == id)
        {
            return Some(found);
        }
        ordered_backends(snap, self.sort_mode)
            .first()
            .map(|(_, b)| *b)
    }

    pub fn select_next_backend(&mut self) {
        self.step_backend_selection(true);
    }

    pub fn select_prev_backend(&mut self) {
        self.step_backend_selection(false);
    }

    fn step_backend_selection(&mut self, forward: bool) {
        let next_id = {
            let Some(snap) = self.snapshot.as_ref() else {
                return;
            };
            let ordered = ordered_backends(snap, self.sort_mode);
            if ordered.is_empty() {
                return;
            }
            let cur_pos = self
                .selected_backend_id
                .as_deref()
                .and_then(|id| ordered.iter().position(|(_, b)| b.id == id))
                .unwrap_or(0);
            let next_pos = if forward {
                (cur_pos + 1) % ordered.len()
            } else {
                (cur_pos + ordered.len() - 1) % ordered.len()
            };
            ordered[next_pos].1.id.clone()
        };
        if let Some(slot) = self.targets.get_mut(self.active_target) {
            slot.selected_backend_id = Some(next_id.clone());
        }
        self.selected_backend_id = Some(next_id);
    }

    pub fn apply_toggle_result(
        &mut self,
        target_idx: usize,
        backend_id: &str,
        clear_prefix: bool,
        res: Result<BackendToggleResult, String>,
    ) {
        const NOTICE_TTL: Duration = Duration::from_secs(5);
        let cluster_prefix = if self.targets.len() > 1 {
            self.targets
                .get(target_idx)
                .map(|t| format!("[{}] ", t.label))
                .unwrap_or_default()
        } else {
            String::new()
        };
        match res {
            Ok(info) => {
                let mut remaining_active: Option<usize> = info.healthy_backends;
                if let Some(slot) = self.targets.get_mut(target_idx)
                    && let Some(ref mut snap) = slot.snapshot
                {
                    if let Some(b) = snap.backends.iter_mut().find(|b| b.id == info.id) {
                        b.draining = info.draining;
                        if let Some(h) = info.health {
                            b.health = h;
                        }
                    }
                    snap.draining_backends = info
                        .draining_backends
                        .unwrap_or_else(|| snap.backends.iter().filter(|b| b.draining).count());
                    let computed_active = snap
                        .backends
                        .iter()
                        .filter(|b| !b.draining && b.health == HealthState::Healthy)
                        .count();
                    let active = info.healthy_backends.unwrap_or(computed_active);
                    snap.healthy_backends = active;
                    remaining_active = Some(active);
                }
                if target_idx == self.active_target {
                    self.load_active_from_slot();
                }
                // Reconcile any open confirmation modal against the newly mutated snapshot
                // before publishing the toggle-result toast.
                let _ = self.reconcile_pending_confirm(target_idx);

                let cleared = info.prefix_cleared || (clear_prefix && info.draining);
                if info.draining {
                    if remaining_active == Some(0) {
                        let extra = if cleared { ", prefix cleared" } else { "" };
                        self.set_notice(
                            NoticeKind::Warning,
                            format!(
                                "⚠ {cluster_prefix}{} → OFF (draining{extra}) — 0 active backends left!",
                                info.id
                            ),
                            Some(NOTICE_TTL),
                        );
                    } else if cleared && info.inflight_requests > 0 {
                        self.set_notice(
                            NoticeKind::Success,
                            format!(
                                "✓ {cluster_prefix}{} → OFF (draining {} in-flight, prefix LRU cleared)",
                                info.id, info.inflight_requests
                            ),
                            Some(NOTICE_TTL),
                        );
                    } else if cleared {
                        self.set_notice(
                            NoticeKind::Success,
                            format!(
                                "✓ {cluster_prefix}{} → OFF (draining, prefix LRU cleared)",
                                info.id
                            ),
                            Some(NOTICE_TTL),
                        );
                    } else if info.inflight_requests > 0 {
                        self.set_notice(
                            NoticeKind::Success,
                            format!(
                                "✓ {cluster_prefix}{} → OFF (draining {} in-flight)",
                                info.id, info.inflight_requests
                            ),
                            Some(NOTICE_TTL),
                        );
                    } else {
                        self.set_notice(
                            NoticeKind::Success,
                            format!("✓ {cluster_prefix}{} → OFF (draining)", info.id),
                            Some(NOTICE_TTL),
                        );
                    }
                } else {
                    match info.health {
                        Some(HealthState::Unhealthy) => self.set_notice(
                            NoticeKind::Warning,
                            format!(
                                "⚠ {cluster_prefix}{} → ON (undrained, currently unhealthy)",
                                info.id
                            ),
                            Some(NOTICE_TTL),
                        ),
                        Some(HealthState::Sleeping) => self.set_notice(
                            NoticeKind::Warning,
                            format!(
                                "⚠ {cluster_prefix}{} → ON (undrained, currently sleeping)",
                                info.id
                            ),
                            Some(NOTICE_TTL),
                        ),
                        _ => self.set_notice(
                            NoticeKind::Success,
                            format!("✓ {cluster_prefix}{} → ON (active)", info.id),
                            Some(NOTICE_TTL),
                        ),
                    }
                }
            }
            Err(err) => {
                self.set_notice(
                    NoticeKind::Error,
                    format!("✗ {cluster_prefix}{backend_id}: {err}"),
                    Some(Duration::from_secs(7)),
                );
            }
        }
    }

    pub fn apply_snapshot(&mut self, snap: StatusSnapshot) {
        self.apply_snapshot_for(self.active_target, snap);
    }

    pub fn apply_snapshot_at(&mut self, now: Instant, snap: StatusSnapshot) {
        self.apply_snapshot_for_at(self.active_target, now, snap);
    }

    pub fn apply_snapshot_for(&mut self, idx: usize, snap: StatusSnapshot) {
        self.apply_snapshot_for_at(idx, Instant::now(), snap);
    }

    pub fn apply_snapshot_for_at(&mut self, idx: usize, now: Instant, snap: StatusSnapshot) {
        if let Some(slot) = self.targets.get_mut(idx) {
            slot.apply_snapshot_at(now, snap);
            if idx == self.active_target {
                self.load_active_from_slot();
            }
        }
        if let Some((kind, msg)) = self.reconcile_pending_confirm(idx) {
            self.set_notice(kind, msg, Some(Duration::from_secs(4)));
        }
    }

    /// Keep any pending backend confirmation coherent with live snapshots or toggle results:
    /// cancel if the backend disappeared or already switched state, and refresh live flags.
    fn reconcile_pending_confirm(&mut self, idx: usize) -> Option<(NoticeKind, String)> {
        let mut stale_notice: Option<(NoticeKind, String)> = None;
        if let Some(PendingConfirm::ToggleBackendDrain {
            target_idx,
            ref backend_id,
            drain,
            clear_prefix,
            ref mut already_draining,
            ref mut is_last_active,
            ..
        }) = self.pending_confirm
            && target_idx == idx
            && let Some(latest) = self.targets.get(idx).and_then(|t| t.snapshot.as_ref())
        {
            match latest.backends.iter().find(|b| b.id == *backend_id) {
                None => {
                    stale_notice = Some((
                        NoticeKind::Warning,
                        format!("⚠ Cancelled: backend '{backend_id}' is no longer present"),
                    ));
                }
                Some(b) if !clear_prefix && b.draining == drain => {
                    let state = if drain { "OFF (draining)" } else { "ON" };
                    stale_notice = Some((
                        NoticeKind::Info,
                        format!("Cancelled: '{backend_id}' is already {state}"),
                    ));
                }
                Some(b) => {
                    let active_healthy = latest
                        .backends
                        .iter()
                        .filter(|x| !x.draining && x.health == HealthState::Healthy)
                        .count();
                    *already_draining = b.draining;
                    *is_last_active = drain
                        && !b.draining
                        && b.health == HealthState::Healthy
                        && active_healthy <= 1;
                }
            }
        }
        if stale_notice.is_some() {
            self.pending_confirm = None;
        }
        stale_notice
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
            self.pending_confirm = None;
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
        matches!(self.handle_key_action(key), TopAction::Quit)
    }

    /// Process a key event and return any interactive command (quit or drain/undrain toggle).
    pub fn handle_key_action(&mut self, key: KeyEvent) -> TopAction {
        if key.kind != KeyEventKind::Press {
            return TopAction::None;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            return TopAction::Quit;
        }
        if key.modifiers.intersects(
            KeyModifiers::CONTROL
                | KeyModifiers::ALT
                | KeyModifiers::SUPER
                | KeyModifiers::HYPER
                | KeyModifiers::META,
        ) {
            return TopAction::None;
        }
        // Fail-closed confirmation modal: only `[y/Enter]` confirms and `[n/Esc]` cancels.
        // All other keys are ignored so the operator cannot accidentally shift selection or
        // trigger another command while deciding (`Ctrl+C` above still exits immediately).
        if let Some(pending) = self.pending_confirm.clone() {
            match key.code {
                KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => {
                    self.pending_confirm = None;
                    match pending {
                        PendingConfirm::ToggleBackendDrain {
                            target_idx,
                            admin_url,
                            backend_id,
                            drain,
                            clear_prefix,
                            ..
                        } => {
                            return TopAction::ToggleBackendDrain {
                                target_idx,
                                admin_url,
                                backend_id,
                                drain,
                                clear_prefix,
                            };
                        }
                        PendingConfirm::ResetHistory {
                            target_idx,
                            target_label,
                        } => {
                            if let Some(slot) = self.targets.get_mut(target_idx) {
                                slot.history.reset();
                                if let Some(ref snap) = slot.snapshot {
                                    slot.history.push_snapshot(snap);
                                }
                            }
                            if target_idx == self.active_target {
                                self.load_active_from_slot();
                            }
                            let prefix = if self.targets.len() > 1 {
                                format!("[{target_label}] ")
                            } else {
                                String::new()
                            };
                            self.set_notice(
                                NoticeKind::Info,
                                format!("✓ {prefix}Activity history & peaks reset"),
                                Some(Duration::from_secs(3)),
                            );
                        }
                        PendingConfirm::Quit => {
                            return TopAction::Quit;
                        }
                    }
                }
                KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Esc => {
                    self.pending_confirm = None;
                    self.set_notice(
                        NoticeKind::Info,
                        "Cancelled".to_owned(),
                        Some(Duration::from_secs(2)),
                    );
                }
                _ => {}
            }
            return TopAction::None;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('Q') => {
                self.pending_confirm = Some(PendingConfirm::Quit);
            }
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
            KeyCode::Down | KeyCode::Char('j') => {
                self.select_next_backend();
            }
            KeyCode::Up | KeyCode::Char('k') => {
                self.select_prev_backend();
            }
            KeyCode::Char('d') | KeyCode::Char('D') => {
                let clear_prefix = matches!(key.code, KeyCode::Char('D'));
                let Some(selected) = self.selected_backend() else {
                    self.set_notice(
                        NoticeKind::Warning,
                        "No backend available to toggle".to_owned(),
                        Some(Duration::from_secs(3)),
                    );
                    return TopAction::None;
                };
                let backend_id = selected.id.clone();
                let already_draining = selected.draining;
                let drain = if clear_prefix {
                    true
                } else {
                    !already_draining
                };
                let active_healthy = self.snapshot.as_ref().map_or(0, |s| {
                    s.backends
                        .iter()
                        .filter(|b| !b.draining && b.health == HealthState::Healthy)
                        .count()
                });
                let is_last_active = drain
                    && !already_draining
                    && selected.health == HealthState::Healthy
                    && active_healthy <= 1;
                let (target_label, admin_url) = self
                    .targets
                    .get(self.active_target)
                    .map(|t| (t.label.clone(), t.effective_admin_url().to_owned()))
                    .unwrap_or_else(|| (self.target_url.clone(), self.target_url.clone()));
                self.pending_confirm = Some(PendingConfirm::ToggleBackendDrain {
                    target_idx: self.active_target,
                    target_label,
                    admin_url,
                    backend_id,
                    drain,
                    clear_prefix,
                    already_draining,
                    is_last_active,
                });
            }
            KeyCode::Char('p') | KeyCode::Char('P') | KeyCode::Char(' ') => {
                self.paused = !self.paused;
            }
            KeyCode::Char('r') | KeyCode::Char('R') => {
                if self.snapshot.is_none() {
                    return TopAction::None;
                }
                let target_label = self
                    .targets
                    .get(self.active_target)
                    .map(|t| t.label.clone())
                    .unwrap_or_else(|| self.target_url.clone());
                self.pending_confirm = Some(PendingConfirm::ResetHistory {
                    target_idx: self.active_target,
                    target_label,
                });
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
            KeyCode::Char('g') | KeyCode::Char('G') => {
                self.activity_style = self.activity_style.toggle();
            }
            KeyCode::Char('t') | KeyCode::Char('T') => {
                self.theme = self.theme.next();
            }
            _ => {}
        }
        TopAction::None
    }
}

/// Toggle a backend's availability via `POST /admin/backends/{id}/{drain|undrain}`.
pub async fn post_backend_drain(
    client: &HttpClient,
    admin_base_url: &str,
    backend_id: &str,
    drain: bool,
    clear_prefix: bool,
    admin_token: Option<&str>,
    timeout: Duration,
) -> Result<BackendToggleResult, String> {
    validate_backend_id(backend_id)?;
    let action = if drain { "drain" } else { "undrain" };
    let query = if drain && clear_prefix {
        "?clear_prefix=true"
    } else {
        ""
    };
    let base = admin_base_url.trim_end_matches('/');
    let url = format!("{base}/admin/backends/{backend_id}/{action}{query}");
    let mut builder = Request::builder()
        .method("POST")
        .uri(&url)
        .header(ACCEPT, HeaderValue::from_static("application/json"));

    if let Some(token) = admin_token {
        let hv = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "admin token contains invalid HTTP header characters".to_owned())?;
        builder = builder.header(AUTHORIZATION, hv);
    }

    let req = builder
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

    if status == StatusCode::UNAUTHORIZED {
        return Err("unauthorized (401) — check IRIS_ADMIN_TOKEN / --admin-token-file".to_owned());
    }
    if status == StatusCode::FORBIDDEN {
        return Err("forbidden (403) — admin requires loopback or bearer token".to_owned());
    }
    if status == StatusCode::NOT_FOUND {
        let server_msg = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v["error"]["message"].as_str().map(str::to_owned));
        if server_msg
            .as_deref()
            .is_some_and(|m| m.contains("Admin endpoints are disabled"))
        {
            return Err(
                "admin disabled on router — configure --admin-token-file or target `,admin=URL`"
                    .to_owned(),
            );
        }
        return Err(server_msg.unwrap_or_else(|| "not found (404)".to_owned()));
    }
    if !status.is_success() {
        let server_msg = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v["error"]["message"].as_str().map(str::to_owned));
        return Err(server_msg.unwrap_or_else(|| format!("HTTP {status}")));
    }

    let parsed = serde_json::from_slice::<BackendToggleResult>(&body)
        .map_err(|e| format!("invalid admin response JSON: {e}"))?;
    if parsed.id != backend_id {
        return Err(format!(
            "admin response backend mismatch: expected '{backend_id}', got '{}'",
            parsed.id
        ));
    }
    Ok(parsed)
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
