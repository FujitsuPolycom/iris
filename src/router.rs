use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::adapters::{
    AdapterRequestInfo, CanonicalCohort, extract_adapter_request_info_from_value,
    extract_adapter_request_info_json,
};
use crate::metrics::{AtomicTelemetry, HealthState, TelemetrySnapshot};
use crate::prefix::{
    DEFAULT_CONTINUATION_PIN_LRU_ENTRIES, DEFAULT_RESPONSE_PIN_LRU_ENTRIES, MAX_BACKENDS,
    PrefixAnalysis, PrefixIndex, PrefixMatch, ResponsePinIndex, extract_request_model,
    extract_request_prefix, extract_request_prefix_from_value,
};

/// Routing policy selected via `--policy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RoutingPolicy {
    /// Prefix-sticky routing with Soft-PD prefill-isolation steering.
    SoftPd,
    /// Prefix-sticky routing without Soft-PD prefill isolation.
    Prefix,
    /// Pure least-loaded / queue-aware routing.
    LeastLoaded,
}

impl RoutingPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SoftPd => "soft-pd",
            Self::Prefix => "prefix",
            Self::LeastLoaded => "least-loaded",
        }
    }
}

/// Diagnostic routing reason exposed via `x-iris-reason` and Prometheus metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RouteReason {
    PrefixHit,
    ResponsePin,
    ContinuationPin,
    AdapterCohort,
    SoftPd,
    LeastLoaded,
    Fallback,
}

impl RouteReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrefixHit => "prefix-hit",
            Self::ResponsePin => "response-pin",
            Self::ContinuationPin => "continuation-pin",
            Self::AdapterCohort => "adapter-cohort",
            Self::SoftPd => "soft-pd",
            Self::LeastLoaded => "least-loaded",
            Self::Fallback => "fallback",
        }
    }
}

/// Default maximum queued requests held in the priority backfill queue (`0` = disabled).
pub const DEFAULT_MAX_QUEUE_DEPTH: usize = 0;
/// Default maximum wait duration inside the priority backfill queue before returning HTTP 503.
pub const DEFAULT_QUEUE_TIMEOUT_MS: u64 = 60_000;
/// Default wait duration before a queued request may burst above a slow backend's `soft_cap`
/// into remaining physical slots (`0` = never burst above `soft_cap`).
pub const DEFAULT_SOFT_CAP_WAIT_MS: u64 = 15_000;
/// Maximum queued wakeup credits buffered across concurrent slot releases.
const MAX_PENDING_WAKEUPS: usize = 1024;

/// Compute the anti-starvation promotion delay (`Low` -> `Normal`) from `queue_timeout_ms`
/// so `Low` waiters always get promoted well before timing out (`half of timeout`, clamped to `1..=30s`).
#[inline]
fn low_aging_threshold(queue_timeout_ms: u64) -> Duration {
    Duration::from_millis((queue_timeout_ms / 2).clamp(1_000, 30_000))
}

/// Request priority tier resolved from `x-iris-priority` header > alias default > `Normal`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum RequestPriority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
}

impl RequestPriority {
    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "high" => Some(Self::High),
            "normal" => Some(Self::Normal),
            "low" => Some(Self::Low),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Normal => "normal",
            Self::Low => "low",
        }
    }
}

/// Capacity enforcement mode for [`Router::acquire_with_priority`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireMode {
    /// Immediate scheduling (used when `max_queue_depth == 0` or during failover retries):
    /// applies strong penalties for saturation (`+100k`), slush reserve (`+50k`), and
    /// slow-tier `soft_cap` (`+25k`), but still admits if all backends are constrained.
    Immediate,
    /// Strict capacity admission (used when `max_queue_depth > 0`): refuses to steal
    /// reserved fast-tier slots or exceed slow-tier `soft_cap` (unless `allow_soft_cap_burst`
    /// is true or priority is `High`), returning [`AcquireOutcome::ShouldQueue`] instead.
    StrictCapacity { allow_soft_cap_burst: bool },
}

/// Outcome of a single non-blocking admission attempt.
pub enum AcquireOutcome {
    Admitted(RequestLease),
    ShouldQueue,
    NoHealthyBackends,
}

/// Error returned by [`Router::acquire_or_queue`] and [`Router::acquire_for_adapters_or_queue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueError {
    /// Backfill queue is at `max_queue_depth` (HTTP `429 Too Many Requests`).
    QueueFull,
    /// Request waited `queue_timeout_ms` without an admissible slot (HTTP `503`).
    TimedOut,
    /// No healthy/model-capable backend exists (HTTP `503`).
    NoHealthyBackends,
    /// Router entered graceful shutdown while request was waiting (HTTP `503`).
    ShuttingDown,
}

/// Live observability snapshot for the Iris priority backfill queue (`GET /status`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackfillQueueStatus {
    pub enabled: bool,
    pub max_depth: usize,
    pub queue_timeout_ms: u64,
    pub soft_cap_wait_ms: u64,
    pub depth: usize,
    pub depth_high: usize,
    pub depth_normal: usize,
    pub depth_low: usize,
    pub enqueued_total: u64,
    pub admitted_total: u64,
    pub backfilled_fast_total: u64,
    pub burst_soft_cap_total: u64,
    pub rejected_full_total: u64,
    pub timed_out_total: u64,
    pub cancelled_total: u64,
    pub aborted_total: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct AdmittedMeta {
    is_fast_backfill: bool,
    is_soft_cap_burst: bool,
}

enum AcquireOutcomeInternal {
    Admitted(RequestLease, AdmittedMeta),
    ShouldQueue,
    NoHealthyBackends,
}

/// Parsed backend specification (`http://host:port` or
/// `name=http://host:port[,weight=W][,draining=true][,reserve=N][,soft_cap=N]`).
#[derive(Debug, Clone, PartialEq)]
pub struct BackendSpec {
    pub id: String,
    pub url: String,
    pub weight: f64,
    pub draining: bool,
    pub reserve: usize,
    pub soft_cap: usize,
}

/// Validate a backend identifier (non-empty and safe in admin URL paths & Prometheus labels).
pub fn validate_backend_id(id: &str) -> Result<(), String> {
    if id.is_empty() {
        return Err("empty backend name".to_owned());
    }
    if matches!(id, "." | "..") {
        return Err(format!(
            "invalid backend name '{id}': dot-segment names '.' and '..' are not allowed"
        ));
    }
    if id.chars().any(|c| {
        c.is_whitespace() || c.is_control() || matches!(c, '/' | '\\' | '?' | '#' | '%' | ';')
    }) {
        return Err(format!(
            "invalid backend name '{id}': whitespace, control characters, and '/', '\\', '?', '#', '%', ';' are not allowed"
        ));
    }
    Ok(())
}

/// Validate and normalize an upstream backend HTTP(S) URL.
pub fn validate_backend_url(url_raw: &str) -> Result<String, String> {
    let trimmed = url_raw.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err(format!(
            "backend URL '{url_raw}' must start with http:// or https://"
        ));
    }
    let normalized = trimmed.trim_end_matches('/');
    if !(normalized.starts_with("http://") || normalized.starts_with("https://")) {
        return Err(format!(
            "invalid backend URL '{url_raw}': missing host (expected http://host:port)"
        ));
    }
    let uri: http::Uri = normalized
        .parse()
        .map_err(|e| format!("invalid backend URL '{url_raw}': {e}"))?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.authority().is_none()
        || uri.host().unwrap_or("").is_empty()
    {
        return Err(format!(
            "invalid backend URL '{url_raw}': missing host (expected http://host:port)"
        ));
    }
    Ok(normalized.to_owned())
}

pub fn parse_backend_spec(raw: &str, index: usize) -> Result<BackendSpec, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty backend specification".to_owned());
    }

    let (head, attrs_opt) = match trimmed.split_once(',') {
        Some((h, a)) => (h.trim(), Some(a)),
        None => (trimmed, None),
    };

    let (id, url_raw) = if let Some((name, rest)) = head.split_once('=') {
        if rest.starts_with("http://") || rest.starts_with("https://") {
            let name = name.trim();
            validate_backend_id(name).map_err(|e| format!("{e} in '{raw}'"))?;
            (name.to_owned(), rest.trim())
        } else {
            (format!("backend-{index}"), head)
        }
    } else {
        (format!("backend-{index}"), head)
    };

    let url = validate_backend_url(url_raw)?;

    let mut weight = 1.0f64;
    let mut draining = false;
    let mut reserve = 0usize;
    let mut soft_cap = 0usize;
    if let Some(attrs) = attrs_opt {
        if attrs.trim().is_empty() {
            return Err(format!("empty backend attributes after ',' in '{raw}'"));
        }
        for attr in attrs.split(',') {
            let attr = attr.trim();
            if attr.is_empty() {
                return Err(format!("empty backend attribute in '{raw}'"));
            }
            let Some((k_raw, v_raw)) = attr.split_once('=') else {
                return Err(format!(
                    "invalid backend attribute '{attr}' in '{raw}': expected key=value"
                ));
            };
            let k = k_raw.trim();
            let v = v_raw.trim();
            if k.is_empty() {
                return Err(format!("empty backend attribute key in '{raw}'"));
            }
            if v.is_empty() {
                return Err(format!(
                    "empty backend attribute value for '{k}' in '{raw}'"
                ));
            }
            match k {
                "weight" | "w" => {
                    let parsed = v.parse::<f64>().map_err(|_| {
                        format!("invalid weight '{v}' in '{raw}': expected positive finite number")
                    })?;
                    if !parsed.is_finite() || parsed <= 0.0 {
                        return Err(format!(
                            "invalid weight '{v}' in '{raw}': weight must be finite and > 0"
                        ));
                    }
                    weight = parsed;
                }
                "draining" | "drain" => {
                    draining = match v {
                        "true" | "1" => true,
                        "false" | "0" => false,
                        _ => {
                            return Err(format!(
                                "invalid draining flag '{v}' in '{raw}': expected true or false"
                            ));
                        }
                    };
                }
                "reserve" | "res" => {
                    reserve = v.parse::<usize>().map_err(|_| {
                        format!("invalid reserve '{v}' in '{raw}': expected non-negative integer")
                    })?;
                }
                "soft_cap" | "soft-cap" | "cap" => {
                    soft_cap = v.parse::<usize>().map_err(|_| {
                        format!("invalid soft_cap '{v}' in '{raw}': expected non-negative integer")
                    })?;
                }
                _ => {
                    return Err(format!("unknown backend attribute '{k}' in '{raw}'"));
                }
            }
        }
    }

    Ok(BackendSpec {
        id,
        url,
        weight,
        draining,
        reserve,
        soft_cap,
    })
}

/// Configured short model alias mapping to one or more target model names (or wildcard `*`),
/// optional default `core_parameters`, and optional default [`RequestPriority`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ModelAlias {
    pub alias: String,
    pub target_model: String,
    pub target_models: Vec<String>,
    pub core_parameters: serde_json::Map<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_priority: Option<RequestPriority>,
}

impl ModelAlias {
    pub fn is_wildcard(&self) -> bool {
        self.target_models.iter().any(|t| t == "*")
    }

    pub fn is_multi_target(&self) -> bool {
        self.is_wildcard() || self.target_models.len() > 1
    }

    /// Resolve the upstream model ID to send to a backend advertising `model_ids`.
    pub fn resolve_backend_model(&self, model_ids: &[String]) -> Option<String> {
        if self.is_wildcard() {
            return model_ids.first().cloned();
        }
        for target in &self.target_models {
            if model_ids.iter().any(|m| m == target) {
                return Some(target.clone());
            }
        }
        None
    }

    /// Return `true` when `model_ids` is non-empty and matches this alias.
    pub fn matches_backend_models(&self, model_ids: &[String]) -> bool {
        !model_ids.is_empty() && self.resolve_backend_model(model_ids).is_some()
    }
}

fn parse_alias_param_value(raw: &str) -> serde_json::Value {
    match raw {
        "true" => serde_json::Value::Bool(true),
        "false" => serde_json::Value::Bool(false),
        _ => {
            if let Ok(i) = raw.parse::<i64>() {
                serde_json::Value::Number(i.into())
            } else if let Ok(u) = raw.parse::<u64>() {
                serde_json::Value::Number(u.into())
            } else if let Ok(f) = raw.parse::<f64>()
                && f.is_finite()
                && let Some(num) = serde_json::Number::from_f64(f)
            {
                serde_json::Value::Number(num)
            } else {
                serde_json::Value::String(raw.to_owned())
            }
        }
    }
}

/// Parse a repeatable `--alias <ALIAS>=<TARGET1[|TARGET2|*]>[?k1=v1,k2=v2]` specification.
pub fn parse_model_alias(raw: &str) -> Result<ModelAlias, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty --alias specification".to_owned());
    }
    let Some((alias_raw, rest_raw)) = trimmed.split_once('=') else {
        return Err(format!(
            "invalid --alias '{raw}': expected ALIAS=TARGET[?k1=v1,k2=v2]"
        ));
    };
    let alias = alias_raw.trim();
    if alias.is_empty() {
        return Err(format!("empty alias name in '{raw}'"));
    }
    if alias.contains('?') {
        return Err(format!(
            "invalid --alias '{raw}': alias name cannot contain '?'"
        ));
    }

    let rest = rest_raw.trim();
    let mut default_priority: Option<RequestPriority> = None;
    let (targets_raw, core_parameters) = if let Some((target_raw, query_raw)) = rest.split_once('?')
    {
        let target = target_raw.trim();
        if target.is_empty() {
            return Err(format!("empty target model in '{raw}'"));
        }
        let query = query_raw.trim();
        if query.is_empty() {
            return Err(format!("empty core_parameters query after '?' in '{raw}'"));
        }
        let mut params = serde_json::Map::new();
        for pair in query.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                return Err(format!("empty core_parameters entry in '{raw}'"));
            }
            let Some((k_raw, v_raw)) = pair.split_once('=') else {
                return Err(format!(
                    "invalid core_parameters entry '{pair}' in '{raw}': expected k=v"
                ));
            };
            let k = k_raw.trim();
            let v = v_raw.trim();
            if k.is_empty() {
                return Err(format!("empty core_parameters key in '{raw}'"));
            }
            if v.is_empty() {
                return Err(format!("empty core_parameters value for '{k}' in '{raw}'"));
            }
            if k == "iris_priority" {
                let Some(prio) = RequestPriority::parse_str(v) else {
                    return Err(format!(
                        "invalid iris_priority '{v}' in '{raw}': expected high, normal, or low"
                    ));
                };
                default_priority = Some(prio);
            } else {
                params.insert(k.to_owned(), parse_alias_param_value(v));
            }
        }
        (target, params)
    } else {
        if rest.is_empty() {
            return Err(format!("empty target model in '{raw}'"));
        }
        (rest, serde_json::Map::new())
    };

    let mut target_models = Vec::new();
    let mut seen_targets = HashSet::new();
    for seg in targets_raw.split('|') {
        let t = seg.trim();
        if t.is_empty() {
            return Err(format!("empty target model segment in '{raw}'"));
        }
        if seen_targets.insert(t.to_owned()) {
            target_models.push(t.to_owned());
        }
    }
    if target_models.len() > 1 && target_models.iter().any(|t| t == "*") {
        return Err(format!(
            "invalid --alias '{raw}': wildcard '*' cannot be combined with explicit targets"
        ));
    }
    let target_model = target_models[0].clone();

    Ok(ModelAlias {
        alias: alias.to_owned(),
        target_model,
        target_models,
        core_parameters,
        default_priority,
    })
}

fn merge_alias_core_parameters(
    obj: &mut serde_json::Map<String, serde_json::Value>,
    core_parameters: &serde_json::Map<String, serde_json::Value>,
) {
    if core_parameters.is_empty() {
        return;
    }
    match obj.get_mut("core_parameters") {
        Some(serde_json::Value::Object(existing_cp)) => {
            for (k, v) in core_parameters {
                existing_cp.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
        None | Some(serde_json::Value::Null) => {
            obj.insert(
                "core_parameters".to_owned(),
                serde_json::Value::Object(core_parameters.clone()),
            );
        }
        Some(_) => {}
    }
}

/// Prepared alias rewrite state for an incoming POST request.
pub struct PreparedAliasRequest<'a> {
    pub alias: &'a ModelAlias,
    /// Request body with default `core_parameters` merged. For single-target non-wildcard
    /// aliases, `"model"` is already rewritten to `alias.target_model`. For multi-target
    /// or wildcard aliases, `"model"` stays `alias.alias` for canonical prefix hashing
    /// until the target backend is selected.
    pub body: Bytes,
    /// Canonical prefix analysis extracted directly from the already-parsed JSON payload
    /// (avoids a second full JSON parse on aliased inference requests).
    pub prefix_analysis: PrefixAnalysis,
    /// Retained JSON payload for per-backend `"model"` rewriting when `alias.is_multi_target()`.
    pub deferred_json: Option<serde_json::Value>,
}

/// Single-pass proxy preparation result avoiding double JSON parsing on both aliased
/// and non-aliased requests and avoiding eager serialization / `Value::clone()` on
/// multi-target aliases.
pub(crate) enum ProxyBodyPrep<'a> {
    /// No alias matched (or no aliases configured): forward original bytes untouched.
    Passthrough { analysis: Option<PrefixAnalysis> },
    /// Single-target alias matched and serialized once.
    SingleTarget {
        body: Bytes,
        analysis: Option<PrefixAnalysis>,
        default_priority: Option<RequestPriority>,
    },
    /// Multi-target/wildcard alias matched: mutate `deferred_json` in place per attempt.
    MultiTarget {
        alias: &'a ModelAlias,
        deferred_json: serde_json::Value,
        analysis: Option<PrefixAnalysis>,
    },
}

/// Single-pass JSON preparation for `handle_routed_proxy`.
pub(crate) fn prepare_proxy_request<'a>(
    body: &[u8],
    aliases: &'a [ModelAlias],
    extract_prefix: bool,
) -> ProxyBodyPrep<'a> {
    if body.is_empty() {
        return ProxyBodyPrep::Passthrough { analysis: None };
    }
    if aliases.is_empty() {
        let analysis = if extract_prefix {
            Some(extract_request_prefix(body))
        } else {
            extract_request_model(body).map(|model| PrefixAnalysis {
                model: Some(model),
                ..Default::default()
            })
        };
        return ProxyBodyPrep::Passthrough { analysis };
    }

    let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(body) else {
        return ProxyBodyPrep::Passthrough { analysis: None };
    };
    let Some(obj) = val.as_object_mut() else {
        return ProxyBodyPrep::Passthrough { analysis: None };
    };
    let matched_alias = obj
        .get("model")
        .and_then(|v| v.as_str())
        .and_then(|req_model| aliases.iter().find(|a| a.alias == req_model));

    let Some(alias) = matched_alias else {
        let analysis = if extract_prefix {
            Some(extract_request_prefix_from_value(&val))
        } else {
            obj.get("model")
                .and_then(|v| v.as_str())
                .map(|m| PrefixAnalysis {
                    model: Some(m.to_owned()),
                    ..Default::default()
                })
        };
        return ProxyBodyPrep::Passthrough { analysis };
    };

    merge_alias_core_parameters(obj, &alias.core_parameters);

    if alias.is_multi_target() {
        let analysis = if extract_prefix {
            let mut a = extract_request_prefix_from_value(&val);
            if a.model.is_none() {
                a.model = Some(alias.alias.clone());
            }
            Some(a)
        } else {
            Some(PrefixAnalysis {
                model: Some(alias.alias.clone()),
                ..Default::default()
            })
        };
        ProxyBodyPrep::MultiTarget {
            alias,
            deferred_json: val,
            analysis,
        }
    } else {
        obj.insert(
            "model".to_owned(),
            serde_json::Value::String(alias.target_model.clone()),
        );
        let analysis = if extract_prefix {
            let mut a = extract_request_prefix_from_value(&val);
            if a.model.is_none() {
                a.model = Some(alias.target_model.clone());
            }
            Some(a)
        } else {
            Some(PrefixAnalysis {
                model: Some(alias.target_model.clone()),
                ..Default::default()
            })
        };
        match serde_json::to_vec(&val) {
            Ok(serialized) => ProxyBodyPrep::SingleTarget {
                body: Bytes::from(serialized),
                analysis,
                default_priority: alias.default_priority,
            },
            Err(_) => ProxyBodyPrep::Passthrough { analysis },
        }
    }
}

/// Single-pass JSON preparation for diffusion adapter endpoints (`/v1/images/generations`,
/// `/v1/images/edits`, `/v1/videos`), avoiding double JSON parsing of large base64 payloads.
pub(crate) fn prepare_adapter_json_request<'a>(
    body: &[u8],
    aliases: &'a [ModelAlias],
) -> (ProxyBodyPrep<'a>, Option<AdapterRequestInfo>) {
    if body.is_empty() {
        return (ProxyBodyPrep::Passthrough { analysis: None }, None);
    }
    if aliases.is_empty() {
        let info = extract_adapter_request_info_json(body);
        return (ProxyBodyPrep::Passthrough { analysis: None }, info);
    }

    let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(body) else {
        return (ProxyBodyPrep::Passthrough { analysis: None }, None);
    };
    if !val.is_object() {
        return (ProxyBodyPrep::Passthrough { analysis: None }, None);
    }
    let mut info = extract_adapter_request_info_from_value(&val);
    let Some(obj) = val.as_object_mut() else {
        return (ProxyBodyPrep::Passthrough { analysis: None }, None);
    };
    let matched_alias = obj
        .get("model")
        .and_then(|v| v.as_str())
        .and_then(|req_model| aliases.iter().find(|a| a.alias == req_model));

    let Some(alias) = matched_alias else {
        return (ProxyBodyPrep::Passthrough { analysis: None }, Some(info));
    };

    merge_alias_core_parameters(obj, &alias.core_parameters);
    if alias.is_multi_target() {
        info.model = Some(alias.alias.clone());
        (
            ProxyBodyPrep::MultiTarget {
                alias,
                deferred_json: val,
                analysis: None,
            },
            Some(info),
        )
    } else {
        obj.insert(
            "model".to_owned(),
            serde_json::Value::String(alias.target_model.clone()),
        );
        info.model = Some(alias.target_model.clone());
        let prep = match serde_json::to_vec(&val) {
            Ok(serialized) => ProxyBodyPrep::SingleTarget {
                body: Bytes::from(serialized),
                analysis: None,
                default_priority: alias.default_priority,
            },
            Err(_) => ProxyBodyPrep::Passthrough { analysis: None },
        };
        (prep, Some(info))
    }
}

/// Inspect a JSON inference request body against configured [`ModelAlias`] entries.
///
/// Merges default `core_parameters` (caller values always win). Single-target non-wildcard
/// aliases rewrite `"model"` immediately; multi-target and wildcard aliases defer `"model"`
/// rewriting until a specific backend is chosen so prefix hashing stays canonical across
/// heterogeneous backends and failover rewrites to the retry backend's model ID.
pub fn prepare_alias_request<'a>(
    body: &[u8],
    aliases: &'a [ModelAlias],
) -> Option<PreparedAliasRequest<'a>> {
    if aliases.is_empty() || body.is_empty() {
        return None;
    }
    let mut val: serde_json::Value = serde_json::from_slice(body).ok()?;
    let obj = val.as_object_mut()?;
    let req_model = obj.get("model").and_then(|v| v.as_str())?;
    let alias = aliases.iter().find(|a| a.alias == req_model)?;

    merge_alias_core_parameters(obj, &alias.core_parameters);

    if alias.is_multi_target() {
        let mut prefix_analysis = extract_request_prefix_from_value(&val);
        if prefix_analysis.model.is_none() {
            prefix_analysis.model = Some(alias.alias.clone());
        }
        let serialized = serde_json::to_vec(&val).ok().map(Bytes::from)?;
        Some(PreparedAliasRequest {
            alias,
            body: serialized,
            prefix_analysis,
            deferred_json: Some(val),
        })
    } else {
        obj.insert(
            "model".to_owned(),
            serde_json::Value::String(alias.target_model.clone()),
        );
        let mut prefix_analysis = extract_request_prefix_from_value(&val);
        if prefix_analysis.model.is_none() {
            prefix_analysis.model = Some(alias.target_model.clone());
        }
        let serialized = serde_json::to_vec(&val).ok().map(Bytes::from)?;
        Some(PreparedAliasRequest {
            alias,
            body: serialized,
            prefix_analysis,
            deferred_json: None,
        })
    }
}

/// Rewrite `"model"` in a retained JSON payload for a selected backend and serialize it.
pub fn rewrite_json_model(base: &serde_json::Value, target_model: &str) -> Option<Bytes> {
    let mut cloned = base.clone();
    rewrite_json_model_in_place(&mut cloned, target_model)
}

/// Mutate `"model"` in place on an owned JSON payload and serialize it without cloning
/// the full request tree (including large prompt/tool/image payloads).
pub fn rewrite_json_model_in_place(
    base: &mut serde_json::Value,
    target_model: &str,
) -> Option<Bytes> {
    let obj = base.as_object_mut()?;
    obj.insert(
        "model".to_owned(),
        serde_json::Value::String(target_model.to_owned()),
    );
    serde_json::to_vec(base).ok().map(Bytes::from)
}

/// Rewrite a JSON inference request body when `"model"` matches a configured [`ModelAlias`].
///
/// Rewrites `"model"` to `alias.target_model` and injects each configured `(k, v)` into top-level
/// `"core_parameters"` only when `k` is not already supplied by the caller.
/// Returns `None` on fast path (no aliases configured, empty body, non-JSON, or non-matching model).
pub fn rewrite_alias_request(body: &[u8], aliases: &[ModelAlias]) -> Option<Bytes> {
    if aliases.is_empty() || body.is_empty() {
        return None;
    }
    let mut val: serde_json::Value = serde_json::from_slice(body).ok()?;
    let obj = val.as_object_mut()?;
    let req_model = obj.get("model").and_then(|v| v.as_str())?;
    let alias = aliases.iter().find(|a| a.alias == req_model)?;

    obj.insert(
        "model".to_owned(),
        serde_json::Value::String(alias.target_model.clone()),
    );
    merge_alias_core_parameters(obj, &alias.core_parameters);

    serde_json::to_vec(&val).ok().map(Bytes::from)
}

/// Configuration for [`Router`].
#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub policy: RoutingPolicy,
    pub shared_selene: bool,
    pub prefill_busy_threshold: u64,
    pub prefix_lru_entries: usize,
    pub unhealthy_threshold: u32,
    pub max_prefix_imbalance: Option<u64>,
    pub max_queue_depth: usize,
    pub queue_timeout_ms: u64,
    pub soft_cap_wait_ms: u64,
    pub aliases: Vec<ModelAlias>,
}

impl RouterConfig {
    /// Effective active-request lead a prefix-sticky backend may hold over the
    /// least-loaded peer before spilling (`0` disables imbalance spillover).
    pub fn effective_max_prefix_imbalance(&self) -> u64 {
        self.max_prefix_imbalance
            .unwrap_or(if self.shared_selene { 1 } else { 2 })
    }
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            prefill_busy_threshold: 4096,
            prefix_lru_entries: crate::prefix::DEFAULT_PREFIX_LRU_ENTRIES,
            unhealthy_threshold: 3,
            max_prefix_imbalance: None,
            max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            queue_timeout_ms: DEFAULT_QUEUE_TIMEOUT_MS,
            soft_cap_wait_ms: DEFAULT_SOFT_CAP_WAIT_MS,
            aliases: Vec::new(),
        }
    }
}

/// Per-backend state tracked by the router.
pub struct BackendNode {
    pub index: usize,
    pub id: String,
    pub url: String,
    weight_bits: AtomicU64,
    draining: AtomicBool,
    reserve: AtomicUsize,
    soft_cap: AtomicUsize,
    pub telemetry: AtomicTelemetry,
    pub inflight_requests: AtomicUsize,
    pub inflight_prefill_tokens: AtomicU64,
    pub routed_total: AtomicU64,
    pub routed_prefix_hit: AtomicU64,
    pub routed_response_pin: AtomicU64,
    pub routed_continuation_pin: AtomicU64,
    pub routed_adapter_cohort: AtomicU64,
    pub routed_soft_pd: AtomicU64,
    pub routed_least_loaded: AtomicU64,
    pub routed_fallback: AtomicU64,
    pub failovers_total: AtomicU64,
    pub aborts_total: AtomicU64,
    pub errors_total: AtomicU64,
    pub prefix_clears_total: AtomicU64,
    /// `(dispatch_seq, optimistic_cohort)` unified under a single lock to eliminate TOCTOU
    /// between scrape sync and concurrent dispatches/rollbacks.
    optimistic_cohort: RwLock<(u64, Option<CanonicalCohort>)>,
}

impl BackendNode {
    fn new(index: usize, spec: BackendSpec) -> Self {
        Self {
            index,
            id: spec.id,
            url: spec.url,
            weight_bits: AtomicU64::new(spec.weight.to_bits()),
            draining: AtomicBool::new(spec.draining),
            reserve: AtomicUsize::new(spec.reserve),
            soft_cap: AtomicUsize::new(spec.soft_cap),
            telemetry: AtomicTelemetry::new(),
            inflight_requests: AtomicUsize::new(0),
            inflight_prefill_tokens: AtomicU64::new(0),
            routed_total: AtomicU64::new(0),
            routed_prefix_hit: AtomicU64::new(0),
            routed_response_pin: AtomicU64::new(0),
            routed_continuation_pin: AtomicU64::new(0),
            routed_adapter_cohort: AtomicU64::new(0),
            routed_soft_pd: AtomicU64::new(0),
            routed_least_loaded: AtomicU64::new(0),
            routed_fallback: AtomicU64::new(0),
            failovers_total: AtomicU64::new(0),
            aborts_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            prefix_clears_total: AtomicU64::new(0),
            optimistic_cohort: RwLock::new((0, None)),
        }
    }

    #[inline]
    pub fn cohort_dispatch_seq(&self) -> u64 {
        self.optimistic_cohort
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .0
    }

    /// Record the cohort most recently dispatched to this backend so back-to-back requests
    /// stick before the next `GET /v1/adapters` scrape completes. Returns `(seq, previous)`
    /// for conditional rollback if the upstream connection or request fails.
    pub fn set_optimistic_cohort(&self, cohort: CanonicalCohort) -> (u64, Option<CanonicalCohort>) {
        let mut guard = self
            .optimistic_cohort
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.0 = guard.0.wrapping_add(1);
        let prev = guard.1.replace(cohort);
        (guard.0, prev)
    }

    /// Revert an optimistic cohort update if no newer dispatch or clear superseded `dispatch_seq`.
    pub fn rollback_optimistic_cohort(&self, dispatch_seq: u64, previous: Option<CanonicalCohort>) {
        let mut guard = self
            .optimistic_cohort
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if guard.0 == dispatch_seq {
            guard.1 = previous;
        }
    }

    /// Clear optimistic cohort override when a fresh `GET /v1/adapters` scrape finishes
    /// without any intervening adapter dispatch (prevents stale-scrape regression).
    pub fn sync_scraped_cohort(&self, seq_before_scrape: u64) {
        let mut guard = self
            .optimistic_cohort
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if guard.0 == seq_before_scrape {
            guard.1 = None;
        }
    }

    /// Clear optimistic cohort unconditionally (e.g. on backend restart).
    pub fn clear_optimistic_cohort(&self) {
        let mut guard = self
            .optimistic_cohort
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.0 = guard.0.wrapping_add(1);
        guard.1 = None;
    }

    /// Effective active adapter cohort (optimistic recent dispatch, falling back to scraped truth).
    pub fn effective_active_cohort(&self) -> CanonicalCohort {
        if let Some(ref c) = self
            .optimistic_cohort
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .1
        {
            return c.clone();
        }
        self.telemetry.adapters_cache().active_cohort
    }

    #[inline]
    pub fn weight(&self) -> f64 {
        f64::from_bits(self.weight_bits.load(Ordering::Acquire))
    }

    pub fn set_weight(&self, weight: f64) -> Result<(), String> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(format!(
                "invalid weight {weight} for backend '{}': weight must be finite and > 0",
                self.id
            ));
        }
        self.weight_bits.store(weight.to_bits(), Ordering::Release);
        Ok(())
    }

    #[inline]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub fn set_draining(&self, draining: bool) -> bool {
        self.draining.swap(draining, Ordering::AcqRel)
    }

    #[inline]
    pub fn reserve(&self) -> usize {
        self.reserve.load(Ordering::Acquire)
    }

    pub fn set_reserve(&self, reserve: usize) {
        self.reserve.store(reserve, Ordering::Release);
    }

    #[inline]
    pub fn soft_cap(&self) -> usize {
        self.soft_cap.load(Ordering::Acquire)
    }

    pub fn set_soft_cap(&self, soft_cap: usize) {
        self.soft_cap.store(soft_cap, Ordering::Release);
    }

    pub fn inflight_requests(&self) -> usize {
        self.inflight_requests.load(Ordering::Acquire)
    }

    pub fn inflight_prefill_tokens(&self) -> u64 {
        self.inflight_prefill_tokens.load(Ordering::Acquire)
    }

    fn release_prefill_tokens(&self, tokens: u64) {
        if tokens == 0 {
            return;
        }
        let mut cur = self.inflight_prefill_tokens.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(tokens);
            match self.inflight_prefill_tokens.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn record_reason(&self, reason: RouteReason) {
        self.routed_total.fetch_add(1, Ordering::Relaxed);
        match reason {
            RouteReason::PrefixHit => self.routed_prefix_hit.fetch_add(1, Ordering::Relaxed),
            RouteReason::ResponsePin => self.routed_response_pin.fetch_add(1, Ordering::Relaxed),
            RouteReason::ContinuationPin => {
                self.routed_continuation_pin.fetch_add(1, Ordering::Relaxed)
            }
            RouteReason::AdapterCohort => {
                self.routed_adapter_cohort.fetch_add(1, Ordering::Relaxed)
            }
            RouteReason::SoftPd => self.routed_soft_pd.fetch_add(1, Ordering::Relaxed),
            RouteReason::LeastLoaded => self.routed_least_loaded.fetch_add(1, Ordering::Relaxed),
            RouteReason::Fallback => self.routed_fallback.fetch_add(1, Ordering::Relaxed),
        };
    }
}

/// Lock-free Prometheus histogram + 256-sample rolling ring for Time-To-First-Token (`iris_ttft_seconds`).
const TTFT_BUCKETS_SECS: [f64; 9] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];
const TTFT_RING_LEN: usize = 256;

/// Live rolling TTFT quantile summary exposed in `GET /status`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TtftSummary {
    pub count: u64,
    pub window_samples: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub avg_ms: f64,
}

struct TtftHistogram {
    buckets: [AtomicU64; 9],
    count: AtomicU64,
    sum_micros: AtomicU64,
    /// Lock-free ring buffer storing recent TTFT observations in microseconds (`0` = unwritten).
    recent_micros: [AtomicU32; TTFT_RING_LEN],
    recent_cursor: AtomicU64,
}

impl Default for TtftHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_micros: AtomicU64::new(0),
            recent_micros: std::array::from_fn(|_| AtomicU32::new(0)),
            recent_cursor: AtomicU64::new(0),
        }
    }
}

impl TtftHistogram {
    fn observe(&self, elapsed: std::time::Duration) {
        let secs = elapsed.as_secs_f64();
        let micros = elapsed.as_micros().min(u64::MAX as u128) as u64;
        for (i, &le) in TTFT_BUCKETS_SECS.iter().enumerate() {
            if secs <= le {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(micros, Ordering::Relaxed);

        let slot = (self.recent_cursor.fetch_add(1, Ordering::AcqRel) as usize) % TTFT_RING_LEN;
        let sample_us = (micros.min(u32::MAX as u64) as u32).max(1);
        self.recent_micros[slot].store(sample_us, Ordering::Release);
    }

    fn summary(&self) -> TtftSummary {
        let count = self.count.load(Ordering::Relaxed);
        let written = self
            .recent_cursor
            .load(Ordering::Acquire)
            .min(TTFT_RING_LEN as u64) as usize;
        let mut samples = Vec::with_capacity(written);
        for slot in &self.recent_micros[..written] {
            let v = slot.load(Ordering::Acquire);
            if v > 0 {
                samples.push(v);
            }
        }
        if samples.is_empty() {
            return TtftSummary {
                count,
                window_samples: 0,
                p50_ms: 0.0,
                p95_ms: 0.0,
                avg_ms: 0.0,
            };
        }
        samples.sort_unstable();
        let sum_us: u64 = samples.iter().map(|&v| u64::from(v)).sum();
        let avg_ms = round_tenths_positive((sum_us as f64 / samples.len() as f64) / 1000.0);
        let p50_ms = round_tenths_positive(sorted_quantile_us(&samples, 0.50) / 1000.0);
        let p95_ms = round_tenths_positive(sorted_quantile_us(&samples, 0.95) / 1000.0);
        TtftSummary {
            count,
            window_samples: samples.len(),
            p50_ms,
            p95_ms,
            avg_ms,
        }
    }
}

fn sorted_quantile_us(sorted: &[u32], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return f64::from(sorted[0]);
    }
    let pos = q.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - lo as f64;
    f64::from(sorted[lo]) * (1.0 - frac) + f64::from(sorted[hi]) * frac
}

#[inline]
fn round_tenths(v: f64) -> f64 {
    if !v.is_finite() || v <= 0.0 {
        0.0
    } else {
        (v * 10.0).round() / 10.0
    }
}

#[inline]
fn round_tenths_positive(v: f64) -> f64 {
    if !v.is_finite() || v <= 0.0 {
        0.0
    } else {
        ((v * 10.0).round() / 10.0).max(0.1)
    }
}

/// Snapshot returned by admin drain / undrain operations.
#[derive(Debug, Clone, Serialize)]
pub struct BackendDrainStatus {
    pub id: String,
    pub draining: bool,
    pub health: HealthState,
    pub inflight_requests: usize,
    pub inflight_prefill_tokens: u64,
    pub healthy_backends: usize,
    pub draining_backends: usize,
    pub total_backends: usize,
    pub prefix_cleared: bool,
}

/// Per-backend fields accepted by live Tier-1 reload (`SIGHUP` / `POST /admin/reload`).
#[derive(Debug, Clone, PartialEq)]
pub struct BackendReloadSpec {
    pub id: String,
    pub url: String,
    pub weight: f64,
    pub draining: Option<bool>,
    pub reserve: Option<usize>,
    pub soft_cap: Option<usize>,
}

/// Atomic Tier-1 live-reload update for [`Router`] (weights, aliases, policy, thresholds,
/// queue settings, slush reserve / soft_cap, and optional explicit drain flags; preserves
/// backend topology and warm prefix LRU).
#[derive(Debug, Clone)]
pub struct RouterReload {
    pub policy: RoutingPolicy,
    pub shared_selene: bool,
    pub prefill_busy_threshold: u64,
    pub max_prefix_imbalance: Option<u64>,
    pub unhealthy_threshold: u32,
    pub max_queue_depth: usize,
    pub queue_timeout_ms: u64,
    pub soft_cap_wait_ms: u64,
    pub aliases: Vec<ModelAlias>,
    pub backends: Vec<BackendReloadSpec>,
}

/// Summary returned after a successful live reload.
#[derive(Debug, Clone, Serialize)]
pub struct ReloadSummary {
    pub status: &'static str,
    pub policy: RoutingPolicy,
    pub shared_selene: bool,
    pub max_prefix_imbalance: u64,
    pub prefill_busy_threshold: u64,
    pub max_queue_depth: usize,
    pub queue_timeout_ms: u64,
    pub soft_cap_wait_ms: u64,
    pub aliases_count: usize,
    pub backends_updated: usize,
}

struct QueueWaiter {
    id: u64,
    priority: RequestPriority,
    backend_mask: u64,
    promote_at: Instant,
    last_tried_gen: u64,
    in_flight_wake: bool,
    notify: Arc<Notify>,
}

impl QueueWaiter {
    fn effective_priority(&self, now: Instant) -> RequestPriority {
        if self.priority == RequestPriority::Low && now >= self.promote_at {
            RequestPriority::Normal
        } else {
            self.priority
        }
    }
}

struct BackfillQueueState {
    next_id: u64,
    generation: u64,
    pending_wakeups: usize,
    shutting_down: bool,
    waiters: Vec<QueueWaiter>,
}

struct BackfillQueue {
    max_depth_live: AtomicUsize,
    shutting_down: AtomicBool,
    state: Mutex<BackfillQueueState>,
    depth_high: AtomicUsize,
    depth_normal: AtomicUsize,
    depth_low: AtomicUsize,
    enqueued_total: AtomicU64,
    admitted_total: AtomicU64,
    backfilled_fast_total: AtomicU64,
    burst_soft_cap_total: AtomicU64,
    rejected_full_total: AtomicU64,
    timed_out_total: AtomicU64,
    cancelled_total: AtomicU64,
    aborted_total: AtomicU64,
}

impl BackfillQueue {
    fn new(max_depth: usize) -> Self {
        Self {
            max_depth_live: AtomicUsize::new(max_depth),
            shutting_down: AtomicBool::new(false),
            state: Mutex::new(BackfillQueueState {
                next_id: 1,
                generation: 1,
                pending_wakeups: 0,
                shutting_down: false,
                waiters: Vec::new(),
            }),
            depth_high: AtomicUsize::new(0),
            depth_normal: AtomicUsize::new(0),
            depth_low: AtomicUsize::new(0),
            enqueued_total: AtomicU64::new(0),
            admitted_total: AtomicU64::new(0),
            backfilled_fast_total: AtomicU64::new(0),
            burst_soft_cap_total: AtomicU64::new(0),
            rejected_full_total: AtomicU64::new(0),
            timed_out_total: AtomicU64::new(0),
            cancelled_total: AtomicU64::new(0),
            aborted_total: AtomicU64::new(0),
        }
    }

    #[inline]
    fn set_max_depth(&self, max_depth: usize) {
        self.max_depth_live.store(max_depth, Ordering::Release);
    }

    #[inline]
    fn depth_total(&self) -> usize {
        self.depth_high.load(Ordering::Acquire)
            + self.depth_normal.load(Ordering::Acquire)
            + self.depth_low.load(Ordering::Acquire)
    }

    #[inline]
    fn inc_depth(&self, priority: RequestPriority) {
        match priority {
            RequestPriority::High => self.depth_high.fetch_add(1, Ordering::AcqRel),
            RequestPriority::Normal => self.depth_normal.fetch_add(1, Ordering::AcqRel),
            RequestPriority::Low => self.depth_low.fetch_add(1, Ordering::AcqRel),
        };
    }

    #[inline]
    fn dec_depth(&self, priority: RequestPriority) {
        let counter = match priority {
            RequestPriority::High => &self.depth_high,
            RequestPriority::Normal => &self.depth_normal,
            RequestPriority::Low => &self.depth_low,
        };
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(1);
            match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn blocked_mask_locked(
        state: &BackfillQueueState,
        priority: RequestPriority,
        now: Instant,
    ) -> u64 {
        state.waiters.iter().fold(0u64, |mask, w| {
            if w.effective_priority(now) >= priority {
                mask | w.backend_mask
            } else {
                mask
            }
        })
    }

    /// Wake at most ONE highest-priority untried waiter at a time (`in_flight == 0`) so
    /// concurrent slot releases and bulk wakeups (`reload` / `undrain`) strictly preserve
    /// `High > Normal > Low` + FIFO order without Tokio scheduling races.
    fn wake_next_untried_locked(state: &mut BackfillQueueState, now: Instant) {
        let in_flight = state.waiters.iter().filter(|w| w.in_flight_wake).count();
        if in_flight > 0 {
            return;
        }
        if state.pending_wakeups == 0 {
            return;
        }
        let next_pos = state
            .waiters
            .iter()
            .enumerate()
            .filter(|(_, w)| !w.in_flight_wake && w.last_tried_gen < state.generation)
            .max_by(|(_, a), (_, b)| {
                a.effective_priority(now)
                    .cmp(&b.effective_priority(now))
                    .then_with(|| b.id.cmp(&a.id))
            })
            .map(|(i, _)| i);
        if let Some(pos) = next_pos {
            state.waiters[pos].in_flight_wake = true;
            state.waiters[pos].notify.notify_one();
        } else {
            state.pending_wakeups = 0;
        }
    }

    fn notify_slots_available(&self, slots: usize) {
        if slots == 0 {
            return;
        }
        if self.max_depth_live.load(Ordering::Acquire) == 0 && self.depth_total() == 0 {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.generation = state.generation.wrapping_add(1).max(1);
        if state.waiters.is_empty() {
            state.pending_wakeups = 0;
            return;
        }
        state.pending_wakeups = state
            .pending_wakeups
            .saturating_add(slots)
            .min(MAX_PENDING_WAKEUPS);
        Self::wake_next_untried_locked(&mut state, Instant::now());
    }

    #[inline]
    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    fn begin_shutdown(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.shutting_down = true;
        self.shutting_down.store(true, Ordering::Release);
        for w in &state.waiters {
            w.notify.notify_one();
        }
    }

    fn status(&self, cfg: &RouterConfig) -> BackfillQueueStatus {
        let dh = self.depth_high.load(Ordering::Acquire);
        let dn = self.depth_normal.load(Ordering::Acquire);
        let dl = self.depth_low.load(Ordering::Acquire);
        BackfillQueueStatus {
            enabled: cfg.max_queue_depth > 0,
            max_depth: cfg.max_queue_depth,
            queue_timeout_ms: cfg.queue_timeout_ms,
            soft_cap_wait_ms: cfg.soft_cap_wait_ms,
            depth: dh + dn + dl,
            depth_high: dh,
            depth_normal: dn,
            depth_low: dl,
            enqueued_total: self.enqueued_total.load(Ordering::Relaxed),
            admitted_total: self.admitted_total.load(Ordering::Relaxed),
            backfilled_fast_total: self.backfilled_fast_total.load(Ordering::Relaxed),
            burst_soft_cap_total: self.burst_soft_cap_total.load(Ordering::Relaxed),
            rejected_full_total: self.rejected_full_total.load(Ordering::Relaxed),
            timed_out_total: self.timed_out_total.load(Ordering::Relaxed),
            cancelled_total: self.cancelled_total.load(Ordering::Relaxed),
            aborted_total: self.aborted_total.load(Ordering::Relaxed),
        }
    }
}

struct QueueWaiterGuard<'a> {
    queue: &'a BackfillQueue,
    id: u64,
    priority: RequestPriority,
    active: bool,
}

impl QueueWaiterGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for QueueWaiterGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = state.waiters.iter().position(|w| w.id == self.id) {
            let removed = state.waiters.remove(pos);
            self.queue.dec_depth(self.priority);
            self.queue.cancelled_total.fetch_add(1, Ordering::Relaxed);
            if removed.in_flight_wake || removed.last_tried_gen < state.generation {
                BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
            }
        }
    }
}

fn validate_aliases(aliases: &[ModelAlias]) -> Result<(), String> {
    let mut seen_aliases = HashSet::with_capacity(aliases.len());
    for alias in aliases {
        if alias.alias.trim().is_empty() {
            return Err("empty model alias name".to_owned());
        }
        if alias.target_model.trim().is_empty()
            || alias.target_models.is_empty()
            || alias.target_models.iter().any(|t| t.trim().is_empty())
        {
            return Err(format!("empty target model for alias '{}'", alias.alias));
        }
        if alias.target_models.len() > 1 && alias.target_models.iter().any(|t| t == "*") {
            return Err(format!(
                "invalid alias '{}': wildcard '*' cannot be combined with explicit targets",
                alias.alias
            ));
        }
        if !seen_aliases.insert(alias.alias.clone()) {
            return Err(format!("duplicate model alias '{}'", alias.alias));
        }
    }
    Ok(())
}

/// Core Prefix-Sticky + Soft-PD scheduler.
pub struct Router {
    backends: Vec<Arc<BackendNode>>,
    prefix_index: PrefixIndex,
    response_pins: ResponsePinIndex,
    continuation_pins: ResponsePinIndex,
    config: RwLock<Arc<RouterConfig>>,
    unhealthy_threshold_live: Arc<AtomicU32>,
    rr_cursor: AtomicUsize,
    ttft: TtftHistogram,
    priority_high_total: AtomicU64,
    priority_normal_total: AtomicU64,
    priority_low_total: AtomicU64,
    queue: BackfillQueue,
    started_at: Instant,
}

impl Router {
    pub fn new(specs: Vec<BackendSpec>, config: RouterConfig) -> Result<Arc<Self>, String> {
        if specs.is_empty() {
            return Err("at least one --backend is required".to_owned());
        }
        if specs.len() > MAX_BACKENDS {
            return Err(format!("at most {MAX_BACKENDS} backends are supported"));
        }
        if config.queue_timeout_ms == 0 {
            return Err("queue_timeout_ms must be > 0".to_owned());
        }
        let mut seen = HashSet::with_capacity(specs.len());
        let mut backends = Vec::with_capacity(specs.len());
        for (idx, mut spec) in specs.into_iter().enumerate() {
            validate_backend_id(&spec.id)?;
            spec.url = validate_backend_url(&spec.url)?;
            if !spec.weight.is_finite() || spec.weight <= 0.0 {
                return Err(format!(
                    "invalid weight {} for backend '{}': weight must be finite and > 0",
                    spec.weight, spec.id
                ));
            }
            if !seen.insert(spec.id.clone()) {
                return Err(format!("duplicate backend id '{}'", spec.id));
            }
            backends.push(Arc::new(BackendNode::new(idx, spec)));
        }

        validate_aliases(&config.aliases)?;

        let prefix_index = PrefixIndex::new(config.prefix_lru_entries);
        let response_pins = ResponsePinIndex::new(DEFAULT_RESPONSE_PIN_LRU_ENTRIES);
        let continuation_pins = ResponsePinIndex::new(DEFAULT_CONTINUATION_PIN_LRU_ENTRIES);
        let unhealthy_threshold_live = Arc::new(AtomicU32::new(config.unhealthy_threshold.max(1)));
        let max_queue_depth = config.max_queue_depth;
        Ok(Arc::new(Self {
            backends,
            prefix_index,
            response_pins,
            continuation_pins,
            config: RwLock::new(Arc::new(config)),
            unhealthy_threshold_live,
            rr_cursor: AtomicUsize::new(0),
            ttft: TtftHistogram::default(),
            priority_high_total: AtomicU64::new(0),
            priority_normal_total: AtomicU64::new(0),
            priority_low_total: AtomicU64::new(0),
            queue: BackfillQueue::new(max_queue_depth),
            started_at: Instant::now(),
        }))
    }

    fn record_priority(&self, priority: RequestPriority) {
        match priority {
            RequestPriority::High => self.priority_high_total.fetch_add(1, Ordering::Relaxed),
            RequestPriority::Normal => self.priority_normal_total.fetch_add(1, Ordering::Relaxed),
            RequestPriority::Low => self.priority_low_total.fetch_add(1, Ordering::Relaxed),
        };
    }

    /// Current number of requests waiting in the priority backfill queue.
    #[inline]
    pub fn backfill_queue_depth(&self) -> usize {
        self.queue.depth_total()
    }

    /// Snapshot of priority backfill queue configuration, live depth, and cumulative counters.
    pub fn backfill_queue_status(&self) -> BackfillQueueStatus {
        let cfg = self.config();
        self.queue.status(&cfg)
    }

    /// Wake the highest-priority eligible queued waiter when a single backend slot opens.
    #[inline]
    pub fn notify_slot_available(&self) {
        self.queue.notify_slots_available(1);
    }

    /// Wake up to `slots` highest-priority queued waiters (e.g., on undrain, reload, or health recovery).
    #[inline]
    pub fn notify_slots_available(&self, slots: usize) {
        self.queue.notify_slots_available(slots);
    }

    /// Wake every queued waiter immediately with [`QueueError::ShuttingDown`] during graceful shutdown.
    pub fn begin_shutdown(&self) {
        self.queue.begin_shutdown();
    }

    pub fn backends(&self) -> &[Arc<BackendNode>] {
        &self.backends
    }

    pub fn config(&self) -> Arc<RouterConfig> {
        self.config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Live-reloadable atomic `unhealthy_threshold` shared with background scrapers.
    pub fn unhealthy_threshold_atomic(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.unhealthy_threshold_live)
    }

    pub fn prefix_index(&self) -> &PrefixIndex {
        &self.prefix_index
    }

    pub fn response_pins(&self) -> &ResponsePinIndex {
        &self.response_pins
    }

    pub fn continuation_pins(&self) -> &ResponsePinIndex {
        &self.continuation_pins
    }

    /// Record ownership of a stateful `/v1/responses` ID on `backend_idx`.
    pub fn record_response_pin(&self, response_id: &str, backend_idx: usize) {
        if backend_idx < self.backends.len() {
            self.response_pins.insert(response_id, backend_idx);
        }
    }

    /// Remove a deleted `/v1/responses` ID from the pin table.
    pub fn remove_response_pin(&self, response_id: &str) {
        self.response_pins.remove(response_id);
    }

    /// Record ownership of a `flare.continuations.v1.ContinuationService` ID on `backend_idx`.
    pub fn record_continuation_pin(&self, continuation_id: &str, backend_idx: usize) {
        if backend_idx < self.backends.len() {
            self.continuation_pins.insert(continuation_id, backend_idx);
        }
    }

    /// Remove a deleted `ContinuationService` ID from the pin table.
    pub fn remove_continuation_pin(&self, continuation_id: &str) {
        self.continuation_pins.remove(continuation_id);
    }

    /// Count of routable healthy backends (`health == Healthy && !draining`).
    pub fn healthy_count(&self) -> usize {
        self.backends
            .iter()
            .filter(|b| b.telemetry.health() == HealthState::Healthy && !b.is_draining())
            .count()
    }

    /// Count of backends currently marked draining.
    pub fn draining_count(&self) -> usize {
        self.backends.iter().filter(|b| b.is_draining()).count()
    }

    /// Live rolling TTFT summary from the lock-free 256-sample ring.
    pub fn ttft_summary(&self) -> TtftSummary {
        self.ttft.summary()
    }

    /// Observe a synthetic TTFT duration (primarily for testing quantile reporting).
    pub fn observe_ttft(&self, elapsed: std::time::Duration) {
        self.ttft.observe(elapsed);
    }

    /// Clear stale warm-prefix and stateful response-pin entries when a backend process
    /// restart is detected (`flare_uptime_seconds` drop or monotonic cache-counter reset).
    pub fn on_backend_restarted(&self, backend_idx: usize) {
        if let Some(backend) = self.backends.get(backend_idx) {
            self.prefix_index.clear_backend(backend_idx);
            self.response_pins.clear_backend(backend_idx);
            self.continuation_pins.clear_backend(backend_idx);
            backend.clear_optimistic_cohort();
            backend.telemetry.update_selene_scope(None);
            backend.prefix_clears_total.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "iris detected restart on backend '{}'; cleared stale warm-prefix, response-pin, and continuation-pin entries",
                backend.id
            );
        }
    }

    /// Set or clear draining state for backend `id`, optionally clearing its warm prefix bits
    /// and stateful `/v1/responses` + `ContinuationService` pins.
    pub fn set_backend_draining(
        &self,
        id: &str,
        draining: bool,
        clear_prefix: bool,
    ) -> Result<BackendDrainStatus, String> {
        let Some(backend) = self.backends.iter().find(|b| b.id == id) else {
            return Err(format!("unknown backend '{id}'"));
        };
        backend.set_draining(draining);
        if clear_prefix {
            self.prefix_index.clear_backend(backend.index);
            self.response_pins.clear_backend(backend.index);
            self.continuation_pins.clear_backend(backend.index);
            backend.prefix_clears_total.fetch_add(1, Ordering::Relaxed);
        }
        if !draining {
            self.notify_slots_available(usize::MAX);
        }
        Ok(BackendDrainStatus {
            id: backend.id.clone(),
            draining: backend.is_draining(),
            health: backend.telemetry.health(),
            inflight_requests: backend.inflight_requests(),
            inflight_prefill_tokens: backend.inflight_prefill_tokens(),
            healthy_backends: self.healthy_count(),
            draining_backends: self.draining_count(),
            total_backends: self.backends.len(),
            prefix_cleared: clear_prefix,
        })
    }

    /// JSON listing of all backends for `GET /admin/backends`.
    pub fn backends_admin_json(&self) -> serde_json::Value {
        let items: Vec<serde_json::Value> = self
            .backends
            .iter()
            .map(|b| {
                serde_json::json!({
                    "id": b.id,
                    "url": b.url,
                    "weight": b.weight(),
                    "reserve": b.reserve(),
                    "soft_cap": b.soft_cap(),
                    "health": b.telemetry.health(),
                    "draining": b.is_draining(),
                    "inflight_requests": b.inflight_requests(),
                    "inflight_prefill_tokens": b.inflight_prefill_tokens(),
                })
            })
            .collect();
        serde_json::json!({
            "healthy_backends": self.healthy_count(),
            "draining_backends": self.draining_count(),
            "total_backends": self.backends.len(),
            "backends": items,
        })
    }

    /// Atomically validate and apply a Tier-1 live config reload (weights, aliases, policy,
    /// Soft-PD thresholds, slush reserve / soft_cap, queue limits, and optional explicit drain
    /// flags) without losing warm prefix LRU.
    pub fn reload(&self, update: RouterReload) -> Result<ReloadSummary, String> {
        validate_aliases(&update.aliases)?;
        if update.queue_timeout_ms == 0 {
            return Err("queue_timeout_ms must be > 0".to_owned());
        }

        if update.backends.len() != self.backends.len() {
            return Err(format!(
                "live reload cannot add or remove backends (running {}, config has {}); restart iris to change backend topology",
                self.backends.len(),
                update.backends.len()
            ));
        }

        struct ReloadBackendUpdate {
            idx: usize,
            weight: f64,
            draining: Option<bool>,
            reserve: Option<usize>,
            soft_cap: Option<usize>,
        }

        let mut seen = HashSet::with_capacity(update.backends.len());
        let mut updates: Vec<ReloadBackendUpdate> = Vec::with_capacity(update.backends.len());
        for spec in &update.backends {
            if !seen.insert(spec.id.as_str()) {
                return Err(format!(
                    "duplicate backend id '{}' in reload config",
                    spec.id
                ));
            }
            if !spec.weight.is_finite() || spec.weight <= 0.0 {
                return Err(format!(
                    "invalid weight {} for backend '{}': weight must be finite and > 0",
                    spec.weight, spec.id
                ));
            }
            let Some(existing) = self.backends.iter().find(|b| b.id == spec.id) else {
                return Err(format!(
                    "live reload cannot add unknown backend '{}'; restart iris to change backend topology",
                    spec.id
                ));
            };
            let norm_url = spec.url.trim().trim_end_matches('/');
            if existing.url != norm_url {
                return Err(format!(
                    "live reload cannot change URL for backend '{}' (running '{}', config '{}'); restart iris to change backend topology",
                    spec.id, existing.url, norm_url
                ));
            }
            updates.push(ReloadBackendUpdate {
                idx: existing.index,
                weight: spec.weight,
                draining: spec.draining,
                reserve: spec.reserve,
                soft_cap: spec.soft_cap,
            });
        }

        let mut guard = self.config.write().unwrap_or_else(|e| e.into_inner());
        let eff_unhealthy = update.unhealthy_threshold.max(1);
        let new_cfg = RouterConfig {
            policy: update.policy,
            shared_selene: update.shared_selene,
            prefill_busy_threshold: update.prefill_busy_threshold,
            prefix_lru_entries: guard.prefix_lru_entries,
            unhealthy_threshold: eff_unhealthy,
            max_prefix_imbalance: update.max_prefix_imbalance,
            max_queue_depth: update.max_queue_depth,
            queue_timeout_ms: update.queue_timeout_ms,
            soft_cap_wait_ms: update.soft_cap_wait_ms,
            aliases: update.aliases,
        };
        let max_queue_depth = new_cfg.max_queue_depth;
        let summary = ReloadSummary {
            status: "reloaded",
            policy: new_cfg.policy,
            shared_selene: new_cfg.shared_selene,
            max_prefix_imbalance: new_cfg.effective_max_prefix_imbalance(),
            prefill_busy_threshold: new_cfg.prefill_busy_threshold,
            max_queue_depth: new_cfg.max_queue_depth,
            queue_timeout_ms: new_cfg.queue_timeout_ms,
            soft_cap_wait_ms: new_cfg.soft_cap_wait_ms,
            aliases_count: new_cfg.aliases.len(),
            backends_updated: updates.len(),
        };
        // Keep the write guard held while publishing backend weight/drain/slush updates and
        // live unhealthy_threshold so concurrent reloads can never interleave torn state.
        *guard = Arc::new(new_cfg);
        self.unhealthy_threshold_live
            .store(eff_unhealthy, Ordering::Release);
        self.queue.set_max_depth(max_queue_depth);
        for upd in updates {
            let b = &self.backends[upd.idx];
            let _ = b.set_weight(upd.weight);
            if let Some(d) = upd.draining {
                b.set_draining(d);
            }
            if let Some(r) = upd.reserve {
                b.set_reserve(r);
            }
            if let Some(c) = upd.soft_cap {
                b.set_soft_cap(c);
            }
        }
        drop(guard);
        self.notify_slots_available(usize::MAX);

        Ok(summary)
    }

    /// Select the optimal backend and return an RAII [`RequestLease`] that tracks
    /// `inflight_requests` and `inflight_prefill_tokens` until TTFT / completion / drop.
    pub fn acquire(
        self: &Arc<Self>,
        analysis: Option<PrefixAnalysis>,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        match self.acquire_with_priority(
            analysis,
            RequestPriority::Normal,
            AcquireMode::Immediate,
            exclude_mask,
        ) {
            AcquireOutcome::Admitted(lease) => Some(lease),
            AcquireOutcome::ShouldQueue | AcquireOutcome::NoHealthyBackends => None,
        }
    }

    /// Select the optimal backend using explicit [`RequestPriority`] and [`AcquireMode`].
    pub fn acquire_with_priority(
        self: &Arc<Self>,
        analysis: Option<PrefixAnalysis>,
        priority: RequestPriority,
        mode: AcquireMode,
        exclude_mask: u64,
    ) -> AcquireOutcome {
        match self.acquire_inner(analysis, None, false, exclude_mask, priority, mode) {
            AcquireOutcomeInternal::Admitted(lease, _) => AcquireOutcome::Admitted(lease),
            AcquireOutcomeInternal::ShouldQueue => AcquireOutcome::ShouldQueue,
            AcquireOutcomeInternal::NoHealthyBackends => AcquireOutcome::NoHealthyBackends,
        }
    }

    /// Compute the bitmask of backends capable of serving a standard LLM/HTTP request
    /// (respecting `previous_response_id` pins, multi-target/wildcard aliases, discovered models,
    /// and `exclude_mask`) so the priority backfill queue prevents both alias priority inversion
    /// and cross-model / cross-tier HOL blocking without heap allocations.
    fn compute_request_backend_mask(
        &self,
        analysis: Option<&PrefixAnalysis>,
        exclude_mask: u64,
    ) -> u64 {
        let cfg = self.config();
        let num = self.backends.len();
        let requested_model = analysis.and_then(|a| a.model.as_deref());
        let matched_alias =
            requested_model.and_then(|model| cfg.aliases.iter().find(|a| a.alias == model));
        let backend_serves = |b: &BackendNode, model: &str| -> Option<bool> {
            if let Some(alias) = matched_alias {
                let cache = b.telemetry.models_cache();
                if cache.model_ids.is_empty() {
                    None
                } else {
                    Some(alias.matches_backend_models(&cache.model_ids))
                }
            } else {
                b.telemetry.serves_model(model)
            }
        };

        if let Some(pid) = analysis.and_then(|a| a.previous_response_id.as_deref())
            && let Some(pinned_idx) = self.response_pins.get(pid)
            && pinned_idx < num
            && (exclude_mask & (1u64 << pinned_idx)) == 0
        {
            let b = &self.backends[pinned_idx];
            let health = b.telemetry.health();
            let health_ok = !b.is_draining()
                && (health == HealthState::Healthy
                    || (health == HealthState::Sleeping
                        && !self.backends.iter().enumerate().any(|(i, other)| {
                            (exclude_mask & (1u64 << i)) == 0
                                && !other.is_draining()
                                && other.telemetry.health() == HealthState::Healthy
                        })));
            if health_ok {
                let model_ok = match requested_model {
                    Some(model) if backend_serves(b, model) == Some(false) => !self
                        .backends
                        .iter()
                        .any(|other| backend_serves(other, model) == Some(true)),
                    _ => true,
                };
                if model_ok {
                    return 1u64 << pinned_idx;
                }
            }
        }

        let mut all_non_excluded = 0u64;
        for i in 0..num {
            if (exclude_mask & (1u64 << i)) == 0 {
                all_non_excluded |= 1u64 << i;
            }
        }
        let Some(model) = requested_model else {
            return all_non_excluded;
        };
        let mut capable = 0u64;
        let mut all_know = true;
        for (i, backend) in self.backends.iter().enumerate() {
            if (all_non_excluded & (1u64 << i)) == 0 {
                continue;
            }
            match backend_serves(backend, model) {
                Some(true) => capable |= 1u64 << i,
                Some(false) => {}
                None => all_know = false,
            }
        }
        if capable != 0 {
            capable
        } else {
            let any_known_serves = self
                .backends
                .iter()
                .any(|b| backend_serves(b, model) == Some(true));
            if any_known_serves && all_know {
                0
            } else {
                all_non_excluded
            }
        }
    }

    /// Compute the bitmask of backends capable of serving an adapter-capable diffusion request
    /// (respecting model capability, discovered adapter cohorts, and `exclude_mask`).
    fn compute_adapter_backend_mask(&self, info: &AdapterRequestInfo, exclude_mask: u64) -> u64 {
        let cfg = self.config();
        let num = self.backends.len();
        let requested_model = info.model.as_deref();
        let matched_alias = if info.is_multipart {
            None
        } else {
            requested_model.and_then(|model| cfg.aliases.iter().find(|a| a.alias == model))
        };
        let backend_serves = |b: &BackendNode, model: &str| -> Option<bool> {
            if let Some(alias) = matched_alias {
                let cache = b.telemetry.models_cache();
                if cache.model_ids.is_empty() {
                    None
                } else {
                    Some(alias.matches_backend_models(&cache.model_ids))
                }
            } else {
                b.telemetry.serves_model(model)
            }
        };

        let mut mask = 0u64;
        for i in 0..num {
            if (exclude_mask & (1u64 << i)) == 0 {
                mask |= 1u64 << i;
            }
        }
        if let Some(model) = requested_model {
            let mut capable = 0u64;
            let mut all_know = true;
            for (i, backend) in self.backends.iter().enumerate() {
                if (mask & (1u64 << i)) == 0 {
                    continue;
                }
                match backend_serves(backend, model) {
                    Some(true) => capable |= 1u64 << i,
                    Some(false) => {}
                    None => all_know = false,
                }
            }
            if capable != 0 {
                mask = capable;
            } else {
                let any_known_serves = self
                    .backends
                    .iter()
                    .any(|b| backend_serves(b, model) == Some(true));
                if any_known_serves && all_know {
                    return 0;
                }
            }
        }

        if let Ok(ref specs) = info.adapters
            && !specs.is_empty()
        {
            let mut adapter_capable = 0u64;
            let mut all_supported = true;
            for (i, backend) in self.backends.iter().enumerate() {
                if (mask & (1u64 << i)) == 0 {
                    continue;
                }
                let cache = backend.telemetry.adapters_cache();
                if !cache.supported {
                    all_supported = false;
                }
                if cache.resolve_cohort(specs).is_some() {
                    adapter_capable |= 1u64 << i;
                }
            }
            if adapter_capable != 0 {
                mask = adapter_capable;
            } else {
                let any_known_resolves = self.backends.iter().any(|b| {
                    let c = b.telemetry.adapters_cache();
                    c.supported && c.resolve_cohort(specs).is_some()
                });
                if any_known_resolves && all_supported {
                    return 0;
                }
            }
        }
        mask
    }

    /// Acquire a backend lease with priority-aware slush protection, holding the request
    /// in the bounded priority backfill queue when `max_queue_depth > 0` and all eligible
    /// backends are saturated, slush-reserved, or at `soft_cap`.
    pub async fn acquire_or_queue(
        self: &Arc<Self>,
        analysis: Option<PrefixAnalysis>,
        priority: RequestPriority,
        exclude_mask: u64,
    ) -> Result<RequestLease, QueueError> {
        let req_mask = self.compute_request_backend_mask(analysis.as_ref(), exclude_mask);
        self.run_queued_acquire(priority, req_mask, exclude_mask, |mode, attempt_exclude| {
            self.acquire_inner(
                analysis.clone(),
                None,
                false,
                attempt_exclude,
                priority,
                mode,
            )
        })
        .await
    }

    /// Select the replica owning stateful `/v1/responses/{id}` (allowing live draining owners
    /// for read/cancel/delete operations) or fall back to normal scheduling if unpinned/unhealthy.
    pub fn acquire_for_response_id(
        self: &Arc<Self>,
        response_id: &str,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        self.acquire_for_response_id_with_priority(
            response_id,
            RequestPriority::Normal,
            exclude_mask,
        )
    }

    /// Priority-preserving variant of [`Self::acquire_for_response_id`].
    pub fn acquire_for_response_id_with_priority(
        self: &Arc<Self>,
        response_id: &str,
        priority: RequestPriority,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        match self.acquire_inner(
            None,
            Some(response_id),
            true,
            exclude_mask,
            priority,
            AcquireMode::Immediate,
        ) {
            AcquireOutcomeInternal::Admitted(lease, _) => Some(lease),
            AcquireOutcomeInternal::ShouldQueue | AcquireOutcomeInternal::NoHealthyBackends => None,
        }
    }

    /// Select the exact replica owning a `flare.continuations.v1.ContinuationService` ID.
    /// Returns `None` if unpinned, excluded, unhealthy, or draining when `!allow_draining_pin`.
    pub fn acquire_for_continuation_id(
        self: &Arc<Self>,
        continuation_id: &str,
        allow_draining_pin: bool,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        self.acquire_for_continuation_id_with_priority(
            continuation_id,
            allow_draining_pin,
            RequestPriority::Normal,
            exclude_mask,
        )
    }

    /// Priority-preserving variant of [`Self::acquire_for_continuation_id`].
    pub fn acquire_for_continuation_id_with_priority(
        self: &Arc<Self>,
        continuation_id: &str,
        allow_draining_pin: bool,
        priority: RequestPriority,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        let num = self.backends.len();
        let pinned_idx = self.continuation_pins.get(continuation_id)?;
        if pinned_idx >= num || (exclude_mask & (1u64 << pinned_idx)) != 0 {
            return None;
        }
        let b = &self.backends[pinned_idx];
        let health = b.telemetry.health();
        // Allow live Sleeping pinned owners on multi-backend clusters since Helios wakes them
        // on Append/Session and stateful continuations cannot fall back to another replica.
        let health_ok = (allow_draining_pin || !b.is_draining())
            && matches!(health, HealthState::Healthy | HealthState::Sleeping);
        if !health_ok {
            return None;
        }
        b.inflight_requests.fetch_add(1, Ordering::AcqRel);
        b.telemetry.record_router_dispatch();
        b.record_reason(RouteReason::ContinuationPin);
        self.record_priority(priority);
        if exclude_mask != 0 {
            b.failovers_total.fetch_add(1, Ordering::Relaxed);
        }
        Some(RequestLease {
            router: Arc::clone(self),
            backend_idx: pinned_idx,
            reason: RouteReason::ContinuationPin,
            priority,
            prefill_tokens: 0,
            prefill_released: AtomicBool::new(false),
            completed: AtomicBool::new(false),
            dispatched_at: Instant::now(),
            prefix_analysis: None,
            optimistic_cohort_rollback: None,
        })
    }

    /// Select a diffusion backend for an adapter-capable request (`/v1/images/generations`,
    /// `/v1/images/edits`, `/v1/videos`), filtering to backends capable of resolving the
    /// requested adapters and preferring replicas already patched to the exact canonical cohort
    /// (avoiding full-drain VMM weight reloads).
    pub fn acquire_for_adapters(
        self: &Arc<Self>,
        info: &AdapterRequestInfo,
        exclude_mask: u64,
    ) -> Option<RequestLease> {
        match self.acquire_for_adapters_with_priority(
            info,
            RequestPriority::Normal,
            AcquireMode::Immediate,
            exclude_mask,
        ) {
            AcquireOutcome::Admitted(lease) => Some(lease),
            AcquireOutcome::ShouldQueue | AcquireOutcome::NoHealthyBackends => None,
        }
    }

    /// Adapter-cohort backend selection with explicit [`RequestPriority`] and [`AcquireMode`].
    pub fn acquire_for_adapters_with_priority(
        self: &Arc<Self>,
        info: &AdapterRequestInfo,
        priority: RequestPriority,
        mode: AcquireMode,
        exclude_mask: u64,
    ) -> AcquireOutcome {
        match self.acquire_for_adapters_inner(info, exclude_mask, priority, mode) {
            AcquireOutcomeInternal::Admitted(lease, _) => AcquireOutcome::Admitted(lease),
            AcquireOutcomeInternal::ShouldQueue => AcquireOutcome::ShouldQueue,
            AcquireOutcomeInternal::NoHealthyBackends => AcquireOutcome::NoHealthyBackends,
        }
    }

    /// Adapter-cohort backend selection backed by the bounded priority backfill queue when
    /// `max_queue_depth > 0`.
    pub async fn acquire_for_adapters_or_queue(
        self: &Arc<Self>,
        info: &AdapterRequestInfo,
        priority: RequestPriority,
        exclude_mask: u64,
    ) -> Result<RequestLease, QueueError> {
        let req_mask = self.compute_adapter_backend_mask(info, exclude_mask);
        self.run_queued_acquire(priority, req_mask, exclude_mask, |mode, attempt_exclude| {
            self.acquire_for_adapters_inner(info, attempt_exclude, priority, mode)
        })
        .await
    }

    async fn run_queued_acquire<F>(
        self: &Arc<Self>,
        priority: RequestPriority,
        req_mask: u64,
        base_exclude_mask: u64,
        mut try_acquire: F,
    ) -> Result<RequestLease, QueueError>
    where
        F: FnMut(AcquireMode, u64) -> AcquireOutcomeInternal,
    {
        let cfg = self.config();
        if cfg.max_queue_depth == 0 {
            return match try_acquire(AcquireMode::Immediate, base_exclude_mask) {
                AcquireOutcomeInternal::Admitted(lease, _) => Ok(lease),
                AcquireOutcomeInternal::ShouldQueue | AcquireOutcomeInternal::NoHealthyBackends => {
                    Err(QueueError::NoHealthyBackends)
                }
            };
        }

        // Fast path: when no higher-or-equal priority waiter claims all of our capable backends,
        // try strict admission on the unblocked backend subset without enqueueing.
        if self.queue.is_shutting_down() {
            return Err(QueueError::ShuttingDown);
        }
        if req_mask == 0 {
            return Err(QueueError::NoHealthyBackends);
        }
        let blocked_mask = if self.queue.depth_total() == 0 {
            0u64
        } else {
            let state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.shutting_down {
                return Err(QueueError::ShuttingDown);
            }
            BackfillQueue::blocked_mask_locked(&state, priority, Instant::now())
        };
        let can_try_fast = blocked_mask == 0 || (req_mask & !blocked_mask) != 0;
        if can_try_fast {
            let fast_exclude = base_exclude_mask | blocked_mask;
            match try_acquire(
                AcquireMode::StrictCapacity {
                    allow_soft_cap_burst: false,
                },
                fast_exclude,
            ) {
                AcquireOutcomeInternal::Admitted(lease, _) => return Ok(lease),
                AcquireOutcomeInternal::NoHealthyBackends if blocked_mask == 0 => {
                    return Err(QueueError::NoHealthyBackends);
                }
                AcquireOutcomeInternal::ShouldQueue | AcquireOutcomeInternal::NoHealthyBackends => {
                }
            }
        }

        let enqueued_at = Instant::now();
        let mut timeout_dur = Duration::from_millis(cfg.queue_timeout_ms.max(1));
        let mut timeout_at = tokio::time::Instant::from_std(enqueued_at + timeout_dur);
        let mut allow_soft_cap_burst = false;
        let mut soft_burst_at = if priority < RequestPriority::High && cfg.soft_cap_wait_ms > 0 {
            Some(tokio::time::Instant::from_std(
                enqueued_at + Duration::from_millis(cfg.soft_cap_wait_ms),
            ))
        } else {
            None
        };
        let promote_at = enqueued_at + low_aging_threshold(cfg.queue_timeout_ms);

        let (waiter_id, waiter_notify, initial_attempt) = {
            let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.shutting_down {
                return Err(QueueError::ShuttingDown);
            }
            let live_max_depth = self.queue.max_depth_live.load(Ordering::Acquire);
            if live_max_depth == 0 {
                drop(state);
                return match try_acquire(AcquireMode::Immediate, base_exclude_mask) {
                    AcquireOutcomeInternal::Admitted(lease, _) => Ok(lease),
                    AcquireOutcomeInternal::ShouldQueue
                    | AcquireOutcomeInternal::NoHealthyBackends => {
                        Err(QueueError::NoHealthyBackends)
                    }
                };
            }
            if state.waiters.len() >= live_max_depth {
                self.queue
                    .rejected_full_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(QueueError::QueueFull);
            }
            let blocked_now = BackfillQueue::blocked_mask_locked(&state, priority, enqueued_at);
            let partially_blocked = (req_mask & blocked_now) != 0;
            let do_initial_try = blocked_now == 0 || (req_mask & !blocked_now) != 0;
            let initial_exclude = base_exclude_mask | blocked_now;
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let notify = Arc::new(Notify::new());
            let has_pending_or_waking =
                state.pending_wakeups > 0 || state.waiters.iter().any(|w| w.in_flight_wake);
            let last_tried_gen = if (!do_initial_try || partially_blocked) && has_pending_or_waking
            {
                0
            } else {
                state.generation
            };
            let try_gen = state.generation;
            state.waiters.push(QueueWaiter {
                id,
                priority,
                backend_mask: req_mask,
                promote_at,
                last_tried_gen,
                in_flight_wake: false,
                notify: Arc::clone(&notify),
            });
            self.queue.inc_depth(priority);
            self.queue.enqueued_total.fetch_add(1, Ordering::Relaxed);
            if !do_initial_try && state.pending_wakeups > 0 {
                BackfillQueue::wake_next_untried_locked(&mut state, enqueued_at);
            }
            let init = if do_initial_try {
                Some((try_gen, false, initial_exclude))
            } else {
                None
            };
            (id, notify, init)
        };

        let mut guard = QueueWaiterGuard {
            queue: &self.queue,
            id: waiter_id,
            priority,
            active: true,
        };

        let mut next_attempt: Option<(u64, bool, u64)> = initial_attempt;

        loop {
            if let Some((try_gen, from_wakeup, attempt_exclude)) = next_attempt.take() {
                let cur_cfg = self.config();
                timeout_dur = Duration::from_millis(cur_cfg.queue_timeout_ms.max(1));
                timeout_at = tokio::time::Instant::from_std(enqueued_at + timeout_dur);
                if priority < RequestPriority::High && !allow_soft_cap_burst {
                    if cur_cfg.soft_cap_wait_ms > 0 {
                        let wait = Duration::from_millis(cur_cfg.soft_cap_wait_ms);
                        if enqueued_at.elapsed() >= wait {
                            allow_soft_cap_burst = true;
                            soft_burst_at = None;
                        } else {
                            soft_burst_at =
                                Some(tokio::time::Instant::from_std(enqueued_at + wait));
                        }
                    } else {
                        soft_burst_at = None;
                    }
                }
                let mode = if cur_cfg.max_queue_depth == 0 {
                    AcquireMode::Immediate
                } else {
                    AcquireMode::StrictCapacity {
                        allow_soft_cap_burst,
                    }
                };
                match try_acquire(mode, attempt_exclude) {
                    AcquireOutcomeInternal::Admitted(lease, meta) => {
                        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                        let was_in_flight = if let Some(pos) =
                            state.waiters.iter().position(|w| w.id == waiter_id)
                        {
                            let removed = state.waiters.remove(pos);
                            self.queue.dec_depth(priority);
                            removed.in_flight_wake
                        } else {
                            false
                        };
                        guard.disarm();
                        if from_wakeup {
                            state.pending_wakeups = state.pending_wakeups.saturating_sub(1);
                        }
                        self.queue.admitted_total.fetch_add(1, Ordering::Relaxed);
                        if meta.is_fast_backfill {
                            self.queue
                                .backfilled_fast_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        if meta.is_soft_cap_burst {
                            self.queue
                                .burst_soft_cap_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        if state.pending_wakeups > 0 || was_in_flight {
                            BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
                        }
                        return Ok(lease);
                    }
                    AcquireOutcomeInternal::NoHealthyBackends
                        if attempt_exclude == base_exclude_mask =>
                    {
                        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                        let was_in_flight = if let Some(pos) =
                            state.waiters.iter().position(|w| w.id == waiter_id)
                        {
                            let removed = state.waiters.remove(pos);
                            self.queue.dec_depth(priority);
                            removed.in_flight_wake
                        } else {
                            false
                        };
                        guard.disarm();
                        self.queue.aborted_total.fetch_add(1, Ordering::Relaxed);
                        if was_in_flight {
                            BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
                        }
                        return Err(QueueError::NoHealthyBackends);
                    }
                    AcquireOutcomeInternal::ShouldQueue
                    | AcquireOutcomeInternal::NoHealthyBackends => {
                        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                        if state.shutting_down {
                            if let Some(pos) = state.waiters.iter().position(|w| w.id == waiter_id)
                            {
                                state.waiters.remove(pos);
                                self.queue.dec_depth(priority);
                            }
                            guard.disarm();
                            self.queue.aborted_total.fetch_add(1, Ordering::Relaxed);
                            return Err(QueueError::ShuttingDown);
                        }
                        if enqueued_at.elapsed() >= timeout_dur {
                            let was_in_flight = if let Some(pos) =
                                state.waiters.iter().position(|w| w.id == waiter_id)
                            {
                                let removed = state.waiters.remove(pos);
                                self.queue.dec_depth(priority);
                                removed.in_flight_wake
                            } else {
                                false
                            };
                            guard.disarm();
                            self.queue.timed_out_total.fetch_add(1, Ordering::Relaxed);
                            if from_wakeup || was_in_flight {
                                BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
                            }
                            return Err(QueueError::TimedOut);
                        }
                        if let Some(w) = state.waiters.iter_mut().find(|w| w.id == waiter_id) {
                            if attempt_exclude == base_exclude_mask {
                                w.last_tried_gen = w.last_tried_gen.max(try_gen);
                            }
                            w.promote_at =
                                enqueued_at + low_aging_threshold(cur_cfg.queue_timeout_ms);
                            if from_wakeup {
                                w.in_flight_wake = false;
                            }
                        }
                        if from_wakeup
                            || (attempt_exclude != base_exclude_mask && state.pending_wakeups > 0)
                        {
                            BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
                        }
                    }
                }
            }

            let soft_sleep = async {
                match soft_burst_at {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };

            tokio::select! {
                biased;
                _ = waiter_notify.notified() => {
                    let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.shutting_down {
                        if let Some(pos) = state.waiters.iter().position(|w| w.id == waiter_id) {
                            state.waiters.remove(pos);
                            self.queue.dec_depth(priority);
                        }
                        guard.disarm();
                        self.queue.aborted_total.fetch_add(1, Ordering::Relaxed);
                        return Err(QueueError::ShuttingDown);
                    }
                    let try_gen = state.generation;
                    let from_wakeup = state
                        .waiters
                        .iter()
                        .find(|w| w.id == waiter_id)
                        .is_some_and(|w| w.in_flight_wake);
                    next_attempt = Some((try_gen, from_wakeup, base_exclude_mask));
                }
                _ = soft_sleep => {
                    allow_soft_cap_burst = true;
                    soft_burst_at = None;
                    let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.shutting_down {
                        if let Some(pos) = state.waiters.iter().position(|w| w.id == waiter_id) {
                            state.waiters.remove(pos);
                            self.queue.dec_depth(priority);
                        }
                        guard.disarm();
                        self.queue.aborted_total.fetch_add(1, Ordering::Relaxed);
                        return Err(QueueError::ShuttingDown);
                    }
                    let try_gen = state.generation;
                    drop(state);
                    next_attempt = Some((try_gen, false, base_exclude_mask));
                }
                _ = tokio::time::sleep_until(timeout_at) => {
                    let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                    let was_in_flight = if let Some(pos) =
                        state.waiters.iter().position(|w| w.id == waiter_id)
                    {
                        let removed = state.waiters.remove(pos);
                        self.queue.dec_depth(priority);
                        removed.in_flight_wake
                    } else {
                        false
                    };
                    guard.disarm();
                    self.queue.timed_out_total.fetch_add(1, Ordering::Relaxed);
                    if was_in_flight {
                        BackfillQueue::wake_next_untried_locked(&mut state, Instant::now());
                    }
                    return Err(QueueError::TimedOut);
                }
            }
        }
    }

    fn acquire_for_adapters_inner(
        self: &Arc<Self>,
        info: &AdapterRequestInfo,
        exclude_mask: u64,
        priority: RequestPriority,
        mode: AcquireMode,
    ) -> AcquireOutcomeInternal {
        let cfg = self.config();
        let num = self.backends.len();
        let requested_model = info.model.as_deref();
        // Multipart forms are forwarded untouched (no JSON model rewrite), so only match
        // configured `--alias` rules on JSON requests.
        let matched_alias = if info.is_multipart {
            None
        } else {
            requested_model.and_then(|model| cfg.aliases.iter().find(|a| a.alias == model))
        };
        let backend_serves = |b: &BackendNode, model: &str| -> Option<bool> {
            if let Some(alias) = matched_alias {
                let cache = b.telemetry.models_cache();
                if cache.model_ids.is_empty() {
                    None
                } else {
                    Some(alias.matches_backend_models(&cache.model_ids))
                }
            } else {
                b.telemetry.serves_model(model)
            }
        };

        let mut healthy_idxs: Vec<usize> = Vec::with_capacity(num);
        let mut sleeping_idxs: Vec<usize> = Vec::with_capacity(num);
        for (i, b) in self.backends.iter().enumerate() {
            if (exclude_mask & (1u64 << i)) != 0 || b.is_draining() {
                continue;
            }
            match b.telemetry.health() {
                HealthState::Healthy => healthy_idxs.push(i),
                HealthState::Sleeping => sleeping_idxs.push(i),
                HealthState::Unhealthy => {}
            }
        }
        let (using_sleeping_fallback, mut eligible) = if !healthy_idxs.is_empty() {
            (false, healthy_idxs)
        } else if !sleeping_idxs.is_empty() {
            (true, sleeping_idxs)
        } else {
            return AcquireOutcomeInternal::NoHealthyBackends;
        };

        if let Some(model) = requested_model {
            let capable: Vec<usize> = eligible
                .iter()
                .copied()
                .filter(|&i| backend_serves(&self.backends[i], model) == Some(true))
                .collect();
            if !capable.is_empty() {
                eligible = capable;
            } else {
                let any_known_serves = self
                    .backends
                    .iter()
                    .any(|b| backend_serves(b, model) == Some(true));
                let all_eligible_know_models = eligible
                    .iter()
                    .all(|&i| backend_serves(&self.backends[i], model).is_some());
                if any_known_serves && all_eligible_know_models {
                    return AcquireOutcomeInternal::NoHealthyBackends;
                }
            }
        }

        // Narrow to backends whose discovered adapters can resolve all requested adapter specs.
        // If NO backend anywhere knows the requested adapters (unknown/duplicate adapter),
        // keep eligible backends so upstream Helios returns its canonical HTTP 400 error.
        // If a known-capable backend exists but is currently unavailable/draining/excluded
        // and all remaining eligible backends report `/v1/adapters` without it, fail closed
        // with `NoHealthyBackends` (HTTP 503) instead of returning a bogus HTTP 400 from an uncapable peer.
        let mut resolved_cohorts: Vec<Option<CanonicalCohort>> = vec![None; num];
        let mut has_nonempty_specs = false;
        if let Ok(ref specs) = info.adapters {
            has_nonempty_specs = !specs.is_empty();
            let mut capable_adapter_backends = Vec::new();
            for &idx in &eligible {
                let cache = self.backends[idx].telemetry.adapters_cache();
                if let Some(cohort) = cache.resolve_cohort(specs) {
                    resolved_cohorts[idx] = Some(cohort);
                    if !specs.is_empty() {
                        capable_adapter_backends.push(idx);
                    }
                }
            }
            if !capable_adapter_backends.is_empty() {
                eligible = capable_adapter_backends;
            } else if has_nonempty_specs {
                let any_known_resolves = self.backends.iter().any(|b| {
                    let c = b.telemetry.adapters_cache();
                    c.supported && c.resolve_cohort(specs).is_some()
                });
                let all_eligible_supported = eligible
                    .iter()
                    .all(|&i| self.backends[i].telemetry.adapters_cache().supported);
                if any_known_resolves && all_eligible_supported {
                    return AcquireOutcomeInternal::NoHealthyBackends;
                }
            }
        }

        // True when at least one eligible backend has adapters installed or active so pure-Base
        // replicas (`supported == true`, empty descriptors) still earn Base-cohort affinity and
        // protect adapter-patched peers from unnecessary full-drain VMM reloads.
        let fleet_has_adapters = eligible.iter().any(|&i| {
            let b = &self.backends[i];
            !b.telemetry.adapters_cache().descriptors.is_empty()
                || !b.effective_active_cohort().is_base()
        });

        let allow_soft_cap_burst = matches!(
            mode,
            AcquireMode::StrictCapacity {
                allow_soft_cap_burst: true
            }
        );

        struct AdapterCand {
            idx: usize,
            weight: f64,
            soft_cap: usize,
            effective_active: u64,
            projected_norm_load: f64,
            routed_total: u64,
            exact_cohort_match: bool,
            resolved: Option<CanonicalCohort>,
            adapters_supported: bool,
            score: f64,
        }

        let mut cands = Vec::with_capacity(eligible.len());
        for &idx in &eligible {
            let b = &self.backends[idx];
            let weight = b.weight();
            let reserve = b.reserve();
            let soft_cap = b.soft_cap();
            let router_inflight = b.inflight_requests() as u64;
            let snap = b.telemetry.snapshot();
            let completed_since_scrape = snap
                .completions_total
                .saturating_sub(snap.scrape_completions_baseline);
            let effective_active = if snap.flare.scraped {
                router_inflight.saturating_add(snap.external_active_requests)
            } else {
                router_inflight
            };
            let slot_cap = backend_slot_cap(&snap);
            let projected_norm_load = (effective_active as f64 + 1.0) / weight;
            let is_saturated = is_backend_saturated(
                &snap,
                router_inflight,
                effective_active,
                completed_since_scrape,
            );
            let is_reserve_protected = priority < RequestPriority::High
                && reserve > 0
                && slot_cap > 0
                && effective_active >= slot_cap.saturating_sub(reserve as u64);
            let is_soft_capped = priority < RequestPriority::High
                && !allow_soft_cap_burst
                && soft_cap > 0
                && effective_active >= soft_cap as u64;

            if matches!(mode, AcquireMode::StrictCapacity { .. })
                && (is_saturated || is_reserve_protected || is_soft_capped)
            {
                continue;
            }

            let sat_penalty = if is_saturated { 100_000.0 } else { 0.0 };
            let reserve_penalty = if is_reserve_protected { 50_000.0 } else { 0.0 };
            let soft_cap_penalty = if is_soft_capped { 25_000.0 } else { 0.0 };
            let load_cost = projected_norm_load * 10.0;
            let queue_cost = if snap.flare.scraped {
                (snap.flare.pending_requests as f64) * 35.0
            } else {
                0.0
            };

            let cache = b.telemetry.adapters_cache();
            let resolved = resolved_cohorts[idx].take();
            let has_controller_context =
                cache.supported && (has_nonempty_specs || fleet_has_adapters);
            let mut exact_cohort_match = false;
            let mut cohort_credit = 0.0;
            if has_controller_context && let Some(ref target) = resolved {
                let active_now = b.effective_active_cohort();
                if active_now == *target {
                    exact_cohort_match = true;
                    cohort_credit = 80.0;
                } else if !target.is_base() && cache.all_modules_loaded(target) {
                    cohort_credit = 20.0;
                }
            }

            cands.push(AdapterCand {
                idx,
                weight,
                soft_cap,
                effective_active,
                projected_norm_load,
                routed_total: b.routed_total.load(Ordering::Relaxed),
                exact_cohort_match,
                resolved,
                adapters_supported: cache.supported,
                score: sat_penalty + reserve_penalty + soft_cap_penalty + load_cost + queue_cost
                    - cohort_credit,
            });
        }

        if cands.is_empty() {
            return AcquireOutcomeInternal::ShouldQueue;
        }

        let cursor = self.rr_cursor.fetch_add(1, Ordering::Relaxed);
        let mut best_pos = 0usize;
        for pos in 1..cands.len() {
            let a = &cands[pos];
            let b = &cands[best_pos];
            let better = if (a.score - b.score).abs() > 1e-6 {
                a.score < b.score
            } else if (a.projected_norm_load - b.projected_norm_load).abs() > 1e-9 {
                a.projected_norm_load < b.projected_norm_load
            } else if (a.weight - b.weight).abs() > 1e-9 {
                a.weight > b.weight
            } else if a.effective_active != b.effective_active {
                a.effective_active < b.effective_active
            } else if a.routed_total != b.routed_total {
                a.routed_total < b.routed_total
            } else {
                let da = (a.idx + num - (cursor % num)) % num;
                let db = (b.idx + num - (cursor % num)) % num;
                da < db
            };
            if better {
                best_pos = pos;
            }
        }

        let chosen = &cands[best_pos];
        let min_backend_weight = self
            .backends
            .iter()
            .map(|b| b.weight())
            .fold(f64::INFINITY, f64::min);
        let any_soft_cap_configured = self.backends.iter().any(|b| b.soft_cap() > 0);
        let meta = AdmittedMeta {
            is_fast_backfill: chosen.soft_cap == 0
                && (any_soft_cap_configured || chosen.weight > min_backend_weight + 1e-9),
            is_soft_cap_burst: chosen.soft_cap > 0
                && chosen.effective_active >= chosen.soft_cap as u64,
        };
        let reason = if exclude_mask != 0 || using_sleeping_fallback {
            RouteReason::Fallback
        } else if chosen.exact_cohort_match {
            RouteReason::AdapterCohort
        } else {
            RouteReason::LeastLoaded
        };
        let backend_idx = chosen.idx;
        let backend = &self.backends[backend_idx];
        let optimistic_cohort_rollback = if chosen.adapters_supported
            && let Some(ref cohort) = chosen.resolved
        {
            Some(backend.set_optimistic_cohort(cohort.clone()))
        } else {
            None
        };
        backend.inflight_requests.fetch_add(1, Ordering::AcqRel);
        backend.telemetry.record_router_dispatch();
        backend.record_reason(reason);
        self.record_priority(priority);
        if exclude_mask != 0 {
            backend.failovers_total.fetch_add(1, Ordering::Relaxed);
        }

        AcquireOutcomeInternal::Admitted(
            RequestLease {
                router: Arc::clone(self),
                backend_idx,
                reason,
                priority,
                prefill_tokens: 0,
                prefill_released: AtomicBool::new(false),
                completed: AtomicBool::new(false),
                dispatched_at: Instant::now(),
                prefix_analysis: None,
                optimistic_cohort_rollback,
            },
            meta,
        )
    }

    fn acquire_inner(
        self: &Arc<Self>,
        analysis: Option<PrefixAnalysis>,
        explicit_pin_id: Option<&str>,
        allow_draining_pin: bool,
        exclude_mask: u64,
        priority: RequestPriority,
        mode: AcquireMode,
    ) -> AcquireOutcomeInternal {
        let cfg = self.config();
        let num = self.backends.len();
        let requested_model = analysis.as_ref().and_then(|a| a.model.as_deref());

        let matched_alias =
            requested_model.and_then(|model| cfg.aliases.iter().find(|a| a.alias == model));
        let backend_serves = |b: &BackendNode, model: &str| -> Option<bool> {
            if let Some(alias) = matched_alias {
                let cache = b.telemetry.models_cache();
                if cache.model_ids.is_empty() {
                    None
                } else {
                    Some(alias.matches_backend_models(&cache.model_ids))
                }
            } else {
                b.telemetry.serves_model(model)
            }
        };

        // Step 0: Stateful `/v1/responses` replica pinning (`previous_response_id` or `/v1/responses/{id}`).
        let pin_id = explicit_pin_id.or_else(|| {
            analysis
                .as_ref()
                .and_then(|a| a.previous_response_id.as_deref())
        });
        if let Some(pid) = pin_id
            && let Some(pinned_idx) = self.response_pins.get(pid)
            && pinned_idx < num
            && (exclude_mask & (1u64 << pinned_idx)) == 0
        {
            let b = &self.backends[pinned_idx];
            let health = b.telemetry.health();
            let health_ok = if allow_draining_pin {
                matches!(health, HealthState::Healthy | HealthState::Sleeping)
            } else if b.is_draining() {
                false
            } else {
                health == HealthState::Healthy
                    || (health == HealthState::Sleeping
                        && !self.backends.iter().enumerate().any(|(i, other)| {
                            (exclude_mask & (1u64 << i)) == 0
                                && !other.is_draining()
                                && other.telemetry.health() == HealthState::Healthy
                        }))
            };
            let model_ok = match requested_model {
                Some(model) if backend_serves(b, model) == Some(false) => !self
                    .backends
                    .iter()
                    .any(|other| backend_serves(other, model) == Some(true)),
                _ => true,
            };
            if health_ok && model_ok {
                // Enforce StrictCapacity (`reserve`, `soft_cap`, saturation) on inference turns
                // (`POST /v1/responses` with `previous_response_id`) while keeping lightweight
                // item operations (`GET`/`DELETE`/`cancel` `/v1/responses/{id}`) immediate.
                let mut meta = AdmittedMeta::default();
                if explicit_pin_id.is_none()
                    && let AcquireMode::StrictCapacity {
                        allow_soft_cap_burst,
                    } = mode
                {
                    let router_inflight = b.inflight_requests() as u64;
                    let snap = b.telemetry.snapshot();
                    let completed_since_scrape = snap
                        .completions_total
                        .saturating_sub(snap.scrape_completions_baseline);
                    let effective_active = if snap.flare.scraped {
                        router_inflight.saturating_add(snap.external_active_requests)
                    } else {
                        router_inflight
                    };
                    let slot_cap = backend_slot_cap(&snap);
                    let reserve = b.reserve();
                    let soft_cap = b.soft_cap();
                    let is_saturated = is_backend_saturated(
                        &snap,
                        router_inflight,
                        effective_active,
                        completed_since_scrape,
                    );
                    let is_reserve_protected = priority < RequestPriority::High
                        && reserve > 0
                        && slot_cap > 0
                        && effective_active >= slot_cap.saturating_sub(reserve as u64);
                    let is_soft_capped = priority < RequestPriority::High
                        && !allow_soft_cap_burst
                        && soft_cap > 0
                        && effective_active >= soft_cap as u64;
                    if is_saturated || is_reserve_protected || is_soft_capped {
                        return AcquireOutcomeInternal::ShouldQueue;
                    }
                    let min_backend_weight = self
                        .backends
                        .iter()
                        .map(|other| other.weight())
                        .fold(f64::INFINITY, f64::min);
                    let any_soft_cap_configured = self.backends.iter().any(|o| o.soft_cap() > 0);
                    meta = AdmittedMeta {
                        is_fast_backfill: soft_cap == 0
                            && (any_soft_cap_configured || b.weight() > min_backend_weight + 1e-9),
                        is_soft_cap_burst: soft_cap > 0 && effective_active >= soft_cap as u64,
                    };
                }
                let prefill_tokens = match analysis.as_ref() {
                    Some(a) if a.has_prefix() => {
                        let matches = self.prefix_index.match_backends(a, num);
                        matches[pinned_idx].estimated_uncached_tokens
                    }
                    Some(a) => a.estimated_tokens,
                    None => 0,
                };
                b.inflight_requests.fetch_add(1, Ordering::AcqRel);
                b.telemetry.record_router_dispatch();
                if prefill_tokens > 0 {
                    b.inflight_prefill_tokens
                        .fetch_add(prefill_tokens, Ordering::AcqRel);
                }
                b.record_reason(RouteReason::ResponsePin);
                self.record_priority(priority);
                if exclude_mask != 0 {
                    b.failovers_total.fetch_add(1, Ordering::Relaxed);
                }
                return AcquireOutcomeInternal::Admitted(
                    RequestLease {
                        router: Arc::clone(self),
                        backend_idx: pinned_idx,
                        reason: RouteReason::ResponsePin,
                        priority,
                        prefill_tokens,
                        prefill_released: AtomicBool::new(false),
                        completed: AtomicBool::new(false),
                        dispatched_at: Instant::now(),
                        prefix_analysis: analysis,
                        optimistic_cohort_rollback: None,
                    },
                    meta,
                );
            }
        }

        // Step 1: Filter excluded, draining, and unhealthy backends; keep sleeping only as fallback.
        let mut healthy_idxs: Vec<usize> = Vec::with_capacity(num);
        let mut sleeping_idxs: Vec<usize> = Vec::with_capacity(num);
        for (i, b) in self.backends.iter().enumerate() {
            if (exclude_mask & (1u64 << i)) != 0 || b.is_draining() {
                continue;
            }
            match b.telemetry.health() {
                HealthState::Healthy => healthy_idxs.push(i),
                HealthState::Sleeping => sleeping_idxs.push(i),
                HealthState::Unhealthy => {}
            }
        }

        let (using_sleeping_fallback, mut eligible) = if !healthy_idxs.is_empty() {
            (false, healthy_idxs)
        } else if !sleeping_idxs.is_empty() {
            (true, sleeping_idxs)
        } else {
            return AcquireOutcomeInternal::NoHealthyBackends;
        };

        // Step 2: Optional model-capability filtering when backends advertise models.
        if let Some(model) = requested_model {
            let capable: Vec<usize> = eligible
                .iter()
                .copied()
                .filter(|&i| backend_serves(&self.backends[i], model) == Some(true))
                .collect();
            if !capable.is_empty() {
                eligible = capable;
            } else {
                let any_known_serves = self
                    .backends
                    .iter()
                    .any(|b| backend_serves(b, model) == Some(true));
                let all_eligible_know_models = eligible
                    .iter()
                    .all(|&i| backend_serves(&self.backends[i], model).is_some());
                if any_known_serves && all_eligible_know_models {
                    return AcquireOutcomeInternal::NoHealthyBackends;
                }
            }
        }

        // Step 3: Prefix matching across backends (O(blocks) microseconds).
        let matches: Vec<PrefixMatch> = match analysis.as_ref() {
            Some(a) if a.has_prefix() => self.prefix_index.match_backends(a, num),
            _ => vec![PrefixMatch::default(); num],
        };

        let req_total_tokens = analysis.as_ref().map(|a| a.estimated_tokens).unwrap_or(0);
        let threshold = cfg.prefill_busy_threshold;
        let allow_soft_cap_burst = matches!(
            mode,
            AcquireMode::StrictCapacity {
                allow_soft_cap_burst: true
            }
        );

        // Snapshot candidate telemetry once for a consistent scoring pass.
        struct Candidate {
            idx: usize,
            weight: f64,
            soft_cap: usize,
            snap: TelemetrySnapshot,
            selene_scope_id: Option<String>,
            effective_active: u64,
            projected_norm_load: f64,
            prefill_tokens: u64,
            is_prefill_busy: bool,
            is_saturated: bool,
            is_reserve_protected: bool,
            is_soft_capped: bool,
            routed_total: u64,
            pmatch: PrefixMatch,
            base_score: f64,
            full_score: f64,
        }

        let mut cands: Vec<Candidate> = Vec::with_capacity(eligible.len());
        let mut selene_best_prefix: HashMap<String, PrefixMatch> = HashMap::new();

        for &idx in &eligible {
            let b = &self.backends[idx];
            let weight = b.weight();
            let reserve = b.reserve();
            let soft_cap = b.soft_cap();
            let router_inflight = b.inflight_requests() as u64;
            let snap = b.telemetry.snapshot();
            let selene_scope_id = b
                .telemetry
                .selene_scope()
                .and_then(|s| s.ready_scope_id().map(str::to_owned));
            let completed_since_scrape = snap
                .completions_total
                .saturating_sub(snap.scrape_completions_baseline);
            let effective_active = if snap.flare.scraped {
                router_inflight.saturating_add(snap.external_active_requests)
            } else {
                router_inflight
            };
            let slot_cap = backend_slot_cap(&snap);
            let projected_norm_load = (effective_active as f64 + 1.0) / weight;

            let prefill_tokens = b.inflight_prefill_tokens();
            // On healthy disaggregated Decode backends (delegating prefill off-GPU without
            // local infra fallbacks or strict handoff failures), remote PrefillHandoff does
            // not stall local token decode.
            let remote_prefill_healthy = snap.disaggregated_decode
                && snap.recent_handoff_fallbacks == 0
                && snap.recent_handoff_strict_failures == 0;
            let is_prefill_busy =
                threshold > 0 && prefill_tokens >= threshold && !remote_prefill_healthy;
            let is_saturated = is_backend_saturated(
                &snap,
                router_inflight,
                effective_active,
                completed_since_scrape,
            );
            let is_reserve_protected = priority < RequestPriority::High
                && reserve > 0
                && slot_cap > 0
                && effective_active >= slot_cap.saturating_sub(reserve as u64);
            let is_soft_capped = priority < RequestPriority::High
                && !allow_soft_cap_burst
                && soft_cap > 0
                && effective_active >= soft_cap as u64;

            // Track best warm prefix per shared Selene scope across ALL eligible peers (even if
            // the warm fast peer is saturated or slush-protected) so same-pool peers keep
            // secondary Selene-restore affinity when spilling.
            let pmatch = matches[idx];
            if let Some(ref sid) = selene_scope_id
                && (pmatch.matched_blocks > 0 || pmatch.matched_bytes > 0)
            {
                let best = selene_best_prefix.entry(sid.clone()).or_default();
                if pmatch.matched_blocks > best.matched_blocks
                    || (pmatch.matched_blocks == best.matched_blocks
                        && pmatch.matched_bytes > best.matched_bytes)
                {
                    *best = pmatch;
                }
            }

            if matches!(mode, AcquireMode::StrictCapacity { .. })
                && (is_saturated || is_reserve_protected || is_soft_capped)
            {
                continue;
            }

            cands.push(Candidate {
                idx,
                weight,
                soft_cap,
                snap,
                selene_scope_id,
                effective_active,
                projected_norm_load,
                prefill_tokens,
                is_prefill_busy,
                is_saturated,
                is_reserve_protected,
                is_soft_capped,
                routed_total: b.routed_total.load(Ordering::Relaxed),
                pmatch,
                base_score: 0.0,
                full_score: 0.0,
            });
        }

        if cands.is_empty() {
            return AcquireOutcomeInternal::ShouldQueue;
        }

        let is_unconstrained =
            |c: &Candidate| !c.is_saturated && !c.is_reserve_protected && !c.is_soft_capped;
        let any_unconstrained = cands.iter().any(is_unconstrained);
        let min_projected_norm_load = cands
            .iter()
            .filter(|c| !any_unconstrained || is_unconstrained(c))
            .map(|c| c.projected_norm_load)
            .fold(f64::INFINITY, f64::min);
        let any_non_prefill_busy = cands
            .iter()
            .any(|c| !c.is_prefill_busy && is_unconstrained(c));

        // Auto-discover shared Selene pool groups from matching ready `scope_id` values.
        let mut selene_scope_counts: HashMap<String, usize> = HashMap::new();
        let mut selene_min_norm_load: HashMap<String, f64> = HashMap::new();
        let mut selene_any_idle_prefill: HashMap<String, bool> = HashMap::new();
        for c in &cands {
            if let Some(ref sid) = c.selene_scope_id
                && is_unconstrained(c)
            {
                *selene_scope_counts.entry(sid.clone()).or_insert(0) += 1;
                let entry_min = selene_min_norm_load
                    .entry(sid.clone())
                    .or_insert(f64::INFINITY);
                if c.projected_norm_load < *entry_min {
                    *entry_min = c.projected_norm_load;
                }
                if !c.is_prefill_busy {
                    selene_any_idle_prefill.insert(sid.clone(), true);
                }
            }
        }

        // Step 4: Score every eligible backend transparently.
        let global_max_imbalance = cfg.effective_max_prefix_imbalance();
        let is_over_imbalance = |c: &Candidate| -> bool {
            let weighted_global_imbalance =
                (c.effective_active as f64 + 1.0) - min_projected_norm_load * c.weight;
            let global_over = global_max_imbalance > 0
                && (weighted_global_imbalance + 1e-9) >= global_max_imbalance as f64;
            if global_over {
                return true;
            }
            // Auto-discovered shared Selene pools tighten spillover to imbalance=1 strictly
            // against pool-local peers sharing the same `scope_id` (never against unrelated pools).
            if cfg.max_prefix_imbalance.is_none()
                && !cfg.shared_selene
                && let Some(sid) = c.selene_scope_id.as_deref()
                && selene_scope_counts.get(sid).copied().unwrap_or(0) >= 2
                && let Some(&pool_min) = selene_min_norm_load.get(sid)
                && pool_min.is_finite()
            {
                let weighted_pool_imbalance =
                    (c.effective_active as f64 + 1.0) - pool_min * c.weight;
                if (weighted_pool_imbalance + 1e-9) >= 1.0 {
                    return true;
                }
            }
            false
        };
        let any_non_prefill_busy_within_imbalance = cands
            .iter()
            .any(|c| !c.is_prefill_busy && is_unconstrained(c) && !is_over_imbalance(c));
        for c in &mut cands {
            let snap = &c.snap;
            let sat_penalty = if c.is_saturated { 100_000.0 } else { 0.0 };
            let reserve_penalty = if c.is_reserve_protected {
                50_000.0
            } else {
                0.0
            };
            let soft_cap_penalty = if c.is_soft_capped { 25_000.0 } else { 0.0 };
            let load_cost = c.projected_norm_load * 10.0;
            let queue_cost = if snap.flare.scraped {
                (snap.flare.pending_requests as f64) * 35.0
                    + (snap.flare.parked_requests as f64) * 50.0
                    + (snap.flare.swapped_requests as f64) * 80.0
                    + (snap.flare.host_cache_inbound_waiting as f64) * 12.0
                    + (snap.recent_host_cache_refusals.min(20) as f64) * 15.0
            } else {
                0.0
            };
            let handoff_cost = if snap.flare.scraped {
                (snap.recent_handoff_strict_failures.min(20) as f64) * 120.0
                    + (snap.recent_handoff_fallbacks.min(20) as f64) * 25.0
            } else {
                0.0
            };
            let kv_cost = if snap.flare.scraped {
                let ratio = snap.flare.kv_cache_usage_ratio.clamp(0.0, 1.0);
                let cliff = if ratio > 0.85 {
                    (ratio - 0.85) * 400.0
                } else {
                    0.0
                };
                ratio * 40.0 + cliff
            } else {
                0.0
            };
            let preemption_cost = if snap.flare.scraped {
                (snap.flare.preemptions_total.min(100) as f64) * 2.0
                    + (snap.recent_preemptions.min(20) as f64) * 25.0
            } else {
                0.0
            };

            let over_imbalance = is_over_imbalance(c);
            let should_spill_selene = if cfg.shared_selene {
                c.projected_norm_load > min_projected_norm_load + 1e-9 || c.is_prefill_busy
            } else if let Some(sid) = c.selene_scope_id.as_deref()
                && selene_scope_counts.get(sid).copied().unwrap_or(0) >= 2
            {
                let peer_min = selene_min_norm_load
                    .get(sid)
                    .copied()
                    .unwrap_or(f64::INFINITY);
                let peer_idle_pf = selene_any_idle_prefill.get(sid).copied().unwrap_or(false);
                c.projected_norm_load > peer_min + 1e-9 || (c.is_prefill_busy && peer_idle_pf)
            } else {
                false
            };

            let prefix_credit = match cfg.policy {
                RoutingPolicy::LeastLoaded => 0.0,
                RoutingPolicy::Prefix | RoutingPolicy::SoftPd => {
                    if c.pmatch.matched_blocks > 0 || c.pmatch.matched_bytes > 0 {
                        if over_imbalance {
                            0.0
                        } else {
                            let matched_ratio = if c.pmatch.total_blocks > 0 {
                                (c.pmatch.matched_blocks as f64 / c.pmatch.total_blocks as f64)
                                    .clamp(0.0, 1.0)
                            } else {
                                1.0
                            };
                            let raw_credit = 30.0
                                + matched_ratio * 50.0
                                + (c.pmatch.matched_blocks.min(256) as f64) * 0.25;
                            // Scale down stickiness when a backend is actively thrashing KV
                            // (>90% KV usage with shrinking cached tokens or collapsing hit rate).
                            let kv_adjusted = if c.snap.kv_eviction_pressure {
                                raw_credit * 0.35
                            } else {
                                raw_credit
                            };
                            // With --shared-selene or auto-detected matching Selene `scope_id`,
                            // scale down stickiness when a same-pool peer is less loaded or idle
                            // so peers absorb traffic using ~99.8% Selene cross-pair KV restore.
                            if should_spill_selene {
                                kv_adjusted * 0.10
                            } else {
                                kv_adjusted
                            }
                        }
                    } else if !over_imbalance
                        && let Some(sid) = c.selene_scope_id.as_deref()
                        && let Some(pool_match) = selene_best_prefix.get(sid)
                        && (pool_match.matched_blocks > 0 || pool_match.matched_bytes > 0)
                    {
                        // Secondary Selene-restore affinity: keep spillover inside the matching
                        // shared-Selene pool ahead of unrelated cold pools while remaining strictly
                        // smaller than direct local GPU prefix stickiness.
                        let matched_ratio = if pool_match.total_blocks > 0 {
                            (pool_match.matched_blocks as f64 / pool_match.total_blocks as f64)
                                .clamp(0.0, 1.0)
                        } else {
                            1.0
                        };
                        let raw_credit = 30.0
                            + matched_ratio * 50.0
                            + (pool_match.matched_blocks.min(256) as f64) * 0.25;
                        let kv_adjusted = if c.snap.kv_eviction_pressure {
                            raw_credit * 0.35
                        } else {
                            raw_credit
                        };
                        kv_adjusted * 0.30
                    } else {
                        0.0
                    }
                }
            };

            let base_score = sat_penalty
                + reserve_penalty
                + soft_cap_penalty
                + load_cost
                + queue_cost
                + handoff_cost
                + kv_cost
                + preemption_cost
                - prefix_credit;

            let soft_pd_penalty = if cfg.policy == RoutingPolicy::SoftPd
                && c.is_prefill_busy
                && any_non_prefill_busy
            {
                let uncached = c.pmatch.estimated_uncached_tokens;
                let is_short_req = uncached < threshold && req_total_tokens < threshold * 2;
                if is_short_req {
                    200.0
                } else if any_non_prefill_busy_within_imbalance {
                    // Spread concurrent large prefills across replicas instead of stacking,
                    // while respecting max_prefix_imbalance so heavy shared-prefix bursts
                    // still split evenly before the peer completes its first prefill.
                    let backlog_mult = (c.prefill_tokens as f64 / threshold.max(1) as f64).min(8.0);
                    40.0 + backlog_mult * 15.0
                } else {
                    0.0
                }
            } else {
                0.0
            };

            c.base_score = base_score;
            c.full_score = base_score + soft_pd_penalty;
        }

        // Step 5: Deterministic selection with exact weight-aware round-robin tie-breaking.
        let cursor = self.rr_cursor.fetch_add(1, Ordering::Relaxed);
        let pick_best = |use_full: bool| -> usize {
            let mut best_pos = 0usize;
            for pos in 1..cands.len() {
                let a = &cands[pos];
                let b = &cands[best_pos];
                let sa = if use_full { a.full_score } else { a.base_score };
                let sb = if use_full { b.full_score } else { b.base_score };
                let better = if (sa - sb).abs() > 1e-6 {
                    sa < sb
                } else if (a.projected_norm_load - b.projected_norm_load).abs() > 1e-9 {
                    a.projected_norm_load < b.projected_norm_load
                } else if (a.weight - b.weight).abs() > 1e-9 {
                    a.weight > b.weight
                } else if a.effective_active != b.effective_active {
                    a.effective_active < b.effective_active
                } else if a.routed_total != b.routed_total {
                    a.routed_total < b.routed_total
                } else {
                    let da = (a.idx + num - (cursor % num)) % num;
                    let db = (b.idx + num - (cursor % num)) % num;
                    da < db
                };
                if better {
                    best_pos = pos;
                }
            }
            best_pos
        };

        let chosen_pos = pick_best(true);
        let base_pos = pick_best(false);
        let chosen = &cands[chosen_pos];
        let base_best = &cands[base_pos];

        let min_backend_weight = self
            .backends
            .iter()
            .map(|b| b.weight())
            .fold(f64::INFINITY, f64::min);
        let any_soft_cap_configured = self.backends.iter().any(|b| b.soft_cap() > 0);
        let meta = AdmittedMeta {
            is_fast_backfill: chosen.soft_cap == 0
                && (any_soft_cap_configured || chosen.weight > min_backend_weight + 1e-9),
            is_soft_cap_burst: chosen.soft_cap > 0
                && chosen.effective_active >= chosen.soft_cap as u64,
        };

        let reason = if exclude_mask != 0 || using_sleeping_fallback {
            RouteReason::Fallback
        } else if cfg.policy == RoutingPolicy::SoftPd
            && !chosen.is_prefill_busy
            && ((chosen.idx != base_best.idx && base_best.is_prefill_busy)
                || (req_total_tokens < threshold
                    && cands.iter().any(|c| {
                        c.is_prefill_busy
                            && (c.pmatch.matched_blocks > 0
                                || c.projected_norm_load <= chosen.projected_norm_load + 1e-9)
                    })))
        {
            RouteReason::SoftPd
        } else if cfg.policy != RoutingPolicy::LeastLoaded
            && (chosen.pmatch.matched_blocks > 0 || chosen.pmatch.matched_bytes > 0)
        {
            RouteReason::PrefixHit
        } else {
            RouteReason::LeastLoaded
        };

        let backend_idx = chosen.idx;
        let prefill_tokens = chosen.pmatch.estimated_uncached_tokens;
        let backend = &self.backends[backend_idx];

        backend.inflight_requests.fetch_add(1, Ordering::AcqRel);
        backend.telemetry.record_router_dispatch();
        if prefill_tokens > 0 {
            backend
                .inflight_prefill_tokens
                .fetch_add(prefill_tokens, Ordering::AcqRel);
        }
        backend.record_reason(reason);
        self.record_priority(priority);
        if exclude_mask != 0 {
            backend.failovers_total.fetch_add(1, Ordering::Relaxed);
        }

        AcquireOutcomeInternal::Admitted(
            RequestLease {
                router: Arc::clone(self),
                backend_idx,
                reason,
                priority,
                prefill_tokens,
                prefill_released: AtomicBool::new(false),
                completed: AtomicBool::new(false),
                dispatched_at: Instant::now(),
                prefix_analysis: analysis,
                optimistic_cohort_rollback: None,
            },
            meta,
        )
    }

    /// Build JSON status payload for `GET /status`.
    pub fn status_json(&self) -> serde_json::Value {
        let cfg = self.config();
        let mut total_inflight_requests = 0usize;
        let mut total_inflight_prefill_tokens = 0u64;
        let mut total_routed = 0u64;
        let mut total_prefix_hits = 0u64;
        let mut total_response_pins = 0u64;
        let mut total_continuation_pins = 0u64;
        let mut total_adapter_cohort_hits = 0u64;
        let mut total_soft_pd_steers = 0u64;
        let mut healthy_backends = 0usize;
        let mut draining_backends = 0usize;
        let mut total_decode_tok_per_sec = 0.0f64;
        let mut total_prefill_tok_per_sec = 0.0f64;
        let mut total_reused_tok_per_sec = 0.0f64;

        let mut backends_json = Vec::with_capacity(self.backends.len());
        for b in &self.backends {
            let snap = b.telemetry.snapshot();
            let models = b.telemetry.models_cache().model_ids;
            let inflight = b.inflight_requests();
            let prefill = b.inflight_prefill_tokens();
            let routed = b.routed_total.load(Ordering::Relaxed);
            let prefix_hits = b.routed_prefix_hit.load(Ordering::Relaxed);
            let response_pins = b.routed_response_pin.load(Ordering::Relaxed);
            let continuation_pins = b.routed_continuation_pin.load(Ordering::Relaxed);
            let adapter_cohort_hits = b.routed_adapter_cohort.load(Ordering::Relaxed);
            let soft_pd = b.routed_soft_pd.load(Ordering::Relaxed);
            let selene_scope = b.telemetry.selene_scope();
            let active_cohort = b.effective_active_cohort();
            let adapters_cache = b.telemetry.adapters_cache();
            let draining = b.is_draining();
            let decode_tps = round_tenths(snap.decode_tok_per_sec);
            let prefill_tps = round_tenths(snap.prefill_tok_per_sec);
            let reused_tps = round_tenths(snap.reused_tok_per_sec);

            if draining {
                draining_backends += 1;
            }
            if snap.health == HealthState::Healthy && !draining {
                healthy_backends += 1;
            }
            total_inflight_requests += inflight;
            total_inflight_prefill_tokens += prefill;
            total_routed += routed;
            total_prefix_hits += prefix_hits;
            total_response_pins += response_pins;
            total_continuation_pins += continuation_pins;
            total_adapter_cohort_hits += adapter_cohort_hits;
            total_soft_pd_steers += soft_pd;
            total_decode_tok_per_sec += decode_tps;
            total_prefill_tok_per_sec += prefill_tps;
            total_reused_tok_per_sec += reused_tps;

            backends_json.push(serde_json::json!({
                "id": b.id,
                "url": b.url,
                "weight": b.weight(),
                "reserve": b.reserve(),
                "soft_cap": b.soft_cap(),
                "health": snap.health,
                "draining": draining,
                "inflight_requests": inflight,
                "inflight_prefill_tokens": prefill,
                "decode_tok_per_sec": decode_tps,
                "prefill_tok_per_sec": prefill_tps,
                "reused_tok_per_sec": reused_tps,
                "recent_cache_hit_ratio": snap.recent_cache_hit_ratio,
                "kv_eviction_pressure": snap.kv_eviction_pressure,
                "restarts_total": snap.restarts_total,
                "prefix_clears_total": b.prefix_clears_total.load(Ordering::Relaxed),
                "routed_total": routed,
                "prefix_hits_total": prefix_hits,
                "response_pins_total": response_pins,
                "continuation_pins_total": continuation_pins,
                "adapter_cohort_hits_total": adapter_cohort_hits,
                "soft_pd_steers_total": soft_pd,
                "disaggregated_decode": snap.disaggregated_decode,
                "recent_handoff_fallbacks": snap.recent_handoff_fallbacks,
                "recent_handoff_strict_failures": snap.recent_handoff_strict_failures,
                "handoff_rpc_avg_ms": round_tenths(snap.handoff_rpc_avg_ms),
                "selene_scope_ready": selene_scope.as_ref().is_some_and(|s| s.ready_scope_id().is_some()),
                "selene_scope": selene_scope,
                "adapters_count": adapters_cache.descriptors.len(),
                "active_adapters_count": active_cohort.len(),
                "least_loaded_total": b.routed_least_loaded.load(Ordering::Relaxed),
                "fallback_total": b.routed_fallback.load(Ordering::Relaxed),
                "failovers_total": b.failovers_total.load(Ordering::Relaxed),
                "aborts_total": b.aborts_total.load(Ordering::Relaxed),
                "errors_total": b.errors_total.load(Ordering::Relaxed),
                "max_concurrency": snap.max_concurrency,
                "models": models,
                "telemetry": snap.flare,
            }));
        }

        let prefix_hit_rate = if total_routed > 0 {
            total_prefix_hits as f64 / total_routed as f64
        } else {
            0.0
        };
        let ttft = self.ttft.summary();
        let backfill_queue = self.queue.status(&cfg);

        serde_json::json!({
            "status": if healthy_backends > 0 { "ok" } else { "degraded" },
            "uptime_s": (self.started_at.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
            "policy": cfg.policy.as_str(),
            "shared_selene": cfg.shared_selene,
            "max_prefix_imbalance": cfg.effective_max_prefix_imbalance(),
            "prefill_busy_threshold": cfg.prefill_busy_threshold,
            "healthy_backends": healthy_backends,
            "draining_backends": draining_backends,
            "total_backends": self.backends.len(),
            "prefix_lru_entries": self.prefix_index.len(),
            "prefix_lru_capacity": self.prefix_index.capacity(),
            "response_pin_lru_entries": self.response_pins.len(),
            "response_pin_lru_capacity": self.response_pins.capacity(),
            "continuation_pin_lru_entries": self.continuation_pins.len(),
            "continuation_pin_lru_capacity": self.continuation_pins.capacity(),
            "total_inflight_requests": total_inflight_requests,
            "total_inflight_prefill_tokens": total_inflight_prefill_tokens,
            "total_decode_tok_per_sec": round_tenths(total_decode_tok_per_sec),
            "total_prefill_tok_per_sec": round_tenths(total_prefill_tok_per_sec),
            "total_reused_tok_per_sec": round_tenths(total_reused_tok_per_sec),
            "total_routed": total_routed,
            "total_prefix_hits": total_prefix_hits,
            "total_response_pins": total_response_pins,
            "total_continuation_pins": total_continuation_pins,
            "total_adapter_cohort_hits": total_adapter_cohort_hits,
            "prefix_hit_rate": prefix_hit_rate,
            "total_soft_pd_steers": total_soft_pd_steers,
            "total_priority_high": self.priority_high_total.load(Ordering::Relaxed),
            "total_priority_normal": self.priority_normal_total.load(Ordering::Relaxed),
            "total_priority_low": self.priority_low_total.load(Ordering::Relaxed),
            "backfill_queue": backfill_queue,
            "ttft": ttft,
            "aliases": cfg.aliases,
            "backends": backends_json,
        })
    }

    /// Render native Prometheus exposition format for `GET /metrics`.
    pub fn render_prometheus_metrics(&self) -> String {
        let mut out = String::with_capacity(2048);

        out.push_str("# HELP iris_requests_total Total routed requests by backend and reason.\n");
        out.push_str("# TYPE iris_requests_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"prefix-hit\"}} {}",
                b.routed_prefix_hit.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"response-pin\"}} {}",
                b.routed_response_pin.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"continuation-pin\"}} {}",
                b.routed_continuation_pin.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"adapter-cohort\"}} {}",
                b.routed_adapter_cohort.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"soft-pd\"}} {}",
                b.routed_soft_pd.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"least-loaded\"}} {}",
                b.routed_least_loaded.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                out,
                "iris_requests_total{{backend=\"{id}\",reason=\"fallback\"}} {}",
                b.routed_fallback.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "# HELP iris_prefix_hits_total Total prefix-matched requests routed per backend.\n",
        );
        out.push_str("# TYPE iris_prefix_hits_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_prefix_hits_total{{backend=\"{id}\"}} {}",
                b.routed_prefix_hit.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "# HELP iris_response_pins_total Total stateful /v1/responses pinned requests routed per backend.\n",
        );
        out.push_str("# TYPE iris_response_pins_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_response_pins_total{{backend=\"{id}\"}} {}",
                b.routed_response_pin.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "# HELP iris_continuation_pins_total Total stateful ContinuationService gRPC pinned requests routed per backend.\n",
        );
        out.push_str("# TYPE iris_continuation_pins_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_continuation_pins_total{{backend=\"{id}\"}} {}",
                b.routed_continuation_pin.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "# HELP iris_adapter_cohort_hits_total Total adapter requests matched to a backend's active VRAM cohort.\n",
        );
        out.push_str("# TYPE iris_adapter_cohort_hits_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_adapter_cohort_hits_total{{backend=\"{id}\"}} {}",
                b.routed_adapter_cohort.load(Ordering::Relaxed)
            );
        }

        out.push_str("# HELP iris_soft_pd_steers_total Total requests steered via Soft-PD prefill isolation.\n");
        out.push_str("# TYPE iris_soft_pd_steers_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_soft_pd_steers_total{{backend=\"{id}\"}} {}",
                b.routed_soft_pd.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "# HELP iris_backend_inflight_requests Current router-tracked in-flight requests.\n",
        );
        out.push_str("# TYPE iris_backend_inflight_requests gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_backend_inflight_requests{{backend=\"{id}\"}} {}",
                b.inflight_requests()
            );
        }

        out.push_str("# HELP iris_backend_inflight_prefill_tokens Current router-tracked prefill tokens awaiting TTFT.\n");
        out.push_str("# TYPE iris_backend_inflight_prefill_tokens gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let _ = writeln!(
                out,
                "iris_backend_inflight_prefill_tokens{{backend=\"{id}\"}} {}",
                b.inflight_prefill_tokens()
            );
        }

        out.push_str("# HELP iris_backend_healthy Backend health status (1=healthy, 0=sleeping/unhealthy).\n");
        out.push_str("# TYPE iris_backend_healthy gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let val = usize::from(b.telemetry.health() == HealthState::Healthy);
            let _ = writeln!(out, "iris_backend_healthy{{backend=\"{id}\"}} {val}");
        }

        out.push_str("# HELP iris_backend_draining Backend drain status (1=draining, 0=active).\n");
        out.push_str("# TYPE iris_backend_draining gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let val = usize::from(b.is_draining());
            let _ = writeln!(out, "iris_backend_draining{{backend=\"{id}\"}} {val}");
        }

        out.push_str(
            "# HELP iris_backend_restarts_total Total detected upstream backend restarts.\n",
        );
        out.push_str("# TYPE iris_backend_restarts_total counter\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let val = b.telemetry.restarts_total();
            let _ = writeln!(out, "iris_backend_restarts_total{{backend=\"{id}\"}} {val}");
        }

        out.push_str(
            "# HELP iris_backend_disaggregated_decode Disaggregated Decode backend detection (1=disaggregated, 0=colocated).\n",
        );
        out.push_str("# TYPE iris_backend_disaggregated_decode gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let val = usize::from(b.telemetry.snapshot().disaggregated_decode);
            let _ = writeln!(
                out,
                "iris_backend_disaggregated_decode{{backend=\"{id}\"}} {val}"
            );
        }

        out.push_str(
            "# HELP iris_backend_handoff_rpc_avg_seconds EWMA Decode-to-Prefill handoff RPC latency in seconds.\n",
        );
        out.push_str("# TYPE iris_backend_handoff_rpc_avg_seconds gauge\n");
        for b in &self.backends {
            let id = escape_prom_label(&b.id);
            let secs = b.telemetry.snapshot().handoff_rpc_avg_ms / 1000.0;
            let _ = writeln!(
                out,
                "iris_backend_handoff_rpc_avg_seconds{{backend=\"{id}\"}} {secs:.6}"
            );
        }

        out.push_str(
            "# HELP iris_prefix_lru_entries Active entries in the prefix block LRU index.\n",
        );
        out.push_str("# TYPE iris_prefix_lru_entries gauge\n");
        let _ = writeln!(out, "iris_prefix_lru_entries {}", self.prefix_index.len());

        out.push_str(
            "# HELP iris_response_pin_lru_entries Active entries in the /v1/responses replica pin LRU index.\n",
        );
        out.push_str("# TYPE iris_response_pin_lru_entries gauge\n");
        let _ = writeln!(
            out,
            "iris_response_pin_lru_entries {}",
            self.response_pins.len()
        );

        out.push_str(
            "# HELP iris_continuation_pin_lru_entries Active entries in the ContinuationService gRPC pin LRU index.\n",
        );
        out.push_str("# TYPE iris_continuation_pin_lru_entries gauge\n");
        let _ = writeln!(
            out,
            "iris_continuation_pin_lru_entries {}",
            self.continuation_pins.len()
        );

        out.push_str("# HELP iris_ttft_seconds Time to first upstream response byte in seconds.\n");
        out.push_str("# TYPE iris_ttft_seconds histogram\n");
        for (i, &le) in TTFT_BUCKETS_SECS.iter().enumerate() {
            let _ = writeln!(
                out,
                "iris_ttft_seconds_bucket{{le=\"{le}\"}} {}",
                self.ttft.buckets[i].load(Ordering::Relaxed)
            );
        }
        let count = self.ttft.count.load(Ordering::Relaxed);
        let sum_secs = self.ttft.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let _ = writeln!(out, "iris_ttft_seconds_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "iris_ttft_seconds_sum {sum_secs:.6}");
        let _ = writeln!(out, "iris_ttft_seconds_count {count}");

        out.push_str(
            "# HELP iris_requests_by_priority_total Total routed requests by priority tier.\n",
        );
        out.push_str("# TYPE iris_requests_by_priority_total counter\n");
        let _ = writeln!(
            out,
            "iris_requests_by_priority_total{{priority=\"high\"}} {}",
            self.priority_high_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "iris_requests_by_priority_total{{priority=\"normal\"}} {}",
            self.priority_normal_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "iris_requests_by_priority_total{{priority=\"low\"}} {}",
            self.priority_low_total.load(Ordering::Relaxed)
        );

        let q = self.backfill_queue_status();
        out.push_str(
            "# HELP iris_backfill_queue_depth Current queued requests waiting in the Iris backfill queue by priority.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_depth gauge\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_depth{{priority=\"high\"}} {}",
            q.depth_high
        );
        let _ = writeln!(
            out,
            "iris_backfill_queue_depth{{priority=\"normal\"}} {}",
            q.depth_normal
        );
        let _ = writeln!(
            out,
            "iris_backfill_queue_depth{{priority=\"low\"}} {}",
            q.depth_low
        );

        out.push_str(
            "# HELP iris_backfill_queue_enqueued_total Total requests enqueued into the Iris backfill queue.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_enqueued_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_enqueued_total {}",
            q.enqueued_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_admitted_total Total queued requests admitted to a backend slot.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_admitted_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_admitted_total {}",
            q.admitted_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_backfilled_fast_total Total queued requests backfilled onto a fast-tier backend.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_backfilled_fast_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_backfilled_fast_total {}",
            q.backfilled_fast_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_burst_soft_cap_total Total queued requests admitted above slow-tier soft_cap after waiting.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_burst_soft_cap_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_burst_soft_cap_total {}",
            q.burst_soft_cap_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_rejected_full_total Total requests rejected with HTTP 429 because the backfill queue was full.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_rejected_full_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_rejected_full_total {}",
            q.rejected_full_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_timed_out_total Total queued requests timed out with HTTP 503.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_timed_out_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_timed_out_total {}",
            q.timed_out_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_cancelled_total Total queued requests cancelled on client disconnect.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_cancelled_total counter\n");
        let _ = writeln!(
            out,
            "iris_backfill_queue_cancelled_total {}",
            q.cancelled_total
        );

        out.push_str(
            "# HELP iris_backfill_queue_aborted_total Total queued requests aborted due to shutdown or loss of all healthy backends.\n",
        );
        out.push_str("# TYPE iris_backfill_queue_aborted_total counter\n");
        let _ = writeln!(out, "iris_backfill_queue_aborted_total {}", q.aborted_total);

        out.push_str("# HELP iris_uptime_seconds Elapsed seconds since iris started.\n");
        out.push_str("# TYPE iris_uptime_seconds gauge\n");
        let _ = writeln!(
            out,
            "iris_uptime_seconds {:.3}",
            self.started_at.elapsed().as_secs_f64()
        );

        out
    }
}

#[inline]
fn backend_slot_cap(snap: &TelemetrySnapshot) -> u64 {
    if snap.max_concurrency > 0 {
        snap.max_concurrency as u64
    } else if snap.flare.scraped {
        snap.flare
            .active_requests
            .saturating_add(snap.flare.free_request_slots)
    } else {
        0
    }
}

fn is_backend_saturated(
    snap: &TelemetrySnapshot,
    router_inflight: u64,
    effective_active: u64,
    completed_since_scrape: u64,
) -> bool {
    if snap.flare.scraped {
        let adjusted_active = snap
            .flare
            .active_requests
            .saturating_sub(completed_since_scrape);
        let adjusted_free_slots = snap
            .flare
            .free_request_slots
            .saturating_add(completed_since_scrape);
        let adjusted_http_inflight = snap
            .flare
            .http_inflight_requests
            .saturating_sub(completed_since_scrape);
        let flare_busy =
            adjusted_active > 0 || snap.flare.pending_requests > 0 || router_inflight > 0;
        if adjusted_free_slots == 0 && flare_busy {
            return true;
        }
        if snap.flare.http_request_capacity > 0
            && adjusted_http_inflight >= snap.flare.http_request_capacity
        {
            return true;
        }
    }
    let slot_cap = backend_slot_cap(snap);
    slot_cap > 0 && effective_active >= slot_cap
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

/// RAII lease guarding a dispatched request's `inflight_requests` and `inflight_prefill_tokens`.
///
/// Dropping the lease (on normal EOF, client disconnect, error, or panic) unconditionally
/// releases all tracked counters so slots and prefill token budgets can never leak.
pub struct RequestLease {
    router: Arc<Router>,
    backend_idx: usize,
    reason: RouteReason,
    priority: RequestPriority,
    prefill_tokens: u64,
    prefill_released: AtomicBool,
    completed: AtomicBool,
    dispatched_at: Instant,
    prefix_analysis: Option<PrefixAnalysis>,
    optimistic_cohort_rollback: Option<(u64, Option<CanonicalCohort>)>,
}

impl RequestLease {
    /// Revert the optimistic adapter cohort recorded on dispatch (called when TCP connect
    /// fails or upstream returns a non-2xx status without activating the requested cohort).
    pub fn rollback_optimistic_cohort(&mut self) {
        if let Some((seq, prev)) = self.optimistic_cohort_rollback.take() {
            self.backend().rollback_optimistic_cohort(seq, prev);
        }
    }

    pub fn backend(&self) -> &BackendNode {
        &self.router.backends[self.backend_idx]
    }

    pub fn backend_idx(&self) -> usize {
        self.backend_idx
    }

    pub fn reason(&self) -> RouteReason {
        self.reason
    }

    pub fn priority(&self) -> RequestPriority {
        self.priority
    }

    pub fn prefill_tokens(&self) -> u64 {
        self.prefill_tokens
    }

    /// Release `inflight_prefill_tokens`, record TTFT, and commit prefix blocks on the
    /// first non-empty upstream response/SSE chunk. Idempotent across repeated calls.
    pub fn mark_first_byte(&self) {
        if self
            .prefill_released
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let backend = self.backend();
            backend.release_prefill_tokens(self.prefill_tokens);
            self.router.ttft.observe(self.dispatched_at.elapsed());
            if let Some(analysis) = self.prefix_analysis.as_ref() {
                self.router.prefix_index.record(analysis, self.backend_idx);
            }
        }
    }

    /// Mark that the upstream response completed cleanly (prevents abort counter increment).
    pub fn mark_completed(&self) {
        self.completed.store(true, Ordering::Release);
    }
}

impl Drop for RequestLease {
    fn drop(&mut self) {
        let backend = &self.router.backends[self.backend_idx];
        if !self.prefill_released.swap(true, Ordering::AcqRel) {
            backend.release_prefill_tokens(self.prefill_tokens);
        }
        let mut cur = backend.inflight_requests.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(1);
            match backend.inflight_requests.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        backend.telemetry.record_router_completion();
        self.router.notify_slot_available();
        if !self.completed.load(Ordering::Acquire) {
            backend.aborts_total.fetch_add(1, Ordering::Relaxed);
        }
    }
}
