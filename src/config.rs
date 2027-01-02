use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::router::{
    BackendReloadSpec, BackendSpec, DEFAULT_MAX_QUEUE_DEPTH, DEFAULT_QUEUE_TIMEOUT_MS,
    DEFAULT_SOFT_CAP_WAIT_MS, ModelAlias, RequestPriority, RouterReload, RoutingPolicy,
    validate_backend_id, validate_backend_url,
};

fn default_backend_weight() -> f64 {
    1.0
}

/// Startup CLI overrides retained across live reloads when the JSON file omits a field.
#[derive(Debug, Clone, Default)]
pub struct ReloadFallbacks {
    pub policy: Option<RoutingPolicy>,
    pub shared_selene: bool,
    pub max_prefix_imbalance: Option<u64>,
    pub prefill_busy_threshold: Option<u64>,
    pub unhealthy_threshold: Option<u32>,
    pub max_queue_depth: Option<usize>,
    pub queue_timeout_ms: Option<u64>,
    pub soft_cap_wait_ms: Option<u64>,
    pub aliases: Option<Vec<ModelAlias>>,
}

/// Declarative JSON configuration file loaded via `--config <path>` and reloaded on
/// `SIGHUP` (Unix) or `POST /admin/reload`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IrisFileConfig {
    #[serde(default)]
    pub listen: Option<String>,
    #[serde(default)]
    pub admin_listen: Option<String>,
    #[serde(default)]
    pub admin_token_file: Option<PathBuf>,
    #[serde(default)]
    pub policy: Option<RoutingPolicy>,
    #[serde(default)]
    pub shared_selene: Option<bool>,
    #[serde(default)]
    pub max_prefix_imbalance: Option<u64>,
    #[serde(default)]
    pub metrics_interval_ms: Option<u64>,
    #[serde(default)]
    pub prefill_busy_threshold: Option<u64>,
    #[serde(default)]
    pub prefix_lru_entries: Option<usize>,
    #[serde(default)]
    pub connect_timeout_ms: Option<u64>,
    #[serde(default)]
    pub shutdown_timeout_ms: Option<u64>,
    #[serde(default)]
    pub max_body_bytes: Option<usize>,
    #[serde(default)]
    pub unhealthy_threshold: Option<u32>,
    #[serde(default)]
    pub max_queue_depth: Option<usize>,
    #[serde(default)]
    pub queue_timeout_ms: Option<u64>,
    #[serde(default)]
    pub soft_cap_wait_ms: Option<u64>,
    #[serde(default)]
    pub backends: Vec<BackendFileConfig>,
    #[serde(default)]
    pub aliases: Option<Vec<AliasFileConfig>>,
}

/// Declarative backend entry inside [`IrisFileConfig`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendFileConfig {
    #[serde(default)]
    pub id: Option<String>,
    pub url: String,
    #[serde(default = "default_backend_weight")]
    pub weight: f64,
    #[serde(default)]
    pub draining: Option<bool>,
    #[serde(default)]
    pub reserve: usize,
    #[serde(default)]
    pub soft_cap: usize,
}

/// Declarative model alias entry inside [`IrisFileConfig`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasFileConfig {
    pub alias: String,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub targets: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<RequestPriority>,
    #[serde(default)]
    pub core_parameters: serde_json::Map<String, serde_json::Value>,
}

impl IrisFileConfig {
    /// Parse a JSON configuration string with strict field and value validation.
    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let cfg: Self =
            serde_json::from_str(raw).map_err(|e| format!("invalid JSON config: {e}"))?;
        cfg.validate_fields()?;
        let _ = cfg.to_backend_specs()?;
        let _ = cfg.to_model_aliases()?;
        Ok(cfg)
    }

    fn validate_fields(&self) -> Result<(), String> {
        if let Some(ref listen) = self.listen {
            listen
                .parse::<SocketAddr>()
                .map_err(|e| format!("invalid 'listen' address '{listen}': {e}"))?;
        }
        if let Some(ref admin_listen) = self.admin_listen {
            admin_listen
                .parse::<SocketAddr>()
                .map_err(|e| format!("invalid 'admin_listen' address '{admin_listen}': {e}"))?;
        }
        if self.connect_timeout_ms == Some(0) {
            return Err("connect_timeout_ms must be > 0".to_owned());
        }
        if self.max_body_bytes == Some(0) {
            return Err("max_body_bytes must be > 0".to_owned());
        }
        if self.prefix_lru_entries == Some(0) {
            return Err("prefix_lru_entries must be > 0".to_owned());
        }
        if self.unhealthy_threshold == Some(0) {
            return Err("unhealthy_threshold must be > 0".to_owned());
        }
        if self.queue_timeout_ms == Some(0) {
            return Err("queue_timeout_ms must be > 0".to_owned());
        }
        Ok(())
    }

    /// Read and parse a JSON configuration file from disk.
    pub fn load_from_path(path: &Path) -> Result<Self, String> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read config '{}': {e}", path.display()))?;
        Self::from_json_str(&raw).map_err(|e| format!("in config '{}': {e}", path.display()))
    }

    /// Resolve a relative `admin_token_file` in this config against the config file's directory.
    pub fn resolve_admin_token_file(&self, config_path: &Path) -> Option<PathBuf> {
        let p = self.admin_token_file.as_deref()?;
        if p.is_absolute() {
            Some(p.to_path_buf())
        } else {
            Some(
                config_path
                    .parent()
                    .filter(|dir| !dir.as_os_str().is_empty())
                    .map(|dir| dir.join(p))
                    .unwrap_or_else(|| p.to_path_buf()),
            )
        }
    }

    /// Convert declarative backend entries into validated startup [`BackendSpec`]s.
    pub fn to_backend_specs(&self) -> Result<Vec<BackendSpec>, String> {
        let mut out = Vec::with_capacity(self.backends.len());
        let mut seen = HashSet::with_capacity(self.backends.len());
        for (idx, b) in self.backends.iter().enumerate() {
            let id = normalize_backend_id(b.id.as_deref(), idx)?;
            let url = validate_backend_url(&b.url)?;
            validate_weight(b.weight, &id)?;
            if !seen.insert(id.clone()) {
                return Err(format!("duplicate backend id '{id}'"));
            }
            out.push(BackendSpec {
                id,
                url,
                weight: b.weight,
                draining: b.draining.unwrap_or(false),
                reserve: b.reserve,
                soft_cap: b.soft_cap,
            });
        }
        Ok(out)
    }

    /// Convert declarative backend entries into validated live-reload specs.
    pub fn to_backend_reload_specs(&self) -> Result<Vec<BackendReloadSpec>, String> {
        let mut out = Vec::with_capacity(self.backends.len());
        let mut seen = HashSet::with_capacity(self.backends.len());
        for (idx, b) in self.backends.iter().enumerate() {
            let id = normalize_backend_id(b.id.as_deref(), idx)?;
            let url = validate_backend_url(&b.url)?;
            validate_weight(b.weight, &id)?;
            if !seen.insert(id.clone()) {
                return Err(format!("duplicate backend id '{id}'"));
            }
            out.push(BackendReloadSpec {
                id,
                url,
                weight: b.weight,
                draining: b.draining,
                reserve: Some(b.reserve),
                soft_cap: Some(b.soft_cap),
            });
        }
        Ok(out)
    }

    /// Convert declarative alias entries into validated [`ModelAlias`] definitions.
    pub fn to_model_aliases(&self) -> Result<Vec<ModelAlias>, String> {
        let Some(ref list) = self.aliases else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(list.len());
        let mut seen_aliases = HashSet::with_capacity(list.len());
        for a in list {
            let alias = a.alias.trim();
            if alias.is_empty() {
                return Err("empty alias name in config".to_owned());
            }
            if alias.contains('?') {
                return Err(format!(
                    "invalid alias '{alias}': alias name cannot contain '?'"
                ));
            }
            if !seen_aliases.insert(alias.to_owned()) {
                return Err(format!("duplicate model alias '{alias}'"));
            }

            let raw_targets: Vec<&str> = match (&a.target, &a.targets) {
                (Some(_), Some(_)) => {
                    return Err(format!(
                        "alias '{alias}': specify either 'target' or 'targets', not both"
                    ));
                }
                (Some(t), None) => t.split('|').collect(),
                (None, Some(ts)) => ts.iter().map(String::as_str).collect(),
                (None, None) => {
                    return Err(format!(
                        "alias '{alias}': must specify 'target' or 'targets'"
                    ));
                }
            };

            let mut target_models = Vec::new();
            let mut seen_targets = HashSet::new();
            for raw_t in raw_targets {
                let t = raw_t.trim();
                if t.is_empty() {
                    return Err(format!("alias '{alias}': empty target model entry"));
                }
                if seen_targets.insert(t.to_owned()) {
                    target_models.push(t.to_owned());
                }
            }
            if target_models.is_empty() {
                return Err(format!("alias '{alias}': empty target list"));
            }
            if target_models.len() > 1 && target_models.iter().any(|t| t == "*") {
                return Err(format!(
                    "alias '{alias}': wildcard '*' cannot be combined with explicit targets"
                ));
            }
            if a.core_parameters.contains_key("iris_priority") {
                return Err(format!(
                    "alias '{alias}': use top-level 'priority' instead of 'core_parameters.iris_priority'"
                ));
            }
            let target_model = target_models[0].clone();
            out.push(ModelAlias {
                alias: alias.to_owned(),
                target_model,
                target_models,
                core_parameters: a.core_parameters.clone(),
                default_priority: a.priority,
            });
        }
        Ok(out)
    }

    /// Build a Tier-1 [`RouterReload`] update from this parsed config file, preserving
    /// startup CLI fallbacks for any field omitted in the JSON file.
    pub fn to_router_reload(&self, fallbacks: &ReloadFallbacks) -> Result<RouterReload, String> {
        let backends = self.to_backend_reload_specs()?;
        let aliases = if self.aliases.is_some() {
            self.to_model_aliases()?
        } else if let Some(ref cli_aliases) = fallbacks.aliases {
            cli_aliases.clone()
        } else {
            Vec::new()
        };
        Ok(RouterReload {
            policy: self
                .policy
                .or(fallbacks.policy)
                .unwrap_or(RoutingPolicy::SoftPd),
            shared_selene: self.shared_selene.unwrap_or(fallbacks.shared_selene),
            prefill_busy_threshold: self
                .prefill_busy_threshold
                .or(fallbacks.prefill_busy_threshold)
                .unwrap_or(4096),
            max_prefix_imbalance: self.max_prefix_imbalance.or(fallbacks.max_prefix_imbalance),
            unhealthy_threshold: self
                .unhealthy_threshold
                .or(fallbacks.unhealthy_threshold)
                .unwrap_or(3),
            max_queue_depth: self
                .max_queue_depth
                .or(fallbacks.max_queue_depth)
                .unwrap_or(DEFAULT_MAX_QUEUE_DEPTH),
            queue_timeout_ms: self
                .queue_timeout_ms
                .or(fallbacks.queue_timeout_ms)
                .unwrap_or(DEFAULT_QUEUE_TIMEOUT_MS),
            soft_cap_wait_ms: self
                .soft_cap_wait_ms
                .or(fallbacks.soft_cap_wait_ms)
                .unwrap_or(DEFAULT_SOFT_CAP_WAIT_MS),
            aliases,
            backends,
        })
    }
}

/// Read an admin bearer token from a secret file (trimmed, rejecting empty files).
pub fn load_admin_token_file(path: &Path) -> Result<String, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read admin token file '{}': {e}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("admin token file '{}' is empty", path.display()));
    }
    Ok(trimmed.to_owned())
}

fn normalize_backend_id(id_opt: Option<&str>, idx: usize) -> Result<String, String> {
    match id_opt {
        Some(raw) => {
            let trimmed = raw.trim();
            validate_backend_id(trimmed)?;
            Ok(trimmed.to_owned())
        }
        None => Ok(format!("backend-{idx}")),
    }
}

fn validate_weight(weight: f64, id: &str) -> Result<(), String> {
    if !weight.is_finite() || weight <= 0.0 {
        return Err(format!(
            "invalid weight {weight} for backend '{id}': weight must be finite and > 0"
        ));
    }
    Ok(())
}
