#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[cfg(feature = "tui")]
use clap::{Args, Subcommand};
use clap::{CommandFactory, Parser};
use tokio::net::TcpListener;

use iris::config::{IrisFileConfig, ReloadFallbacks, load_admin_token_file};
use iris::prefix::DEFAULT_PREFIX_LRU_ENTRIES;
use iris::proxy::{
    DEFAULT_MAX_BODY_BYTES, DEFAULT_SHUTDOWN_TIMEOUT_MS, ProxyConfig, ProxyState, serve_with_admin,
    validate_admin_bind,
};
use iris::router::{
    DEFAULT_MAX_QUEUE_DEPTH, DEFAULT_QUEUE_TIMEOUT_MS, DEFAULT_SOFT_CAP_WAIT_MS, Router,
    RouterConfig, RoutingPolicy, parse_backend_spec, parse_model_alias,
};

const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:8050";

#[derive(Debug, Parser)]
#[command(
    name = "iris",
    version,
    about = "Lean, pure-Rust, HyperFlare-native prefix-aware and Soft-PD load balancer"
)]
#[cfg_attr(feature = "tui", command(args_conflicts_with_subcommands = true))]
struct Cli {
    #[cfg(feature = "tui")]
    #[command(subcommand)]
    command: Option<Command>,

    /// Path to declarative JSON configuration file (supports live reload via SIGHUP / POST /admin/reload).
    #[arg(long)]
    config: Option<PathBuf>,

    /// Listen address (host:port; default: 0.0.0.0:8050).
    #[arg(long)]
    listen: Option<String>,

    /// Optional dedicated admin listen address (host:port). Loopback requires no token; non-loopback requires IRIS_ADMIN_TOKEN or --admin-token-file.
    #[arg(long)]
    admin_listen: Option<String>,

    /// Path to file containing the admin bearer token (overridden by IRIS_ADMIN_TOKEN env var). Also enables `/admin/*` on the main listener.
    #[arg(long)]
    admin_token_file: Option<PathBuf>,

    /// Upstream backend URL (`http://host:port` or `name=http://host:port[,weight=W][,draining=true][,reserve=N][,soft_cap=N]`). Repeatable.
    #[arg(long = "backend")]
    backends: Vec<String>,

    /// Short model alias (`ALIAS=TARGET1[|TARGET2|*][?k1=v1,iris_priority=high|normal|low]`) with optional default `core_parameters` and priority. Repeatable.
    #[arg(long = "alias")]
    aliases: Vec<String>,

    /// Routing policy (default: soft-pd).
    #[arg(long, value_enum)]
    policy: Option<RoutingPolicy>,

    /// Enable shared Selene KV pool mode (scales down stickiness on busy/prefilling backends).
    #[arg(long, default_value_t = false)]
    shared_selene: bool,

    /// Max active-request lead a prefix-sticky backend may hold over the least-loaded peer before spilling (default: 1 with --shared-selene, 2 without; 0 disables spillover).
    #[arg(long)]
    max_prefix_imbalance: Option<u64>,

    /// Background Flare `/metrics` scrape interval in milliseconds (0 disables polling; default: 500).
    #[arg(long)]
    metrics_interval_ms: Option<u64>,

    /// Uncached prefill token threshold for Soft-PD prefill-isolation steering (default: 4096).
    #[arg(long)]
    prefill_busy_threshold: Option<u64>,

    /// Maximum chained prefix block hashes retained in the bounded LRU index (default: 32768).
    #[arg(long)]
    prefix_lru_entries: Option<usize>,

    /// Upstream TCP connect timeout in milliseconds (default: 5000).
    #[arg(long)]
    connect_timeout_ms: Option<u64>,

    /// Graceful shutdown drain timeout in milliseconds for in-flight SSE streams (0 exits immediately; default: 30000).
    #[arg(long)]
    shutdown_timeout_ms: Option<u64>,

    /// Maximum request body size in bytes for buffered inference endpoints (default: 256 MiB).
    #[arg(long)]
    max_body_bytes: Option<usize>,

    /// Consecutive failed background health polls before marking a backend unhealthy (default: 3).
    #[arg(long)]
    unhealthy_threshold: Option<u32>,

    /// Maximum requests held in the Iris priority backfill queue when fast slots are full/reserved and slow tiers hit `soft_cap` (0 disables queuing; default: 0).
    #[arg(long)]
    max_queue_depth: Option<usize>,

    /// Maximum time a request may wait in the backfill queue before returning HTTP 503 (default: 60000 ms).
    #[arg(long)]
    queue_timeout_ms: Option<u64>,

    /// Wait duration before a queued request may burst above a backend's `soft_cap` into remaining physical slots (0 disables bursting; default: 15000 ms).
    #[arg(long)]
    soft_cap_wait_ms: Option<u64>,
}

#[cfg(feature = "tui")]
#[derive(Debug, Subcommand)]
enum Command {
    /// Live multi-cluster terminal dashboard for one or more running iris instances.
    Top(TopArgs),
}

#[cfg(feature = "tui")]
#[derive(Debug, Args)]
struct TopArgs {
    /// Target iris URL(s) (`http://host:port`, `host:port`, or `label=http://host:port[,admin=http://host:port]`; default: http://127.0.0.1:8052).
    #[arg(value_name = "URL")]
    urls: Vec<String>,

    /// Path to a file containing the admin bearer token for interactive drain/undrain (`d`/`D`).
    /// Overridden by `IRIS_ADMIN_TOKEN`; falls back to `IRIS_ADMIN_TOKEN_FILE`.
    #[arg(long)]
    admin_token_file: Option<PathBuf>,

    /// Refresh interval in milliseconds (clamped to 100..=10000).
    #[arg(long, default_value_t = iris::tui::DEFAULT_INTERVAL_MS)]
    interval_ms: u64,

    /// Fetch one snapshot, render frame(s) to stdout, and exit.
    #[arg(long, default_value_t = false)]
    once: bool,

    /// Color theme (`slate` toned-down default, `nord`, `amber`, `mono`, `prism`; cycle & save with `t`).
    /// Precedence: `--theme` > `IRIS_THEME` > saved `top.json` > `slate`.
    #[arg(long, value_enum, ignore_case = true)]
    theme: Option<iris::tui::TopTheme>,

    /// Live Activity visualization (`bars` compact sparklines or `graphs` HyperFlare-style Braille charts; toggle & save with `g`).
    /// Precedence: `--activity-style` > `IRIS_ACTIVITY_STYLE` > saved `top.json` > `bars`.
    #[arg(long, value_enum, ignore_case = true)]
    activity_style: Option<iris::tui::ActivityStyle>,

    /// Disable ANSI colors (also respects NO_COLOR environment variable).
    #[arg(long, default_value_t = false)]
    no_color: bool,
}

#[cfg(feature = "tui")]
fn resolve_top_theme(
    cli_theme: Option<iris::tui::TopTheme>,
) -> Result<iris::tui::TopTheme, String> {
    let env_theme = std::env::var("IRIS_THEME");
    let saved_theme = if cli_theme.is_none()
        && (matches!(env_theme.as_deref(), Err(std::env::VarError::NotPresent))
            || matches!(env_theme.as_deref(), Ok(s) if s.trim().is_empty()))
    {
        iris::tui::load_saved_theme()
    } else {
        None
    };
    resolve_top_theme_with_sources(cli_theme, env_theme, saved_theme)
}

#[cfg(feature = "tui")]
fn resolve_top_theme_with_sources(
    cli_theme: Option<iris::tui::TopTheme>,
    env_theme: Result<String, std::env::VarError>,
    saved_theme: Option<iris::tui::TopTheme>,
) -> Result<iris::tui::TopTheme, String> {
    if let Some(t) = cli_theme {
        return Ok(t);
    }
    match env_theme {
        Ok(raw) => {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return iris::tui::TopTheme::parse_name(trimmed);
            }
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err("IRIS_THEME environment variable is not valid UTF-8".to_owned());
        }
    }
    Ok(saved_theme.unwrap_or_default())
}

#[cfg(feature = "tui")]
fn resolve_top_activity_style(
    cli_style: Option<iris::tui::ActivityStyle>,
) -> Result<iris::tui::ActivityStyle, String> {
    let env_style = std::env::var("IRIS_ACTIVITY_STYLE");
    let saved_style = if cli_style.is_none()
        && (matches!(env_style.as_deref(), Err(std::env::VarError::NotPresent))
            || matches!(env_style.as_deref(), Ok(s) if s.trim().is_empty()))
    {
        iris::tui::load_saved_activity_style()
    } else {
        None
    };
    resolve_top_activity_style_with_sources(cli_style, env_style, saved_style)
}

#[cfg(feature = "tui")]
fn resolve_top_activity_style_with_sources(
    cli_style: Option<iris::tui::ActivityStyle>,
    env_style: Result<String, std::env::VarError>,
    saved_style: Option<iris::tui::ActivityStyle>,
) -> Result<iris::tui::ActivityStyle, String> {
    if let Some(s) = cli_style {
        return Ok(s);
    }
    match env_style {
        Ok(raw) => {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return iris::tui::ActivityStyle::parse_name(trimmed);
            }
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err("IRIS_ACTIVITY_STYLE environment variable is not valid UTF-8".to_owned());
        }
    }
    Ok(saved_style.unwrap_or_default())
}

fn resolve_admin_token(
    cli_token_file: Option<&std::path::Path>,
    config_token_file: Option<&std::path::Path>,
    allow_env_token_file: bool,
) -> Result<Option<String>, String> {
    let env_token = std::env::var("IRIS_ADMIN_TOKEN");
    let env_file = std::env::var_os("IRIS_ADMIN_TOKEN_FILE")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from);
    resolve_admin_token_with_env(
        env_token,
        cli_token_file,
        env_file.as_deref(),
        config_token_file,
        allow_env_token_file,
    )
}

fn resolve_admin_token_with_env(
    env_token: Result<String, std::env::VarError>,
    cli_token_file: Option<&std::path::Path>,
    env_token_file: Option<&std::path::Path>,
    config_token_file: Option<&std::path::Path>,
    allow_env_token_file: bool,
) -> Result<Option<String>, String> {
    match env_token {
        Ok(raw) => {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_owned()));
            }
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err("IRIS_ADMIN_TOKEN environment variable is not valid UTF-8".to_owned());
        }
    }
    if let Some(path) = cli_token_file {
        return Ok(Some(load_admin_token_file(path)?));
    }
    if allow_env_token_file && let Some(path) = env_token_file {
        return Ok(Some(load_admin_token_file(path)?));
    }
    if let Some(path) = config_token_file {
        return Ok(Some(load_admin_token_file(path)?));
    }
    Ok(None)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    #[cfg(feature = "tui")]
    if let Some(Command::Top(top)) = cli.command {
        let theme = resolve_top_theme(top.theme)?;
        let activity_style = resolve_top_activity_style(top.activity_style)?;
        let admin_token = if top.once && top.admin_token_file.is_none() {
            None
        } else {
            resolve_admin_token(top.admin_token_file.as_deref(), None, true)?
        };
        let cfg = iris::tui::TopConfig {
            urls: top.urls,
            interval_ms: top.interval_ms,
            once: top.once,
            no_color: top.no_color,
            theme,
            activity_style,
            admin_token,
        };
        return iris::tui::run_top(cfg).await;
    }

    let file_cfg = match cli.config.as_deref() {
        Some(path) => Some(IrisFileConfig::load_from_path(path)?),
        None => None,
    };

    let specs = if !cli.backends.is_empty() {
        let mut out = Vec::with_capacity(cli.backends.len());
        for (idx, raw) in cli.backends.iter().enumerate() {
            out.push(parse_backend_spec(raw, idx)?);
        }
        out
    } else if let Some(ref fc) = file_cfg {
        fc.to_backend_specs()?
    } else {
        Vec::new()
    };

    if specs.is_empty() {
        let mut cmd = Cli::command();
        cmd.error(
            clap::error::ErrorKind::MissingRequiredArgument,
            "the following required arguments were not provided:\n  --backend <BACKENDS> (or backends in --config)",
        )
        .exit();
    }

    let aliases = if !cli.aliases.is_empty() {
        let mut out = Vec::with_capacity(cli.aliases.len());
        for raw in &cli.aliases {
            out.push(parse_model_alias(raw)?);
        }
        out
    } else if let Some(ref fc) = file_cfg {
        fc.to_model_aliases()?
    } else {
        Vec::new()
    };

    let listen_str = cli
        .listen
        .clone()
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.listen.clone()))
        .unwrap_or_else(|| DEFAULT_LISTEN_ADDR.to_owned());
    let admin_listen_str = cli
        .admin_listen
        .clone()
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.admin_listen.clone()));

    let file_token_path = match (&file_cfg, cli.config.as_deref()) {
        (Some(fc), Some(cfg_path)) => fc.resolve_admin_token_file(cfg_path),
        _ => None,
    };
    let admin_token = resolve_admin_token(
        cli.admin_token_file.as_deref(),
        file_token_path.as_deref(),
        false,
    )?;

    let cli_aliases_fallback = if !cli.aliases.is_empty() {
        Some(aliases.clone())
    } else {
        None
    };
    let reload_fallbacks = ReloadFallbacks {
        policy: cli.policy,
        shared_selene: cli.shared_selene,
        max_prefix_imbalance: cli.max_prefix_imbalance,
        prefill_busy_threshold: cli.prefill_busy_threshold,
        unhealthy_threshold: cli.unhealthy_threshold,
        max_queue_depth: cli.max_queue_depth,
        queue_timeout_ms: cli.queue_timeout_ms,
        soft_cap_wait_ms: cli.soft_cap_wait_ms,
        aliases: cli_aliases_fallback,
    };

    let policy = cli
        .policy
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.policy))
        .unwrap_or(RoutingPolicy::SoftPd);
    let shared_selene = cli.shared_selene
        || file_cfg
            .as_ref()
            .and_then(|fc| fc.shared_selene)
            .unwrap_or(false);
    let max_prefix_imbalance = cli
        .max_prefix_imbalance
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.max_prefix_imbalance));
    let metrics_interval_ms = cli
        .metrics_interval_ms
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.metrics_interval_ms))
        .unwrap_or(500);
    let prefill_busy_threshold = cli
        .prefill_busy_threshold
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.prefill_busy_threshold))
        .unwrap_or(4096);
    let prefix_lru_entries = cli
        .prefix_lru_entries
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.prefix_lru_entries))
        .unwrap_or(DEFAULT_PREFIX_LRU_ENTRIES);
    let connect_timeout_ms = cli
        .connect_timeout_ms
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.connect_timeout_ms))
        .unwrap_or(5000);
    let shutdown_timeout_ms = cli
        .shutdown_timeout_ms
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.shutdown_timeout_ms))
        .unwrap_or(DEFAULT_SHUTDOWN_TIMEOUT_MS);
    let max_body_bytes = cli
        .max_body_bytes
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.max_body_bytes))
        .unwrap_or(DEFAULT_MAX_BODY_BYTES);
    let unhealthy_threshold = cli
        .unhealthy_threshold
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.unhealthy_threshold))
        .unwrap_or(3);
    let max_queue_depth = cli
        .max_queue_depth
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.max_queue_depth))
        .unwrap_or(DEFAULT_MAX_QUEUE_DEPTH);
    let queue_timeout_ms = cli
        .queue_timeout_ms
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.queue_timeout_ms))
        .unwrap_or(DEFAULT_QUEUE_TIMEOUT_MS);
    let soft_cap_wait_ms = cli
        .soft_cap_wait_ms
        .or_else(|| file_cfg.as_ref().and_then(|fc| fc.soft_cap_wait_ms))
        .unwrap_or(DEFAULT_SOFT_CAP_WAIT_MS);

    let router_cfg = RouterConfig {
        policy,
        shared_selene,
        prefill_busy_threshold,
        prefix_lru_entries,
        unhealthy_threshold,
        max_prefix_imbalance,
        max_queue_depth,
        queue_timeout_ms,
        soft_cap_wait_ms,
        aliases,
    };
    let router = Router::new(specs, router_cfg)?;

    let proxy_cfg = ProxyConfig {
        connect_timeout: Duration::from_millis(connect_timeout_ms),
        max_body_bytes,
        metrics_interval: Duration::from_millis(metrics_interval_ms),
        shutdown_timeout: Duration::from_millis(shutdown_timeout_ms),
        admin_token,
        config_path: cli.config.clone(),
        reload_fallbacks,
    };
    let state = ProxyState::new(router, proxy_cfg);

    let listen_addr: SocketAddr = listen_str
        .parse()
        .map_err(|e| format!("invalid --listen address '{listen_str}': {e}"))?;
    let listener = TcpListener::bind(listen_addr).await?;
    let bound = listener.local_addr()?;

    let admin_listener = if let Some(ref admin_str) = admin_listen_str {
        let admin_addr: SocketAddr = admin_str
            .parse()
            .map_err(|e| format!("invalid --admin-listen address '{admin_str}': {e}"))?;
        validate_admin_bind(admin_addr, state.config.admin_token.is_some())?;
        Some(TcpListener::bind(admin_addr).await?)
    } else {
        None
    };

    let backend_summary: Vec<String> = state
        .router
        .backends()
        .iter()
        .map(|b| {
            let mut attrs = format!("w={}", b.weight());
            if b.reserve() > 0 {
                attrs.push_str(&format!(",rsv={}", b.reserve()));
            }
            if b.soft_cap() > 0 {
                attrs.push_str(&format!(",cap={}", b.soft_cap()));
            }
            if b.is_draining() {
                attrs.push_str(",draining");
            }
            format!("{}={} ({attrs})", b.id, b.url)
        })
        .collect();
    let cfg_now = state.router.config();
    let admin_info = match (&admin_listener, state.config.admin_token.is_some()) {
        (Some(l), true) => format!(" admin=http://{} (token)", l.local_addr()?),
        (Some(l), false) => format!(" admin=http://{} (loopback)", l.local_addr()?),
        (None, true) => " admin=main (token)".to_owned(),
        (None, false) => String::new(),
    };
    eprintln!(
        "iris listening on http://{bound}{admin_info} policy={} shared_selene={} max_prefix_imbalance={} prefill_busy_threshold={} lru={} aliases={} queue_depth={} shutdown_timeout_ms={} backends=[{}]",
        cfg_now.policy.as_str(),
        cfg_now.shared_selene,
        cfg_now.effective_max_prefix_imbalance(),
        cfg_now.prefill_busy_threshold,
        cfg_now.prefix_lru_entries,
        cfg_now.aliases.len(),
        cfg_now.max_queue_depth,
        shutdown_timeout_ms,
        backend_summary.join(", "),
    );

    #[cfg(unix)]
    let sighup_handle = if state.config.config_path.is_some() {
        let reload_state = std::sync::Arc::clone(&state);
        Some(tokio::spawn(async move {
            if let Ok(mut sig) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            {
                while sig.recv().await.is_some() {
                    match reload_state.reload_config_from_disk().await {
                        Ok(summary) => eprintln!(
                            "iris SIGHUP reloaded config: policy={} shared_selene={} max_prefix_imbalance={} aliases={} backends={}",
                            summary.policy.as_str(),
                            summary.shared_selene,
                            summary.max_prefix_imbalance,
                            summary.aliases_count,
                            summary.backends_updated,
                        ),
                        Err(err) => {
                            eprintln!(
                                "iris SIGHUP reload rejected (keeping previous config): {err}"
                            )
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    let (graceful_rx, force_rx) = spawn_shutdown_signals(shutdown_timeout_ms);
    let serve_result = serve_with_admin(
        listener,
        admin_listener,
        state,
        async move {
            let _ = graceful_rx.await;
        },
        async move {
            let _ = force_rx.await;
        },
    )
    .await;

    #[cfg(unix)]
    if let Some(h) = sighup_handle {
        h.abort();
    }

    serve_result?;
    Ok(())
}

#[cfg(unix)]
async fn wait_unix_shutdown_signal(
    sigint: &mut Option<tokio::signal::unix::Signal>,
    sigterm: &mut Option<tokio::signal::unix::Signal>,
) {
    let int_fut = async {
        if let Some(sig) = sigint.as_mut() {
            sig.recv().await;
        } else {
            let _ = tokio::signal::ctrl_c().await;
        }
    };
    let term_fut = async {
        if let Some(sig) = sigterm.as_mut() {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        _ = int_fut => {}
        _ = term_fut => {}
    }
}

fn spawn_shutdown_signals(
    shutdown_timeout_ms: u64,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (graceful_tx, graceful_rx) = tokio::sync::oneshot::channel();
    let (force_tx, force_rx) = tokio::sync::oneshot::channel();

    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            let mut sigint =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();

            wait_unix_shutdown_signal(&mut sigint, &mut sigterm).await;
            eprintln!(
                "iris shutting down: stopped accepting new connections, draining active streams (timeout={}ms)...",
                shutdown_timeout_ms
            );
            let _ = graceful_tx.send(());

            wait_unix_shutdown_signal(&mut sigint, &mut sigterm).await;
            eprintln!("iris received second shutdown signal; forcing immediate exit");
            let _ = force_tx.send(());
        }

        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            eprintln!(
                "iris shutting down: stopped accepting new connections, draining active streams (timeout={}ms)...",
                shutdown_timeout_ms
            );
            let _ = graceful_tx.send(());

            let _ = tokio::signal::ctrl_c().await;
            eprintln!("iris received second shutdown signal; forcing immediate exit");
            let _ = force_tx.send(());
        }
    });

    (graceful_rx, force_rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_bare_server_flags_without_breaking_changes() {
        let cli = Cli::try_parse_from([
            "iris",
            "--listen",
            "0.0.0.0:8052",
            "--admin-listen",
            "127.0.0.1:9052",
            "--shutdown-timeout-ms",
            "15000",
            "--backend",
            "pair0=http://127.0.0.1:8053,weight=5,reserve=2",
            "--backend",
            "pair1=http://127.0.0.1:8054,weight=1,draining=true,soft_cap=8",
            "--policy",
            "soft-pd",
            "--shared-selene",
            "--max-queue-depth",
            "64",
            "--queue-timeout-ms",
            "45000",
            "--soft-cap-wait-ms",
            "10000",
            "--alias",
            "fast=Model-A|Model-B?iris_priority=high",
        ])
        .expect("server CLI should parse");

        #[cfg(feature = "tui")]
        assert!(cli.command.is_none());
        assert_eq!(cli.listen.as_deref(), Some("0.0.0.0:8052"));
        assert_eq!(cli.admin_listen.as_deref(), Some("127.0.0.1:9052"));
        assert_eq!(cli.shutdown_timeout_ms, Some(15_000));
        assert_eq!(cli.backends.len(), 2);
        assert!(cli.shared_selene);
        assert_eq!(cli.max_queue_depth, Some(64));
        assert_eq!(cli.queue_timeout_ms, Some(45_000));
        assert_eq!(cli.soft_cap_wait_ms, Some(10_000));
        assert_eq!(cli.aliases, vec!["fast=Model-A|Model-B?iris_priority=high"]);
    }

    #[test]
    fn cli_parses_config_flag_without_backends() {
        let cli = Cli::try_parse_from(["iris", "--config", "iris.json"])
            .expect("--config CLI should parse");
        assert_eq!(cli.config, Some(PathBuf::from("iris.json")));
        assert!(cli.backends.is_empty());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn cli_parses_top_subcommand_defaults_flags_and_multi_urls() {
        let defaults = Cli::try_parse_from(["iris", "top"]).expect("iris top should parse");
        match defaults.command {
            Some(Command::Top(top)) => {
                assert!(top.urls.is_empty());
                assert_eq!(top.interval_ms, iris::tui::DEFAULT_INTERVAL_MS);
                assert!(top.theme.is_none());
                assert!(!top.once);
                assert!(!top.no_color);
            }
            None => panic!("expected Top subcommand"),
        }

        let explicit = Cli::try_parse_from([
            "iris",
            "top",
            "http://192.0.2.10:8055",
            "spark=192.0.2.20:8050,admin=127.0.0.1:9050",
            "--admin-token-file",
            "admin.token",
            "--theme",
            "nord",
            "--interval-ms",
            "100",
            "--once",
            "--no-color",
        ])
        .expect("iris top with multi-URLs and flags should parse");
        match explicit.command {
            Some(Command::Top(top)) => {
                assert_eq!(
                    top.urls,
                    vec![
                        "http://192.0.2.10:8055",
                        "spark=192.0.2.20:8050,admin=127.0.0.1:9050"
                    ]
                );
                assert_eq!(top.admin_token_file, Some(PathBuf::from("admin.token")));
                assert_eq!(top.theme, Some(iris::tui::TopTheme::Nord));
                assert_eq!(top.interval_ms, 100);
                assert!(top.once);
                assert!(top.no_color);
            }
            None => panic!("expected Top subcommand"),
        }

        let spec =
            iris::tui::parse_target_spec("spark=192.0.2.20:8050,admin=127.0.0.1:9050").unwrap();
        assert_eq!(spec.label, "spark");
        assert_eq!(spec.url, "http://192.0.2.20:8050");
        assert_eq!(spec.admin_url.as_deref(), Some("http://127.0.0.1:9050"));

        // Case-insensitive and alias `--theme` CLI values match `IRIS_THEME` behavior.
        for (raw, expected) in [
            ("NORD", iris::tui::TopTheme::Nord),
            ("monochrome", iris::tui::TopTheme::Mono),
            ("RAINBOW", iris::tui::TopTheme::Prism),
        ] {
            let parsed = Cli::try_parse_from(["iris", "top", "--theme", raw]).unwrap();
            match parsed.command {
                Some(Command::Top(top)) => assert_eq!(top.theme, Some(expected)),
                None => panic!("expected Top"),
            }
        }

        // `resolve_top_theme_with_sources` precedence: CLI > IRIS_THEME > saved prefs > Slate.
        assert_eq!(
            resolve_top_theme_with_sources(
                Some(iris::tui::TopTheme::Amber),
                Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                    "bad"
                ))),
                Some(iris::tui::TopTheme::Nord),
            )
            .unwrap(),
            iris::tui::TopTheme::Amber
        );
        assert_eq!(
            resolve_top_theme_with_sources(
                None,
                Err(std::env::VarError::NotPresent),
                Some(iris::tui::TopTheme::Nord),
            )
            .unwrap(),
            iris::tui::TopTheme::Nord
        );
        assert_eq!(
            resolve_top_theme_with_sources(
                None,
                Ok("   ".to_owned()),
                Some(iris::tui::TopTheme::Mono),
            )
            .unwrap(),
            iris::tui::TopTheme::Mono
        );
        assert_eq!(
            resolve_top_theme_with_sources(None, Err(std::env::VarError::NotPresent), None)
                .unwrap(),
            iris::tui::TopTheme::Slate
        );
        assert_eq!(
            resolve_top_theme_with_sources(None, Ok("   ".to_owned()), None).unwrap(),
            iris::tui::TopTheme::Slate
        );
        assert_eq!(
            resolve_top_theme_with_sources(
                None,
                Ok("  Nord ".to_owned()),
                Some(iris::tui::TopTheme::Amber),
            )
            .unwrap(),
            iris::tui::TopTheme::Nord
        );
        assert!(resolve_top_theme_with_sources(None, Ok("neon".to_owned()), None).is_err());
        assert!(
            resolve_top_theme_with_sources(
                None,
                Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                    "bad"
                ))),
                Some(iris::tui::TopTheme::Nord),
            )
            .unwrap_err()
            .contains("not valid UTF-8")
        );

        // Activity style precedence: CLI > IRIS_ACTIVITY_STYLE > saved top.json > Bars.
        assert_eq!(
            resolve_top_activity_style_with_sources(
                Some(iris::tui::ActivityStyle::Graphs),
                Ok("bars".to_owned()),
                Some(iris::tui::ActivityStyle::Bars),
            )
            .unwrap(),
            iris::tui::ActivityStyle::Graphs
        );
        assert_eq!(
            resolve_top_activity_style_with_sources(
                None,
                Ok(" flare ".to_owned()),
                Some(iris::tui::ActivityStyle::Bars),
            )
            .unwrap(),
            iris::tui::ActivityStyle::Graphs
        );
        assert_eq!(
            resolve_top_activity_style_with_sources(
                None,
                Err(std::env::VarError::NotPresent),
                Some(iris::tui::ActivityStyle::Graphs),
            )
            .unwrap(),
            iris::tui::ActivityStyle::Graphs
        );
        assert_eq!(
            resolve_top_activity_style_with_sources(None, Ok("   ".to_owned()), None).unwrap(),
            iris::tui::ActivityStyle::Bars
        );
        assert!(
            resolve_top_activity_style_with_sources(None, Ok("radar".to_owned()), None).is_err()
        );
        assert!(
            resolve_top_activity_style_with_sources(
                None,
                Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                    "bad"
                ))),
                Some(iris::tui::ActivityStyle::Graphs),
            )
            .unwrap_err()
            .contains("not valid UTF-8")
        );
    }

    #[test]
    fn resolve_admin_token_precedence_scoping_and_utf8_errors() {
        let dir = std::env::temp_dir().join(format!("iris-tok-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let cli_file = dir.join("cli.token");
        let env_file = dir.join("env.token");
        let cfg_file = dir.join("cfg.token");
        std::fs::write(&cli_file, "  cli-secret  \n").unwrap();
        std::fs::write(&env_file, "env-file-secret\n").unwrap();
        std::fs::write(&cfg_file, "cfg-secret\n").unwrap();

        // Direct env token wins over all files and trims whitespace.
        assert_eq!(
            resolve_admin_token_with_env(
                Ok("  direct-env  ".to_owned()),
                Some(&cli_file),
                Some(&env_file),
                Some(&cfg_file),
                true,
            )
            .unwrap()
            .as_deref(),
            Some("direct-env")
        );

        // Non-UTF-8 env token fails closed without leaking bytes.
        let bad = resolve_admin_token_with_env(
            Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                "bad",
            ))),
            Some(&cli_file),
            None,
            None,
            true,
        )
        .unwrap_err();
        assert!(bad.contains("not valid UTF-8"));

        // Server path (`allow_env_token_file = false`) ignores IRIS_ADMIN_TOKEN_FILE and honors config.
        assert_eq!(
            resolve_admin_token_with_env(
                Err(std::env::VarError::NotPresent),
                None,
                Some(&env_file),
                Some(&cfg_file),
                false,
            )
            .unwrap()
            .as_deref(),
            Some("cfg-secret")
        );
        assert_eq!(
            resolve_admin_token_with_env(
                Err(std::env::VarError::NotPresent),
                None,
                Some(&env_file),
                None,
                false,
            )
            .unwrap(),
            None
        );

        // `iris top` path (`allow_env_token_file = true`) reads IRIS_ADMIN_TOKEN_FILE unless CLI overrides.
        assert_eq!(
            resolve_admin_token_with_env(
                Err(std::env::VarError::NotPresent),
                None,
                Some(&env_file),
                None,
                true,
            )
            .unwrap()
            .as_deref(),
            Some("env-file-secret")
        );
        assert_eq!(
            resolve_admin_token_with_env(
                Err(std::env::VarError::NotPresent),
                Some(&cli_file),
                Some(&env_file),
                None,
                true,
            )
            .unwrap()
            .as_deref(),
            Some("cli-secret")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
