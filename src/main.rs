#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::time::Duration;

#[cfg(feature = "tui")]
use clap::{Args, Subcommand};
use clap::{CommandFactory, Parser};
use tokio::net::TcpListener;

use iris::prefix::DEFAULT_PREFIX_LRU_ENTRIES;
use iris::proxy::{DEFAULT_MAX_BODY_BYTES, ProxyConfig, ProxyState, serve};
use iris::router::{Router, RouterConfig, RoutingPolicy, parse_backend_spec, parse_model_alias};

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

    /// Listen address (host:port).
    #[arg(long, default_value = "0.0.0.0:8050")]
    listen: String,

    /// Upstream backend URL (`http://host:port` or `name=http://host:port[,weight=W]`). Repeatable.
    #[arg(long = "backend")]
    backends: Vec<String>,

    /// Short model alias (`ALIAS=TARGET1[|TARGET2|*][?k1=v1,k2=v2]`) with optional default `core_parameters`. Repeatable.
    #[arg(long = "alias")]
    aliases: Vec<String>,

    /// Routing policy.
    #[arg(long, value_enum, default_value_t = RoutingPolicy::SoftPd)]
    policy: RoutingPolicy,

    /// Enable shared Selene KV pool mode (scales down stickiness on busy/prefilling backends).
    #[arg(long, default_value_t = false)]
    shared_selene: bool,

    /// Max active-request lead a prefix-sticky backend may hold over the least-loaded peer before spilling (default: 1 with --shared-selene, 2 without; 0 disables spillover).
    #[arg(long)]
    max_prefix_imbalance: Option<u64>,

    /// Background Flare `/metrics` scrape interval in milliseconds (0 disables polling).
    #[arg(long, default_value_t = 500)]
    metrics_interval_ms: u64,

    /// Uncached prefill token threshold for Soft-PD prefill-isolation steering.
    #[arg(long, default_value_t = 4096)]
    prefill_busy_threshold: u64,

    /// Maximum chained prefix block hashes retained in the bounded LRU index.
    #[arg(long, default_value_t = DEFAULT_PREFIX_LRU_ENTRIES)]
    prefix_lru_entries: usize,

    /// Upstream TCP connect timeout in milliseconds.
    #[arg(long, default_value_t = 5000)]
    connect_timeout_ms: u64,

    /// Maximum request body size in bytes for buffered inference endpoints (default: 256 MiB).
    #[arg(long, default_value_t = DEFAULT_MAX_BODY_BYTES)]
    max_body_bytes: usize,

    /// Consecutive failed background health polls before marking a backend unhealthy.
    #[arg(long, default_value_t = 3)]
    unhealthy_threshold: u32,
}

#[cfg(feature = "tui")]
#[derive(Debug, Subcommand)]
enum Command {
    /// Live colorful prism terminal dashboard for a running iris instance.
    Top(TopArgs),
}

#[cfg(feature = "tui")]
#[derive(Debug, Args)]
struct TopArgs {
    /// Target iris URL (`http://host:port`, `http://host:port/`, or `host:port`).
    #[arg(default_value = iris::tui::DEFAULT_TOP_URL)]
    url: String,

    /// Refresh interval in milliseconds (clamped to 100..=10000).
    #[arg(long, default_value_t = iris::tui::DEFAULT_INTERVAL_MS)]
    interval_ms: u64,

    /// Fetch one snapshot, render one frame to stdout, and exit.
    #[arg(long, default_value_t = false)]
    once: bool,

    /// Disable ANSI colors (also respects NO_COLOR environment variable).
    #[arg(long, default_value_t = false)]
    no_color: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    #[cfg(feature = "tui")]
    if let Some(Command::Top(top)) = cli.command {
        let cfg = iris::tui::TopConfig {
            url: top.url,
            interval_ms: top.interval_ms,
            once: top.once,
            no_color: top.no_color,
        };
        return iris::tui::run_top(cfg).await;
    }

    if cli.backends.is_empty() {
        let mut cmd = Cli::command();
        cmd.error(
            clap::error::ErrorKind::MissingRequiredArgument,
            "the following required arguments were not provided:\n  --backend <BACKENDS>",
        )
        .exit();
    }

    let mut specs = Vec::with_capacity(cli.backends.len());
    for (idx, raw) in cli.backends.iter().enumerate() {
        specs.push(parse_backend_spec(raw, idx)?);
    }

    let mut aliases = Vec::with_capacity(cli.aliases.len());
    for raw in &cli.aliases {
        aliases.push(parse_model_alias(raw)?);
    }

    let router_cfg = RouterConfig {
        policy: cli.policy,
        shared_selene: cli.shared_selene,
        prefill_busy_threshold: cli.prefill_busy_threshold,
        prefix_lru_entries: cli.prefix_lru_entries,
        unhealthy_threshold: cli.unhealthy_threshold,
        max_prefix_imbalance: cli.max_prefix_imbalance,
        aliases,
    };
    let router = Router::new(specs, router_cfg)?;

    let proxy_cfg = ProxyConfig {
        connect_timeout: Duration::from_millis(cli.connect_timeout_ms),
        max_body_bytes: cli.max_body_bytes,
        metrics_interval: Duration::from_millis(cli.metrics_interval_ms),
    };
    let state = ProxyState::new(router, proxy_cfg);

    let listen_addr: SocketAddr = cli
        .listen
        .parse()
        .map_err(|e| format!("invalid --listen address '{}': {e}", cli.listen))?;
    let listener = TcpListener::bind(listen_addr).await?;
    let bound = listener.local_addr()?;

    let backend_summary: Vec<String> = state
        .router
        .backends()
        .iter()
        .map(|b| format!("{}={} (w={})", b.id, b.url, b.weight))
        .collect();
    eprintln!(
        "iris listening on http://{bound} policy={} shared_selene={} max_prefix_imbalance={} prefill_busy_threshold={} lru={} aliases={} backends=[{}]",
        cli.policy.as_str(),
        cli.shared_selene,
        state.router.config().effective_max_prefix_imbalance(),
        cli.prefill_busy_threshold,
        cli.prefix_lru_entries,
        state.router.config().aliases.len(),
        backend_summary.join(", "),
    );

    serve(listener, state, shutdown_signal()).await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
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
            "--backend",
            "pair0=http://127.0.0.1:8053,weight=5",
            "--backend",
            "pair1=http://127.0.0.1:8054,weight=1",
            "--policy",
            "soft-pd",
            "--shared-selene",
            "--alias",
            "fast=Model-A|Model-B",
        ])
        .expect("server CLI should parse");

        #[cfg(feature = "tui")]
        assert!(cli.command.is_none());
        assert_eq!(cli.listen, "0.0.0.0:8052");
        assert_eq!(cli.backends.len(), 2);
        assert!(cli.shared_selene);
        assert_eq!(cli.aliases, vec!["fast=Model-A|Model-B"]);
    }

    #[cfg(feature = "tui")]
    #[test]
    fn cli_parses_top_subcommand_defaults_and_flags() {
        let defaults = Cli::try_parse_from(["iris", "top"]).expect("iris top should parse");
        match defaults.command {
            Some(Command::Top(top)) => {
                assert_eq!(top.url, iris::tui::DEFAULT_TOP_URL);
                assert_eq!(top.interval_ms, iris::tui::DEFAULT_INTERVAL_MS);
                assert!(!top.once);
                assert!(!top.no_color);
            }
            None => panic!("expected Top subcommand"),
        }

        let explicit = Cli::try_parse_from([
            "iris",
            "top",
            "http://192.0.2.10:8055",
            "--interval-ms",
            "100",
            "--once",
            "--no-color",
        ])
        .expect("iris top with flags should parse");
        match explicit.command {
            Some(Command::Top(top)) => {
                assert_eq!(top.url, "http://192.0.2.10:8055");
                assert_eq!(top.interval_ms, 100);
                assert!(top.once);
                assert!(top.no_color);
            }
            None => panic!("expected Top subcommand"),
        }

        let bare_host = Cli::try_parse_from(["iris", "top", "192.0.2.10:8055"])
            .expect("iris top bare host:port should parse");
        match bare_host.command {
            Some(Command::Top(top)) => {
                assert_eq!(
                    iris::tui::normalize_target_url(&top.url).unwrap(),
                    "http://192.0.2.10:8055"
                );
            }
            None => panic!("expected Top subcommand"),
        }
    }
}
