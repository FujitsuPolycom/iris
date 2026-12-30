#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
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
struct Cli {
    /// Listen address (host:port).
    #[arg(long, default_value = "0.0.0.0:8050")]
    listen: String,

    /// Upstream backend URL (`http://host:port` or `name=http://host:port[,weight=W]`). Repeatable.
    #[arg(long = "backend", required = true)]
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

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
