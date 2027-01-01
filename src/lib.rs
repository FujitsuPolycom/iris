#![forbid(unsafe_code)]

pub mod adapters;
pub mod config;
pub mod grpc;
pub mod metrics;
pub mod prefix;
pub mod proxy;
pub mod router;
#[cfg(feature = "tui")]
pub mod tui;

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpListener;

use crate::proxy::{ProxyConfig, ProxyState, serve_with_admin, validate_admin_bind};
use crate::router::{BackendSpec, Router, RouterConfig};

/// Ergonomic builder for embedding an `iris` load balancer inside another Rust service
/// (for example `flare` or a test harness) without wiring `Router` / `ProxyState` manually.
#[derive(Debug, Clone)]
pub struct IrisBuilder {
    backends: Vec<BackendSpec>,
    router_config: RouterConfig,
    proxy_config: ProxyConfig,
}

impl IrisBuilder {
    pub fn new(backends: Vec<BackendSpec>) -> Self {
        Self {
            backends,
            router_config: RouterConfig::default(),
            proxy_config: ProxyConfig::default(),
        }
    }

    pub fn router_config(mut self, config: RouterConfig) -> Self {
        self.router_config = config;
        self
    }

    pub fn proxy_config(mut self, config: ProxyConfig) -> Self {
        self.proxy_config = config;
        self
    }

    pub fn build(self) -> Result<IrisServer, String> {
        let router = Router::new(self.backends, self.router_config)?;
        let state = ProxyState::new(router, self.proxy_config);
        Ok(IrisServer { state })
    }
}

/// Embedded `iris` proxy handle constructed via [`IrisBuilder`].
pub struct IrisServer {
    state: Arc<ProxyState>,
}

impl fmt::Debug for IrisServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IrisServer")
            .field("backends", &self.state.router.backends().len())
            .field("config", &self.state.config)
            .finish()
    }
}

impl IrisServer {
    pub fn router(&self) -> &Arc<Router> {
        &self.state.router
    }

    pub fn state(&self) -> &Arc<ProxyState> {
        &self.state
    }

    /// Serve on pre-bound main and optional admin listeners until `shutdown` resolves.
    pub async fn serve(
        self,
        listener: TcpListener,
        admin_listener: Option<TcpListener>,
        shutdown: impl Future<Output = ()>,
        force_shutdown: impl Future<Output = ()>,
    ) -> std::io::Result<()> {
        serve_with_admin(
            listener,
            admin_listener,
            self.state,
            shutdown,
            force_shutdown,
        )
        .await
    }

    /// Validate admin bind rules, bind TCP listener(s), and run until `shutdown` resolves.
    pub async fn bind_and_serve(
        self,
        listen_addr: SocketAddr,
        admin_addr: Option<SocketAddr>,
        shutdown: impl Future<Output = ()>,
        force_shutdown: impl Future<Output = ()>,
    ) -> std::io::Result<()> {
        if let Some(addr) = admin_addr {
            validate_admin_bind(addr, self.state.config.admin_token.is_some())
                .map_err(|msg| std::io::Error::new(std::io::ErrorKind::PermissionDenied, msg))?;
        }
        let listener = TcpListener::bind(listen_addr).await?;
        let admin_listener = if let Some(addr) = admin_addr {
            Some(TcpListener::bind(addr).await?)
        } else {
            None
        };
        self.serve(listener, admin_listener, shutdown, force_shutdown)
            .await
    }
}
