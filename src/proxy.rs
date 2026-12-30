use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    ACCEPT, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderName, HeaderValue,
};
use http::{Method, Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;

use crate::metrics::{
    HealthState, HttpClient, aggregate_json_metrics, aggregate_prometheus_metrics,
    fetch_backend_text, poll_backend_once, spawn_scrapers,
};
use crate::prefix::{PrefixAnalysis, extract_request_prefix};
use crate::router::{RequestLease, Router, prepare_alias_request, rewrite_json_model};

pub const DEFAULT_MAX_BODY_BYTES: usize = 256 * 1024 * 1024;
pub const HEADER_ROUTER_BACKEND: &str = "x-iris-backend";
pub const HEADER_ROUTER_REASON: &str = "x-iris-reason";

const HOP_BY_HOP_HEADERS: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Configuration for the HTTP/1.1 + SSE reverse proxy layer.
#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub connect_timeout: Duration,
    pub max_body_bytes: usize,
    pub metrics_interval: Duration,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            metrics_interval: Duration::from_millis(500),
        }
    }
}

/// Shared proxy runtime state.
pub struct ProxyState {
    pub router: Arc<Router>,
    pub client: HttpClient,
    pub config: ProxyConfig,
}

impl ProxyState {
    pub fn new(router: Arc<Router>, config: ProxyConfig) -> Arc<Self> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(config.connect_timeout));
        let client: HttpClient = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(90))
            .build(connector);
        Arc::new(Self {
            router,
            client,
            config,
        })
    }

    /// Perform an immediate parallel poll of all backends (`/metrics` + `/v1/models`).
    pub async fn poll_all_once(&self, fetch_models: bool) {
        let timeout = self.config.connect_timeout.min(Duration::from_secs(3));
        let threshold = self.router.config().unhealthy_threshold;
        let mut handles = Vec::with_capacity(self.router.backends().len());
        for backend in self.router.backends() {
            let client = self.client.clone();
            let backend = Arc::clone(backend);
            handles.push(tokio::spawn(async move {
                poll_backend_once(&client, &backend, fetch_models, threshold, timeout).await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }
}

/// Zero-copy streaming body wrapper that releases `inflight_prefill_tokens` on the
/// very first non-empty upstream frame (TTFT) and releases the RAII slot guard on EOF or drop.
pub struct TrackedBody {
    inner: Incoming,
    lease: Option<RequestLease>,
}

impl Body for TrackedBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref()
                    && !data.is_empty()
                    && let Some(lease) = self.lease.as_ref()
                {
                    lease.mark_first_byte();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.lease = None;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                if let Some(lease) = self.lease.take() {
                    lease.mark_completed();
                    // Dropping `lease` here immediately frees `inflight_requests`.
                }
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Static-dispatch response body supporting both zero-copy upstream streams and local JSON/text.
pub enum ProxyBody {
    Full(Option<Bytes>),
    Stream(TrackedBody),
}

impl ProxyBody {
    fn from_bytes(bytes: Bytes) -> Self {
        if bytes.is_empty() {
            Self::Full(None)
        } else {
            Self::Full(Some(bytes))
        }
    }

    fn from_string(s: String) -> Self {
        Self::from_bytes(Bytes::from(s))
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut *self {
            ProxyBody::Full(opt) => match opt.take() {
                Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
                None => Poll::Ready(None),
            },
            ProxyBody::Stream(tracked) => Pin::new(tracked).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            ProxyBody::Full(opt) => opt.is_none(),
            ProxyBody::Stream(tracked) => tracked.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            ProxyBody::Full(Some(b)) => SizeHint::with_exact(b.len() as u64),
            ProxyBody::Full(None) => SizeHint::with_exact(0),
            ProxyBody::Stream(tracked) => tracked.size_hint(),
        }
    }
}

/// Run the `iris` HTTP/1.1 + SSE server until `shutdown` resolves.
pub async fn serve(
    listener: TcpListener,
    state: Arc<ProxyState>,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let scrapers = spawn_scrapers(
        state.client.clone(),
        state.router.backends().to_vec(),
        state.config.metrics_interval,
        state.router.config().unhealthy_threshold,
    );

    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                let (stream, _peer) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(stream);
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, std::convert::Infallible>(handle_request(state, req).await) }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }
    }

    for handle in scrapers {
        handle.abort();
    }
    Ok(())
}

async fn handle_request(state: Arc<ProxyState>, req: Request<Incoming>) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();

    match (&method, path.as_str()) {
        (&Method::GET, "/health") | (&Method::GET, "/healthz") => {
            let healthy = state.router.healthy_count();
            let total = state.router.backends().len();
            let status = if healthy > 0 {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            json_response(
                status,
                serde_json::json!({
                    "status": if healthy > 0 { "ok" } else { "unhealthy" },
                    "healthy_backends": healthy,
                    "total_backends": total,
                }),
            )
        }
        (&Method::GET, "/status") | (&Method::GET, "/proxy/status") => {
            json_response(StatusCode::OK, state.router.status_json())
        }
        (&Method::GET, "/metrics") => handle_metrics(state, &req).await,
        (&Method::GET, "/v1/models") => handle_models(state).await,
        (&Method::POST, "/v1/chat/completions")
        | (&Method::POST, "/v1/completions")
        | (&Method::POST, "/v1/responses") => handle_routed_proxy(state, req, true).await,
        _ if path.starts_with("/v1/") => handle_routed_proxy(state, req, false).await,
        _ => json_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            &format!("Unknown endpoint: {method} {path}"),
        ),
    }
}

fn select_metrics_backends(state: &ProxyState) -> Vec<Arc<crate::router::BackendNode>> {
    let healthy: Vec<Arc<crate::router::BackendNode>> = state
        .router
        .backends()
        .iter()
        .filter(|b| b.telemetry.health() == HealthState::Healthy)
        .cloned()
        .collect();
    if !healthy.is_empty() {
        return healthy;
    }
    state
        .router
        .backends()
        .iter()
        .filter(|b| b.telemetry.health() == HealthState::Sleeping)
        .cloned()
        .collect()
}

async fn handle_metrics(state: Arc<ProxyState>, req: &Request<Incoming>) -> Response<ProxyBody> {
    let query_json = req
        .uri()
        .query()
        .is_some_and(|q| q.split('&').any(|p| p == "format=json"));
    let accept_json = req.headers().get_all(ACCEPT).iter().any(|v| {
        v.to_str()
            .ok()
            .is_some_and(|s| s.to_ascii_lowercase().contains("application/json"))
    });
    let want_json = query_json || accept_json;

    let chosen = select_metrics_backends(&state);
    let timeout = Duration::from_secs(2);

    if want_json {
        let mut handles = Vec::with_capacity(chosen.len());
        for backend in chosen {
            let client = state.client.clone();
            let url = format!("{}/metrics?format=json", backend.url);
            handles.push(tokio::spawn(async move {
                fetch_backend_text(&client, &url, "application/json", timeout).await
            }));
        }

        let mut payloads = Vec::with_capacity(handles.len());
        for h in handles {
            if let Ok(Some(text)) = h.await
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(&text)
                && val.is_object()
            {
                payloads.push(val);
            }
        }

        if payloads.is_empty() {
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "No healthy backends returned valid JSON metrics",
            );
        }

        return json_response(StatusCode::OK, aggregate_json_metrics(&payloads));
    }

    let mut handles = Vec::with_capacity(chosen.len());
    for backend in chosen {
        let client = state.client.clone();
        let url = format!("{}/metrics", backend.url);
        handles.push(tokio::spawn(async move {
            let live = fetch_backend_text(
                &client,
                &url,
                "text/plain; version=0.0.4, */*;q=0.1",
                timeout,
            )
            .await
            .filter(|t| !t.trim().is_empty());
            let body = live.or_else(|| backend.telemetry.raw_prometheus());
            body.map(|text| (backend.id.clone(), text))
        }));
    }

    let mut owned_samples: Vec<(String, String)> = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(Some(pair)) = h.await {
            owned_samples.push(pair);
        }
    }

    let sample_refs: Vec<(&str, &str)> = owned_samples
        .iter()
        .map(|(id, text)| (id.as_str(), text.as_str()))
        .collect();
    let mut body = aggregate_prometheus_metrics(&sample_refs);
    body.push_str(&state.router.render_prometheus_metrics());

    Response::builder()
        .status(StatusCode::OK)
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )
        .body(ProxyBody::from_string(body))
        .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR))
}

async fn handle_models(state: Arc<ProxyState>) -> Response<ProxyBody> {
    // If no backend has cached `/v1/models` yet, trigger a fresh poll first.
    let any_cached = state
        .router
        .backends()
        .iter()
        .any(|b| b.telemetry.models_cache().raw_payload.is_some());
    if !any_cached {
        state.poll_all_once(true).await;
    }

    let mut chosen: Vec<&Arc<crate::router::BackendNode>> = state
        .router
        .backends()
        .iter()
        .filter(|b| b.telemetry.health() == HealthState::Healthy)
        .collect();
    if chosen.is_empty() {
        chosen = state
            .router
            .backends()
            .iter()
            .filter(|b| b.telemetry.health() == HealthState::Sleeping)
            .collect();
    }

    let mut order: Vec<String> = Vec::new();
    let mut merged: HashMap<String, serde_json::Value> = HashMap::new();
    let mut backends_by_model: HashMap<String, Vec<String>> = HashMap::new();

    for backend in &chosen {
        let cache = backend.telemetry.models_cache();
        let Some(payload) = cache.raw_payload else {
            continue;
        };
        let Some(items) = payload.get("data").and_then(|d| d.as_array()) else {
            continue;
        };
        for item in items {
            let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            let id_str = id.to_owned();
            if let Some(existing) = merged.get_mut(&id_str) {
                backends_by_model
                    .entry(id_str.clone())
                    .or_default()
                    .push(backend.id.clone());
                // Sum `flare.max_concurrency` across replicas serving the same model.
                let add_conc = item
                    .get("flare")
                    .and_then(|f| f.get("max_concurrency"))
                    .and_then(|v| v.as_u64());
                if let (Some(add_c), Some(existing_flare)) = (
                    add_conc,
                    existing.get_mut("flare").and_then(|f| f.as_object_mut()),
                ) && let Some(cur_c) = existing_flare
                    .get("max_concurrency")
                    .and_then(|v| v.as_u64())
                {
                    existing_flare.insert(
                        "max_concurrency".to_owned(),
                        serde_json::Value::from(cur_c.saturating_add(add_c)),
                    );
                }
            } else {
                order.push(id_str.clone());
                merged.insert(id_str.clone(), item.clone());
                backends_by_model.insert(id_str, vec![backend.id.clone()]);
            }
        }
    }

    if order.is_empty() {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "No healthy backends available with /v1/models",
        );
    }

    let aliases = &state.router.config().aliases;
    let mut data = Vec::with_capacity(order.len() + aliases.len());
    for id in order {
        if let Some(mut entry) = merged.remove(&id) {
            if let Some(flare_obj) = entry.get_mut("flare").and_then(|f| f.as_object_mut())
                && let Some(b_list) = backends_by_model.remove(&id)
            {
                flare_obj.insert("backends".to_owned(), serde_json::json!(b_list));
            }
            data.push(entry);
        }
    }

    for alias in aliases {
        let mut base_entry: Option<serde_json::Value> = None;
        let mut matched_backends: Vec<String> = Vec::new();
        let mut total_max_conc: u64 = 0;
        let mut has_max_conc = false;

        for backend in &chosen {
            let cache = backend.telemetry.models_cache();
            let Some(payload) = cache.raw_payload else {
                continue;
            };
            let Some(items) = payload.get("data").and_then(|d| d.as_array()) else {
                continue;
            };
            let matched_item = if alias.is_wildcard() {
                items
                    .iter()
                    .find(|item| item.get("id").and_then(|v| v.as_str()).is_some())
            } else {
                alias.target_models.iter().find_map(|target| {
                    items
                        .iter()
                        .find(|item| item.get("id").and_then(|v| v.as_str()) == Some(target))
                })
            };
            if let Some(item) = matched_item {
                if base_entry.is_none() {
                    base_entry = Some(item.clone());
                }
                matched_backends.push(backend.id.clone());
                if let Some(mc) = item
                    .get("flare")
                    .and_then(|f| f.get("max_concurrency"))
                    .and_then(|v| v.as_u64())
                {
                    total_max_conc = total_max_conc.saturating_add(mc);
                    has_max_conc = true;
                }
            }
        }

        if let Some(mut aliased) = base_entry {
            if let Some(obj) = aliased.as_object_mut() {
                obj.insert(
                    "id".to_owned(),
                    serde_json::Value::String(alias.alias.clone()),
                );
                let alias_of = if alias.is_wildcard() {
                    serde_json::Value::String("*".to_owned())
                } else if alias.target_models.len() == 1 {
                    serde_json::Value::String(alias.target_model.clone())
                } else {
                    serde_json::json!(alias.target_models)
                };
                obj.insert("alias_of".to_owned(), alias_of);
                if !alias.core_parameters.is_empty() {
                    obj.insert(
                        "default_core_parameters".to_owned(),
                        serde_json::Value::Object(alias.core_parameters.clone()),
                    );
                }
                if let Some(flare_obj) = obj.get_mut("flare").and_then(|f| f.as_object_mut()) {
                    if has_max_conc {
                        flare_obj.insert(
                            "max_concurrency".to_owned(),
                            serde_json::Value::from(total_max_conc),
                        );
                    }
                    flare_obj.insert("backends".to_owned(), serde_json::json!(matched_backends));
                }
            }
            data.push(aliased);
        }
    }

    json_response(
        StatusCode::OK,
        serde_json::json!({
            "object": "list",
            "data": data,
        }),
    )
}

async fn handle_routed_proxy(
    state: Arc<ProxyState>,
    req: Request<Incoming>,
    extract_prefix: bool,
) -> Response<ProxyBody> {
    let (parts, incoming_body) = req.into_parts();
    let max_bytes = state.config.max_body_bytes;

    let raw_body_bytes = match Limited::new(incoming_body, max_bytes).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                &format!("Request body exceeds max_body_bytes ({max_bytes} bytes)"),
            );
        }
    };

    let (body_bytes, base_body_rewritten, deferred_alias) =
        if parts.method == Method::POST && !raw_body_bytes.is_empty() {
            match prepare_alias_request(&raw_body_bytes, &state.router.config().aliases) {
                Some(prepared) => (
                    prepared.body,
                    true,
                    prepared.deferred_json.map(|json| (prepared.alias, json)),
                ),
                None => (raw_body_bytes, false, None),
            }
        } else {
            (raw_body_bytes, false, None)
        };

    let analysis: Option<PrefixAnalysis> = if extract_prefix && !body_bytes.is_empty() {
        Some(extract_request_prefix(&body_bytes))
    } else if !body_bytes.is_empty() && parts.method == Method::POST {
        // Lightweight model extraction for pass-through POST `/v1/*` routes.
        let a = extract_request_prefix(&body_bytes);
        a.model.map(|model| PrefixAnalysis {
            model: Some(model),
            ..Default::default()
        })
    } else {
        None
    };

    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let dynamic_hop = collect_connection_headers(&parts.headers);
    let max_attempts = state.router.backends().len();
    let mut exclude_mask = 0u64;

    for _ in 0..max_attempts {
        let Some(lease) = state.router.acquire(analysis.clone(), exclude_mask) else {
            break;
        };
        exclude_mask |= 1u64 << lease.backend_idx();

        let (attempt_body, body_rewritten) = if let Some((alias, ref base_json)) = deferred_alias {
            let model_ids = lease.backend().telemetry.models_cache().model_ids;
            let resolved = alias.resolve_backend_model(&model_ids).or_else(|| {
                if alias.is_wildcard() {
                    None
                } else {
                    Some(alias.target_model.clone())
                }
            });
            match resolved
                .as_deref()
                .and_then(|target| rewrite_json_model(base_json, target))
            {
                Some(rewritten) => (rewritten, true),
                None => (body_bytes.clone(), base_body_rewritten),
            }
        } else {
            (body_bytes.clone(), base_body_rewritten)
        };

        let upstream_url = format!("{}{}", lease.backend().url, path_and_query);
        let mut up_builder = Request::builder()
            .method(parts.method.clone())
            .uri(&upstream_url);

        if let Some(hdrs) = up_builder.headers_mut() {
            for (k, v) in &parts.headers {
                if is_stripped_request_header(k, &dynamic_hop) {
                    continue;
                }
                if body_rewritten && *k == CONTENT_LENGTH {
                    continue;
                }
                hdrs.append(k.clone(), v.clone());
            }
            if body_rewritten {
                hdrs.insert(CONTENT_LENGTH, HeaderValue::from(attempt_body.len()));
            }
        }

        let up_req = match up_builder.body(Full::new(attempt_body)) {
            Ok(r) => r,
            Err(err) => {
                lease.mark_completed();
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    &format!("Invalid upstream request: {err}"),
                );
            }
        };

        // Note: connect timeout is enforced on HttpConnector; no read timeout on response
        // streaming so long prefills or reasoning generations never get cut off prematurely.
        match state.client.request(up_req).await {
            Ok(up_resp) => {
                let backend_id = lease.backend().id.clone();
                let reason_str = lease.reason().as_str();
                let (up_parts, up_body) = up_resp.into_parts();
                let resp_dynamic_hop = collect_connection_headers(&up_parts.headers);

                let mut resp_builder = Response::builder().status(up_parts.status);
                if let Some(hdrs) = resp_builder.headers_mut() {
                    for (k, v) in &up_parts.headers {
                        if is_stripped_response_header(k, &resp_dynamic_hop) {
                            continue;
                        }
                        hdrs.append(k.clone(), v.clone());
                    }
                    if let Ok(hv) = HeaderValue::from_str(&backend_id) {
                        hdrs.insert(HeaderName::from_static(HEADER_ROUTER_BACKEND), hv);
                    }
                    hdrs.insert(
                        HeaderName::from_static(HEADER_ROUTER_REASON),
                        HeaderValue::from_static(reason_str),
                    );
                }

                // For HEAD / 204 / 304 responses without body bytes, mark first byte now.
                if parts.method == Method::HEAD
                    || up_parts.status == StatusCode::NO_CONTENT
                    || up_parts.status == StatusCode::NOT_MODIFIED
                {
                    lease.mark_first_byte();
                }

                let tracked = TrackedBody {
                    inner: up_body,
                    lease: Some(lease),
                };
                return resp_builder
                    .body(ProxyBody::Stream(tracked))
                    .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR));
            }
            Err(_) => {
                // Connection / send failure before response headers: mark backend unhealthy
                // immediately and fail over cleanly to another healthy replica.
                lease
                    .backend()
                    .errors_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                lease.backend().telemetry.mark_unhealthy_now();
                lease.mark_completed();
                drop(lease);
                continue;
            }
        }
    }

    json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "server_error",
        "No healthy backends available",
    )
}

fn collect_connection_headers(headers: &http::HeaderMap) -> HashSet<String> {
    let mut out = HashSet::new();
    for val in headers.get_all(CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',') {
                let t = token.trim().to_ascii_lowercase();
                if !t.is_empty() {
                    out.insert(t);
                }
            }
        }
    }
    out
}

fn is_hop_by_hop(name_lower: &str, dynamic_hop: &HashSet<String>) -> bool {
    HOP_BY_HOP_HEADERS.contains(&name_lower) || dynamic_hop.contains(name_lower)
}

fn is_stripped_request_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    if *name == HOST {
        return true;
    }
    is_hop_by_hop(name.as_str(), dynamic_hop)
}

fn is_stripped_response_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    is_hop_by_hop(name.as_str(), dynamic_hop)
}

fn json_response(status: StatusCode, payload: serde_json::Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .body(ProxyBody::from_bytes(Bytes::from(body)))
        .unwrap_or_else(|_| empty_error(StatusCode::INTERNAL_SERVER_ERROR))
}

fn json_error(status: StatusCode, err_type: &str, message: &str) -> Response<ProxyBody> {
    json_response(
        status,
        serde_json::json!({
            "error": {
                "message": message,
                "type": err_type,
            }
        }),
    )
}

fn empty_error(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(ProxyBody::Full(None))
        .expect("static response builder")
}
