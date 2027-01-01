use std::collections::HashSet;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue, WWW_AUTHENTICATE};
use http::{Method, Request, Response, StatusCode};
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

use iris::IrisBuilder;
use iris::proxy::{
    HEADER_REQUEST_ID, HEADER_ROUTER_BACKEND, HEADER_ROUTER_REASON, ProxyConfig, ProxyState, serve,
    serve_with_admin,
};
use iris::router::{Router, RouterConfig, RoutingPolicy, parse_backend_spec, parse_model_alias};

struct ChannelBody {
    rx: mpsc::Receiver<Bytes>,
}

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(bytes)) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

struct MockBackend {
    addr: SocketAddr,
    alive: Arc<AtomicBool>,
    requests_seen: Arc<AtomicUsize>,
    active_metric: Arc<AtomicU64>,
    track_live_active: Arc<AtomicBool>,
    chunk2_delay_ms: Arc<AtomicU64>,
    gate_first_chunk: Arc<Notify>,
    gate_second_chunk: Arc<Notify>,
    use_gates: Arc<AtomicBool>,
    last_chat_body: Arc<Mutex<Option<serde_json::Value>>>,
    last_request_id: Arc<Mutex<Option<String>>>,
    last_headers: Arc<Mutex<Vec<(String, String)>>>,
    uptime_metric: Arc<AtomicU64>,
    shutdown: Arc<Notify>,
}

impl MockBackend {
    async fn start(name: &str, max_concurrency: u64, active_metric: u64) -> Self {
        Self::start_with_model(name, "NemoChonk-Test", max_concurrency, active_metric).await
    }

    async fn start_with_model(
        name: &str,
        model_id: &str,
        max_concurrency: u64,
        active_metric: u64,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let alive = Arc::new(AtomicBool::new(true));
        let requests_seen = Arc::new(AtomicUsize::new(0));
        let active_metric = Arc::new(AtomicU64::new(active_metric));
        let track_live_active = Arc::new(AtomicBool::new(false));
        let chunk2_delay_ms = Arc::new(AtomicU64::new(0));
        let gate_first_chunk = Arc::new(Notify::new());
        let gate_second_chunk = Arc::new(Notify::new());
        let use_gates = Arc::new(AtomicBool::new(false));
        let last_chat_body = Arc::new(Mutex::new(None));
        let last_request_id = Arc::new(Mutex::new(None));
        let last_headers = Arc::new(Mutex::new(Vec::new()));
        let response_seq = Arc::new(AtomicU64::new(0));
        let uptime_metric = Arc::new(AtomicU64::new(1200));
        let shutdown = Arc::new(Notify::new());

        let name = name.to_owned();
        let model_id = model_id.to_owned();
        let alive_c = Arc::clone(&alive);
        let reqs_c = Arc::clone(&requests_seen);
        let active_c = Arc::clone(&active_metric);
        let track_c = Arc::clone(&track_live_active);
        let delay_c = Arc::clone(&chunk2_delay_ms);
        let g1_c = Arc::clone(&gate_first_chunk);
        let g2_c = Arc::clone(&gate_second_chunk);
        let ug_c = Arc::clone(&use_gates);
        let last_body_c = Arc::clone(&last_chat_body);
        let last_req_id_c = Arc::clone(&last_request_id);
        let last_headers_c = Arc::clone(&last_headers);
        let response_seq_c = Arc::clone(&response_seq);
        let uptime_c = Arc::clone(&uptime_metric);
        let shut_c = Arc::clone(&shutdown);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shut_c.notified() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        if !alive_c.load(Ordering::Acquire) {
                            drop(stream);
                            continue;
                        }
                        let io = TokioIo::new(stream);
                        let name = name.clone();
                        let model_id = model_id.clone();
                        let alive = Arc::clone(&alive_c);
                        let reqs = Arc::clone(&reqs_c);
                        let active = Arc::clone(&active_c);
                        let track = Arc::clone(&track_c);
                        let delay = Arc::clone(&delay_c);
                        let g1 = Arc::clone(&g1_c);
                        let g2 = Arc::clone(&g2_c);
                        let ug = Arc::clone(&ug_c);
                        let last_body = Arc::clone(&last_body_c);
                        let last_req_id = Arc::clone(&last_req_id_c);
                        let last_headers = Arc::clone(&last_headers_c);
                        let response_seq = Arc::clone(&response_seq_c);
                        let uptime = Arc::clone(&uptime_c);
                        let shut = Arc::clone(&shut_c);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let name = name.clone();
                                let model_id = model_id.clone();
                                let alive = Arc::clone(&alive);
                                let reqs = Arc::clone(&reqs);
                                let active = Arc::clone(&active);
                                let track = Arc::clone(&track);
                                let delay = Arc::clone(&delay);
                                let g1 = Arc::clone(&g1);
                                let g2 = Arc::clone(&g2);
                                let ug = Arc::clone(&ug);
                                let last_body = Arc::clone(&last_body);
                                let last_req_id = Arc::clone(&last_req_id);
                                let last_headers = Arc::clone(&last_headers);
                                let response_seq = Arc::clone(&response_seq);
                                let uptime = Arc::clone(&uptime);
                                async move {
                                    if !alive.load(Ordering::Acquire) {
                                        return Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::SERVICE_UNAVAILABLE)
                                                .body(ChannelBody { rx: mpsc::channel(1).1 })
                                                .unwrap(),
                                        );
                                    }
                                    let method = req.method().clone();
                                    let path = req.uri().path().to_owned();
                                    let query = req.uri().query().unwrap_or("").to_owned();
                                    if path.starts_with("/v1/")
                                        && let Ok(mut guard) = last_headers.lock()
                                    {
                                        *guard = req
                                            .headers()
                                            .iter()
                                            .filter_map(|(k, v)| {
                                                v.to_str()
                                                    .ok()
                                                    .map(|s| (k.as_str().to_owned(), s.to_owned()))
                                            })
                                            .collect();
                                    }
                                    if let Some(rid) = req
                                        .headers()
                                        .get(HEADER_REQUEST_ID)
                                        .and_then(|v| v.to_str().ok())
                                        && let Ok(mut guard) = last_req_id.lock()
                                    {
                                        *guard = Some(rid.to_owned());
                                    }
                                    let accept_json = req
                                        .headers()
                                        .get_all(ACCEPT)
                                        .iter()
                                        .any(|v| {
                                            v.to_str()
                                                .ok()
                                                .is_some_and(|s| s.to_ascii_lowercase().contains("application/json"))
                                        });
                                    let body_bytes = req
                                        .into_body()
                                        .collect()
                                        .await
                                        .map(|c| c.to_bytes())
                                        .unwrap_or_default();

                                    let (tx, rx) = mpsc::channel::<Bytes>(8);
                                    match path.as_str() {
                                        "/metrics" => {
                                            let want_json = query.split('&').any(|p| p == "format=json") || accept_json;
                                            if want_json {
                                                let body = serde_json::json!({
                                                    "prefill_tokens": 50000,
                                                    "generated_tokens": 12000,
                                                    "accepted_drafts": 4500,
                                                    "draft_rounds": 3000,
                                                    "total_pages": 10000,
                                                    "free_pages": 5000,
                                                    "request_kv_pages": 1000,
                                                    "reserved_kv_pages": 200,
                                                    "page_tokens": 128,
                                                    "learned_drafter": true,
                                                    "decode_weight_bytes": 0,
                                                    "input_decoded_source_capacity": 49561600,
                                                    "input_cache_staging_limit": 0,
                                                    "first_response": {
                                                        "median_seconds": 0.2,
                                                        "samples": 10,
                                                        "window_seconds": 60,
                                                        "capacity": 4096,
                                                        "truncated": false
                                                    },
                                                    "sleep": {
                                                        "is_sleeping": false,
                                                        "level": null
                                                    }
                                                });
                                                let _ = tx.send(Bytes::from(serde_json::to_vec(&body).unwrap())).await;
                                                return Ok(Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap());
                                            }
                                            let active_val = active.load(Ordering::Acquire);
                                            let uptime_val = uptime.load(Ordering::Acquire);
                                            let body = format!(
                                                "# HELP flare_active_requests Active requests.\n\
                                                 # TYPE flare_active_requests gauge\n\
                                                 flare_active_requests {active_val}\n\
                                                 # TYPE flare_uptime_seconds gauge\n\
                                                 flare_uptime_seconds {uptime_val}\n\
                                                 # TYPE flare_pending_requests gauge\n\
                                                 flare_pending_requests 0\n\
                                                 # TYPE flare_parked_requests gauge\n\
                                                 flare_parked_requests 0\n\
                                                 # TYPE flare_swapped_requests gauge\n\
                                                 flare_swapped_requests 0\n\
                                                 # TYPE flare_free_request_slots gauge\n\
                                                 flare_free_request_slots {max_concurrency}\n\
                                                 # TYPE flare_http_inflight_requests gauge\n\
                                                 flare_http_inflight_requests {active_val}\n\
                                                 # TYPE flare_http_request_capacity gauge\n\
                                                 flare_http_request_capacity 160\n\
                                                 # TYPE flare_request_kv_pages gauge\n\
                                                 flare_request_kv_pages 1000\n\
                                                 # TYPE flare_reserved_kv_pages gauge\n\
                                                 flare_reserved_kv_pages 200\n\
                                                 # TYPE flare_total_kv_pages gauge\n\
                                                 flare_total_kv_pages 10000\n\
                                                 # TYPE flare_free_kv_pages gauge\n\
                                                 flare_free_kv_pages 5000\n\
                                                 # TYPE flare_kv_cache_usage_ratio gauge\n\
                                                 flare_kv_cache_usage_ratio 0.12\n\
                                                 # TYPE flare_free_kv_tokens gauge\n\
                                                 flare_free_kv_tokens 500000\n\
                                                 # TYPE flare_total_kv_tokens gauge\n\
                                                 flare_total_kv_tokens 1000000\n\
                                                 # TYPE flare_cached_kv_tokens gauge\n\
                                                 flare_cached_kv_tokens 250000\n\
                                                 # TYPE flare_kv_page_tokens gauge\n\
                                                 flare_kv_page_tokens 128\n\
                                                 # TYPE flare_sleeping gauge\n\
                                                 flare_sleeping 0\n\
                                                 # TYPE flare_preemptions_total counter\n\
                                                 flare_preemptions_total 0\n\
                                                 # TYPE flare_generated_tokens_total counter\n\
                                                 flare_generated_tokens_total 12000\n\
                                                 # TYPE flare_generated_tokens_last_minute gauge\n\
                                                 flare_generated_tokens_last_minute 1200\n\
                                                 # TYPE flare_accepted_draft_tokens_total counter\n\
                                                 flare_accepted_draft_tokens_total 4500\n\
                                                 # TYPE flare_speculative_draft_tokens gauge\n\
                                                 flare_speculative_draft_tokens 5\n\
                                                 # TYPE flare_cache_hits_total counter\n\
                                                 flare_cache_hits_total 40\n\
                                                 # TYPE flare_cache_lookups_total counter\n\
                                                 flare_cache_lookups_total 50\n\
                                                 # TYPE flare_cache_reused_tokens_total counter\n\
                                                 flare_cache_reused_tokens_total 80000\n"
                                            );
                                            let _ = tx.send(Bytes::from(body)).await;
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("text/plain"))
                                                .body(ChannelBody { rx })
                                                .unwrap())
                                        }
                                        "/v1/models" => {
                                            let body = serde_json::json!({
                                                "object": "list",
                                                "data": [{
                                                    "id": model_id,
                                                    "object": "model",
                                                    "flare": {
                                                        "max_concurrency": max_concurrency,
                                                        "prefill_chunk_size": 8192
                                                    }
                                                }]
                                            });
                                            let _ = tx.send(Bytes::from(serde_json::to_vec(&body).unwrap())).await;
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                .body(ChannelBody { rx })
                                                .unwrap())
                                        }
                                        "/v1/chat/completions" | "/v1/completions" => {
                                            if let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&body_bytes)
                                                && let Ok(mut guard) = last_body.lock()
                                            {
                                                *guard = Some(parsed);
                                            }
                                            reqs.fetch_add(1, Ordering::AcqRel);
                                            let gated = ug.load(Ordering::Acquire);
                                            let track_live = track.load(Ordering::Acquire);
                                            let d_ms = delay.load(Ordering::Acquire);
                                            if track_live {
                                                active.fetch_add(1, Ordering::AcqRel);
                                            }
                                            let backend_label = name.clone();
                                            let active_task = Arc::clone(&active);
                                            tokio::spawn(async move {
                                                if gated {
                                                    g1.notified().await;
                                                }
                                                let chunk1 = format!(
                                                    "data: {{\"backend\":\"{backend_label}\",\"delta\":\"tok1\"}}\n\n"
                                                );
                                                if tx.send(Bytes::from(chunk1)).await.is_err() {
                                                    if track_live {
                                                        active_task.fetch_sub(1, Ordering::AcqRel);
                                                    }
                                                    return;
                                                }
                                                if gated {
                                                    g2.notified().await;
                                                }
                                                if d_ms > 0 {
                                                    tokio::time::sleep(Duration::from_millis(d_ms)).await;
                                                }
                                                let chunk2 = "data: [DONE]\n\n";
                                                let _ = tx.send(Bytes::from_static(chunk2.as_bytes())).await;
                                                if track_live {
                                                    active_task.fetch_sub(1, Ordering::AcqRel);
                                                }
                                            });
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"))
                                                .header(HEADER_REQUEST_ID, HeaderValue::from_static("upstream-spoofed"))
                                                .body(ChannelBody { rx })
                                                .unwrap())
                                        }
                                        "/v1/responses" => {
                                            let parsed = serde_json::from_slice::<serde_json::Value>(&body_bytes).ok();
                                            if let Some(ref val) = parsed
                                                && let Ok(mut guard) = last_body.lock()
                                            {
                                                *guard = Some(val.clone());
                                            }
                                            reqs.fetch_add(1, Ordering::AcqRel);
                                            let seq = response_seq.fetch_add(1, Ordering::AcqRel) + 1;
                                            let resp_id = format!("resp_{name}_{seq}");
                                            let stream = parsed
                                                .as_ref()
                                                .and_then(|v| v.get("stream"))
                                                .and_then(|v| v.as_bool())
                                                .unwrap_or(false);
                                            let test_mode = parsed
                                                .as_ref()
                                                .and_then(|v| v.get("metadata"))
                                                .and_then(|m| m.get("test_mode"))
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("");
                                            if test_mode == "error_500" {
                                                let body = format!(
                                                    "{{\"id\":\"resp_err_{seq}\",\"error\":\"boom\"}}"
                                                );
                                                let _ = tx.send(Bytes::from(body)).await;
                                                return Ok(Response::builder()
                                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap());
                                            }
                                            if test_mode == "gzip_body" {
                                                let body = format!(
                                                    "{{\"id\":\"resp_gzip_{seq}\",\"object\":\"response\"}}"
                                                );
                                                let _ = tx.send(Bytes::from(body)).await;
                                                return Ok(Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .header("content-encoding", HeaderValue::from_static("identity"))
                                                    .header("content-encoding", HeaderValue::from_static("gzip"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap());
                                            }
                                            if test_mode == "oversize_sse" {
                                                // >18 KiB `response.created` SSE line split across 4 KiB chunks,
                                                // with 3-byte UTF-8 `—` chars straddling byte 16,384!
                                                let pad = "é—".repeat(4500);
                                                let ev_full = format!(
                                                    "event: response.created\ndata: {{\"type\":\"response.created\",\"sequence_number\":0,\"response\":{{\"id\":\"{resp_id}\",\"object\":\"response\",\"instructions\":\"{pad}\"}}}}\n\ndata: [DONE]\n\n"
                                                );
                                                let raw_bytes = ev_full.into_bytes();
                                                tokio::spawn(async move {
                                                    for chunk in raw_bytes.chunks(4096) {
                                                        let _ = tx.send(Bytes::copy_from_slice(chunk)).await;
                                                        tokio::time::sleep(Duration::from_millis(2)).await;
                                                    }
                                                });
                                                return Ok(Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("text/event-stream; charset=utf-8"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap());
                                            }
                                            if stream {
                                                let ev_full = format!(
                                                    "event: response.created\ndata: {{\"type\":\"response.created\",\"sequence_number\":0,\"response\":{{\"id\":\"{resp_id}\",\"object\":\"response\"}}}}\n\ndata: {{\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}}\n\ndata: [DONE]\n\n"
                                                );
                                                // Split right in the middle of the JSON response ID to test chunk-boundary SSE sniffing!
                                                let split_at = ev_full.find(&resp_id).unwrap_or(20) + 6;
                                                let part1 = ev_full.as_bytes()[..split_at].to_vec();
                                                let part2 = ev_full.as_bytes()[split_at..].to_vec();
                                                tokio::spawn(async move {
                                                    let _ = tx.send(Bytes::from(part1)).await;
                                                    tokio::time::sleep(Duration::from_millis(5)).await;
                                                    let _ = tx.send(Bytes::from(part2)).await;
                                                });
                                                Ok(Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("text/event-stream; charset=utf-8"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap())
                                            } else {
                                                // Place a nested `output[0].id` BEFORE the top-level `"id"` to verify
                                                // the depth-aware JSON sniffer never captures a nested item ID!
                                                let body = format!(
                                                    "{{\"object\":\"response\",\"output\":[{{\"id\":\"msg_nested_{seq}\",\"text\":\"{{not a brace}}\"}}],\"id\":\"{resp_id}\",\"backend\":\"{name}\"}}"
                                                );
                                                let split_at = body.find(&resp_id).unwrap_or(10) + 5;
                                                let part1 = body.as_bytes()[..split_at].to_vec();
                                                let part2 = body.as_bytes()[split_at..].to_vec();
                                                tokio::spawn(async move {
                                                    let _ = tx.send(Bytes::from(part1)).await;
                                                    tokio::time::sleep(Duration::from_millis(5)).await;
                                                    let _ = tx.send(Bytes::from(part2)).await;
                                                });
                                                Ok(Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .body(ChannelBody { rx })
                                                    .unwrap())
                                            }
                                        }
                                        p if p.starts_with("/v1/responses/") => {
                                            reqs.fetch_add(1, Ordering::AcqRel);
                                            if p.contains("missing_404") {
                                                let _ = tx
                                                    .send(Bytes::from_static(
                                                        b"{\"error\":\"not found\"}",
                                                    ))
                                                    .await;
                                                return Ok(Response::builder()
                                                    .status(StatusCode::NOT_FOUND)
                                                    .header(
                                                        CONTENT_TYPE,
                                                        HeaderValue::from_static("application/json"),
                                                    )
                                                    .body(ChannelBody { rx })
                                                    .unwrap());
                                            }
                                            let body = serde_json::json!({
                                                "backend": name,
                                                "method": method.as_str(),
                                                "path": p,
                                                "deleted": method == Method::DELETE,
                                            });
                                            let _ = tx.send(Bytes::from(serde_json::to_vec(&body).unwrap())).await;
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                .body(ChannelBody { rx })
                                                .unwrap())
                                        }
                                        "/v1/tokenize" => {
                                            let _ = tx.send(Bytes::from(format!("{{\"tokens\":[1,2,3],\"backend\":\"{name}\"}}"))).await;
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                .body(ChannelBody { rx })
                                                .unwrap())
                                        }
                                        _ => Ok(Response::builder()
                                            .status(StatusCode::NOT_FOUND)
                                            .body(ChannelBody { rx })
                                            .unwrap()),
                                    }
                                }
                            });
                            tokio::select! {
                                _ = shut.notified() => {}
                                _ = http1::Builder::new().serve_connection(io, svc) => {}
                            }
                        });
                    }
                }
            }
        });

        Self {
            addr,
            alive,
            requests_seen,
            active_metric,
            track_live_active,
            chunk2_delay_ms,
            gate_first_chunk,
            gate_second_chunk,
            use_gates,
            last_chat_body,
            last_request_id,
            last_headers,
            uptime_metric,
            shutdown,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn stop(&self) {
        self.alive.store(false, Ordering::Release);
        self.shutdown.notify_waiters();
    }
}

fn test_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build_http()
}

async fn start_router(
    backends: Vec<(&str, String)>,
    router_cfg: RouterConfig,
    proxy_cfg: ProxyConfig,
) -> (SocketAddr, Arc<ProxyState>, Arc<Notify>) {
    let specs = backends
        .into_iter()
        .enumerate()
        .map(|(i, (name, url))| parse_backend_spec(&format!("{name}={url}"), i).unwrap())
        .collect();
    let router = Router::new(specs, router_cfg).unwrap();
    let state = ProxyState::new(router, proxy_cfg);
    state.poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(Notify::new());
    let shut_c = Arc::clone(&shutdown);
    let state_c = Arc::clone(&state);
    tokio::spawn(async move {
        let _ = serve(listener, state_c, shut_c.notified()).await;
    });
    (addr, state, shutdown)
}

#[tokio::test]
async fn integration_sse_ttft_soft_pd_models_status_metrics_and_passthrough() {
    let b0 = MockBackend::start("pair-a", 32, 0).await;
    let b1 = MockBackend::start("pair-b", 32, 0).await;

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: true,
            prefill_busy_threshold: 4096,
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(200),
            ..Default::default()
        },
    )
    .await;

    let client = test_client();

    // 1. `/health` returns 200 OK
    let health = client
        .get(format!("http://{addr}/health").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    // 2. `/v1/models` aggregates and sums `flare.max_concurrency: 32 + 32 = 64`
    let models_resp = client
        .get(format!("http://{addr}/v1/models").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: serde_json::Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(models_json["data"].as_array().unwrap().len(), 1);
    assert_eq!(models_json["data"][0]["id"], "NemoChonk-Test");
    assert_eq!(models_json["data"][0]["flare"]["max_concurrency"], 64);

    // 3. Warm a multi-turn session onto pair-a first so prefix-stickiness is active.
    let warm_sys = "You are a concise assistant for live Soft-PD tests. ".repeat(12);
    let turn1_body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "messages": [
            {"role": "system", "content": warm_sys},
            {"role": "user", "content": "Init session"}
        ]
    }))
    .unwrap();
    let t1_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn1_body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(t1_resp.status(), StatusCode::OK);
    assert_eq!(
        t1_resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    let _ = t1_resp.into_body().collect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    // 4. Zero-copy SSE streaming + RAII inflight_prefill_tokens release on FIRST byte (TTFT)
    //    + live Soft-PD steering off sticky pair-a and return after TTFT!
    // Force pair-b briefly sleeping so the huge 64K prefill lands deterministically on pair-a,
    // then mark pair-b healthy again while pair-a is mid-prefill.
    state.router.backends()[1]
        .telemetry
        .set_health(iris::metrics::HealthState::Sleeping);
    b0.use_gates.store(true, Ordering::Release);

    let huge_body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "prompt": "H".repeat(262_144)
    }))
    .unwrap();
    let req_huge = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/completions"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(huge_body)))
        .unwrap();

    let mut huge_resp = client.request(req_huge).await.unwrap();
    assert_eq!(huge_resp.status(), StatusCode::OK);
    assert_eq!(
        huge_resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    state.router.backends()[1]
        .telemetry
        .set_health(iris::metrics::HealthState::Healthy);

    // Before first SSE byte arrives: backend 0 has inflight=1 AND inflight_prefill_tokens >= 65536!
    assert_eq!(state.router.backends()[0].inflight_requests(), 1);
    assert!(state.router.backends()[0].inflight_prefill_tokens() >= 65_000);

    // While pair-a is mid-64K-prefill, send a short follow-up on the pair-a warm session ->
    // MUST steer off prefilling pair-a onto idle pair-b with reason=soft-pd!
    let turn2_body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "messages": [
            {"role": "system", "content": warm_sys},
            {"role": "user", "content": "Init session"},
            {"role": "assistant", "content": "Ready."},
            {"role": "user", "content": "Quick ping"}
        ]
    }))
    .unwrap();
    let req_short = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(turn2_body.clone())))
        .unwrap();
    let short_resp = client.request(req_short).await.unwrap();
    assert_eq!(short_resp.status(), StatusCode::OK);
    assert_eq!(
        short_resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-b"
    );
    assert_eq!(
        short_resp.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "soft-pd"
    );
    let _ = short_resp.into_body().collect().await.unwrap();

    // Release ONLY the first SSE chunk on pair-a (zero-copy streaming proof!):
    // Chunk 1 arrives immediately BEFORE chunk 2 is unblocked, AND releases prefill tokens!
    b0.gate_first_chunk.notify_one();
    let first_frame = tokio::time::timeout(Duration::from_secs(2), huge_resp.body_mut().frame())
        .await
        .expect("chunk 1 must stream immediately without buffering EOF")
        .unwrap()
        .unwrap();
    let first_bytes = first_frame.into_data().unwrap();
    assert!(std::str::from_utf8(&first_bytes).unwrap().contains("tok1"));

    // Prefill tokens are NOW 0 (released on TTFT!), while inflight_requests is still 1 (still decoding)!
    assert_eq!(state.router.backends()[0].inflight_prefill_tokens(), 0);
    assert_eq!(state.router.backends()[0].inflight_requests(), 1);

    // Release chunk 2 -> stream finishes -> inflight_requests drops to 0!
    b0.gate_second_chunk.notify_one();
    let _ = huge_resp.into_body().collect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(state.router.backends()[0].inflight_requests(), 0);

    // Now that pair-a is no longer prefilling, the warm session sticks with prefix-hit!
    b0.use_gates.store(false, Ordering::Release);
    let return_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn2_body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(return_resp.status(), StatusCode::OK);
    assert_eq!(
        return_resp.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "prefix-hit"
    );
    let _ = return_resp.into_body().collect().await.unwrap();

    // 4. `/v1/*` pass-through (`/v1/tokenize`)
    let tok_req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/tokenize"))
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from_static(b"{\"prompt\":\"hello\"}")))
        .unwrap();
    let tok_resp = client.request(tok_req).await.unwrap();
    assert_eq!(tok_resp.status(), StatusCode::OK);
    let tok_text = String::from_utf8(
        tok_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(tok_text.contains("\"tokens\":[1,2,3]"));

    // 5. `/status`, `/proxy/status`, `/metrics` (Prometheus + JSON) observability
    let status_resp = client
        .get(format!("http://{addr}/status").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let mut status_json: serde_json::Value =
        serde_json::from_slice(&status_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(status_json["status"], "ok");
    assert_eq!(status_json["total_soft_pd_steers"], 1);
    assert_eq!(
        status_json["backends"][0]["telemetry"]["total_kv_tokens"],
        1_000_000
    );

    let proxy_status_resp = client
        .get(format!("http://{addr}/proxy/status").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(proxy_status_resp.status(), StatusCode::OK);
    let mut proxy_status_json: serde_json::Value = serde_json::from_slice(
        &proxy_status_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    status_json.as_object_mut().unwrap().remove("uptime_s");
    proxy_status_json
        .as_object_mut()
        .unwrap()
        .remove("uptime_s");
    assert_eq!(proxy_status_json, status_json);

    let metrics_resp = client
        .get(format!("http://{addr}/metrics").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let metrics_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics_text.contains("flare_total_kv_tokens 2000000\n"));
    assert!(metrics_text.contains("flare_http_request_capacity 320\n"));
    assert!(metrics_text.contains("flare_generated_tokens_total 24000\n"));
    assert!(metrics_text.contains("flare_accepted_draft_tokens_total 9000\n"));
    assert!(metrics_text.contains("flare_kv_cache_usage_ratio 0.12\n"));
    assert!(metrics_text.contains("flare_proxy_healthy_backends 2\n"));
    assert!(metrics_text.contains("iris_uptime_seconds "));
    assert!(metrics_text.contains("iris_requests_total"));
    assert!(metrics_text.contains("iris_soft_pd_steers_total{backend=\"pair-b\"} 1"));
    assert!(metrics_text.contains("iris_backend_healthy{backend=\"pair-a\"} 1"));
    assert!(metrics_text.contains("iris_ttft_seconds_count"));

    // Assert zero duplicate `# TYPE` headers across the full concatenated Prometheus payload.
    let mut seen_types = HashSet::new();
    for line in metrics_text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let family = rest.split_whitespace().next().unwrap();
            assert!(
                seen_types.insert(family.to_owned()),
                "duplicate # TYPE header for {family}"
            );
        }
    }

    // 6. `GET /metrics?format=json` and `GET /metrics` with `Accept: application/json`
    for req_builder in [
        Request::builder()
            .method(Method::GET)
            .uri(format!("http://{addr}/metrics?format=json")),
        Request::builder()
            .method(Method::GET)
            .uri(format!("http://{addr}/metrics"))
            .header(ACCEPT, "application/json"),
    ] {
        let jresp = client
            .request(req_builder.body(Full::new(Bytes::new())).unwrap())
            .await
            .unwrap();
        assert_eq!(jresp.status(), StatusCode::OK);
        let jval: serde_json::Value =
            serde_json::from_slice(&jresp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(jval["total_pages"], 20000);
        assert_eq!(jval["generated_tokens"], 24000);
        assert_eq!(jval["accepted_drafts"], 9000);
        assert_eq!(jval["page_tokens"], 128);
        assert_eq!(jval["proxy_healthy_backends"], 2);
        assert_eq!(jval["sleep"]["is_sleeping"], false);
    }

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}

#[tokio::test]
async fn integration_model_aliases_advertise_rewrite_and_stick_prefix() {
    let b0 = MockBackend::start("pair-a", 32, 0).await;
    let b1 = MockBackend::start("pair-b", 32, 0).await;

    let (addr, _state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            aliases: vec![
                parse_model_alias("chonk=NemoChonk-Test?steering_scale=1.0,enable_thinking=true")
                    .unwrap(),
                parse_model_alias("ghost=Missing-Model").unwrap(),
            ],
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(0),
            ..Default::default()
        },
    )
    .await;

    let client = test_client();

    // 1. `/v1/models` advertises `chonk` (whose target exists) and omits `ghost` (target missing).
    let models_resp = client
        .get(format!("http://{addr}/v1/models").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: serde_json::Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let data = models_json["data"].as_array().unwrap();
    assert_eq!(data.len(), 2);
    assert_eq!(data[0]["id"], "NemoChonk-Test");
    assert_eq!(data[1]["id"], "chonk");
    assert_eq!(data[1]["alias_of"], "NemoChonk-Test");
    assert_eq!(data[1]["default_core_parameters"]["steering_scale"], 1.0);
    assert_eq!(data[1]["default_core_parameters"]["enable_thinking"], true);
    assert_eq!(data[1]["flare"]["max_concurrency"], 64);

    // 2. `/status` exposes configured aliases.
    let status_resp = client
        .get(format!("http://{addr}/status").parse().unwrap())
        .await
        .unwrap();
    let status_json: serde_json::Value =
        serde_json::from_slice(&status_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(status_json["aliases"].as_array().unwrap().len(), 2);
    assert_eq!(status_json["aliases"][0]["alias"], "chonk");
    assert_eq!(status_json["aliases"][0]["target_model"], "NemoChonk-Test");

    // 3. First POST `/v1/chat/completions` using alias `chonk` rewrites model + injects core_parameters.
    let sys = "Shared system prompt for alias prefix stickiness testing. ".repeat(12);
    let turn1 = serde_json::to_vec(&serde_json::json!({
        "model": "chonk",
        "stream": true,
        "messages": [
            {"role": "system", "content": sys},
            {"role": "user", "content": "Hello via alias"}
        ]
    }))
    .unwrap();
    let r1 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn1)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let home = r1
        .headers()
        .get(HEADER_ROUTER_BACKEND)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(home, "pair-a");
    let _ = r1.into_body().collect().await.unwrap();

    // Verify mock backend received rewritten model + injected core_parameters!
    let seen1 = b0.last_chat_body.lock().unwrap().clone().unwrap();
    assert_eq!(seen1["model"], "NemoChonk-Test");
    assert_eq!(seen1["core_parameters"]["steering_scale"], 1.0);
    assert_eq!(seen1["core_parameters"]["enable_thinking"], true);

    // 4. Follow-up request via the same alias gets `x-iris-reason: prefix-hit` on `pair-a`!
    let turn2 = serde_json::to_vec(&serde_json::json!({
        "model": "chonk",
        "stream": true,
        "messages": [
            {"role": "system", "content": sys},
            {"role": "user", "content": "Hello via alias"},
            {"role": "assistant", "content": "Hi!"},
            {"role": "user", "content": "Follow-up via alias"}
        ]
    }))
    .unwrap();
    let r2 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn2)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    assert_eq!(
        r2.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "prefix-hit"
    );
    let _ = r2.into_body().collect().await.unwrap();

    // 5. Caller-supplied override in core_parameters wins over alias default.
    let turn3 = serde_json::to_vec(&serde_json::json!({
        "model": "chonk",
        "core_parameters": {"steering_scale": 0.5},
        "messages": [{"role": "user", "content": "Override test"}]
    }))
    .unwrap();
    let r3 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn3)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    let target_backend = r3
        .headers()
        .get(HEADER_ROUTER_BACKEND)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let _ = r3.into_body().collect().await.unwrap();
    let seen3 = if target_backend == "pair-a" {
        b0.last_chat_body.lock().unwrap().clone().unwrap()
    } else {
        b1.last_chat_body.lock().unwrap().clone().unwrap()
    };
    assert_eq!(seen3["model"], "NemoChonk-Test");
    assert_eq!(seen3["core_parameters"]["steering_scale"], 0.5);
    assert_eq!(seen3["core_parameters"]["enable_thinking"], true);

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}

#[tokio::test]
async fn integration_client_disconnect_releases_slots_and_failover_on_backend_death() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    let b1 = MockBackend::start("pair-b", 16, 0).await;
    b0.use_gates.store(true, Ordering::Release);

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig {
            unhealthy_threshold: 1,
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(0),
            max_body_bytes: 1024,
            ..Default::default()
        },
    )
    .await;

    let client = test_client();

    // 1. Oversize body returns 413 Payload Too Large.
    let too_big = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/completions"))
        .body(Full::new(Bytes::from(vec![b'x'; 2048])))
        .unwrap();
    let big_resp = client.request(too_big).await.unwrap();
    assert_eq!(big_resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 2. Client disconnect mid-stream releases inflight_requests & inflight_prefill_tokens!
    let body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "prompt": "P".repeat(512)
    }))
    .unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/completions"))
        .body(Full::new(Bytes::from(body.clone())))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(state.router.backends()[0].inflight_requests(), 1);
    // Drop client response immediately without reading chunks!
    drop(resp);
    // Unblock mock write so server detects broken pipe & drops TrackedBody.
    b0.gate_first_chunk.notify_one();
    b0.gate_second_chunk.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(state.router.backends()[0].inflight_requests(), 0);
    assert_eq!(state.router.backends()[0].inflight_prefill_tokens(), 0);

    // 3. Kill backend 0 completely -> router fails over seamlessly to backend 1!
    b0.stop();
    drop(b0);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let req2 = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/completions"))
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let resp2 = client.request(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(
        resp2.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-b"
    );
    let _ = resp2.into_body().collect().await.unwrap();
    assert!(b1.requests_seen.load(Ordering::Acquire) >= 1);

    // 4. Kill backend 1 too -> `/health` returns 503 after poll, `/metrics` still returns 200
    //    with `flare_proxy_healthy_backends 0` + router metrics, and `/metrics?format=json` returns 503!
    b1.stop();
    state.poll_all_once(false).await;
    let health = client
        .get(format!("http://{addr}/health").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::SERVICE_UNAVAILABLE);

    let degraded_prom = client
        .get(format!("http://{addr}/metrics").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(degraded_prom.status(), StatusCode::OK);
    let degraded_text = String::from_utf8(
        degraded_prom
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(degraded_text.contains("flare_proxy_healthy_backends 0\n"));
    assert!(degraded_text.contains("iris_uptime_seconds "));

    let degraded_json = client
        .get(
            format!("http://{addr}/metrics?format=json")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(degraded_json.status(), StatusCode::SERVICE_UNAVAILABLE);

    shutdown.notify_waiters();
}

#[tokio::test]
async fn integration_rapid_back_to_back_c1_stale_scrape_stays_sticky() {
    // Phase 1: Deterministic worst-case stale scrape (backend reports active_requests=1
    // during Turn 1, Turn 1 finishes, then 5 rapid back-to-back C=1 turns arrive immediately
    // before any fresh scrape can observe 0).
    let b0 = MockBackend::start("pair-a", 32, 0).await;
    let b1 = MockBackend::start("pair-b", 32, 0).await;
    b0.use_gates.store(true, Ordering::Release);

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            max_prefix_imbalance: Some(1),
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(0),
            ..Default::default()
        },
    )
    .await;

    let client = test_client();
    let shared_sys =
        "Large shared prefix block for stale-scrape stickiness regression. ".repeat(1200);
    let make_body = |turn: usize| {
        serde_json::to_vec(&serde_json::json!({
            "model": "NemoChonk-Test",
            "stream": true,
            "messages": [
                {"role": "system", "content": shared_sys},
                {"role": "user", "content": format!("Turn {turn} prompt")}
            ]
        }))
        .unwrap()
    };

    // Turn 1: lands on pair-a; release first chunk so prefix is committed, then scrape while
    // pair-a reports active_requests = 1.
    let mut t1_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(make_body(1))))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(t1_resp.status(), StatusCode::OK);
    assert_eq!(
        t1_resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );

    b0.gate_first_chunk.notify_one();
    let _first = tokio::time::timeout(Duration::from_secs(2), t1_resp.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    b0.active_metric.store(1, Ordering::Release);
    state.poll_all_once(false).await;
    assert_eq!(
        state.router.backends()[0]
            .telemetry
            .snapshot()
            .flare
            .active_requests,
        1
    );

    // Finish Turn 1 -> lease drops, completions_total increments, flare.active_requests stays stale at 1.
    b0.gate_second_chunk.notify_one();
    let _ = t1_resp.into_body().collect().await.unwrap();
    b0.use_gates.store(false, Ordering::Release);

    // Immediately fire 5 rapid back-to-back C=1 turns with zero sleep -> ALL must stick to pair-a!
    for turn in 2..=6 {
        let resp = client
            .request(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("http://{addr}/v1/chat/completions"))
                    .header(CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(make_body(turn))))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
            "pair-a",
            "turn {turn} spilled off warm pair-a onto cold pair-b"
        );
        assert_eq!(
            resp.headers().get(HEADER_ROUTER_REASON).unwrap(),
            "prefix-hit",
            "turn {turn} should be a prefix-hit"
        );
        let _ = resp.into_body().collect().await.unwrap();
    }
    assert_eq!(b0.requests_seen.load(Ordering::Acquire), 6);
    assert_eq!(b1.requests_seen.load(Ordering::Acquire), 0);

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();

    // Phase 2: Live background scraper ticking every 25 ms while requests take 45 ms and the
    // mock backend tracks live active_requests = 1 mid-request -> scraper repeatedly catches
    // active_requests = 1 during decode, yet zero-delay sequential turns stay 100% sticky!
    let lb0 = MockBackend::start("pair-a", 32, 0).await;
    let lb1 = MockBackend::start("pair-b", 32, 0).await;
    lb0.track_live_active.store(true, Ordering::Release);
    lb1.track_live_active.store(true, Ordering::Release);
    lb0.chunk2_delay_ms.store(45, Ordering::Release);
    lb1.chunk2_delay_ms.store(45, Ordering::Release);

    let (laddr, lstate, lshutdown) = start_router(
        vec![("pair-a", lb0.url()), ("pair-b", lb1.url())],
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            max_prefix_imbalance: Some(1),
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(25),
            ..Default::default()
        },
    )
    .await;

    let mut home_backend = String::new();
    let mut saw_scraped_active = false;
    for turn in 1..=6 {
        let resp = client
            .request(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("http://{laddr}/v1/chat/completions"))
                    .header(CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(make_body(turn))))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let chosen = resp
            .headers()
            .get(HEADER_ROUTER_BACKEND)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let reason = resp
            .headers()
            .get(HEADER_ROUTER_REASON)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let _ = resp.into_body().collect().await.unwrap();
        if lstate.router.backends()[0]
            .telemetry
            .snapshot()
            .flare
            .active_requests
            >= 1
        {
            saw_scraped_active = true;
        }
        if turn == 1 {
            home_backend = chosen;
        } else {
            assert_eq!(
                chosen, home_backend,
                "live-scrape turn {turn} spilled off {home_backend} onto {chosen}"
            );
            assert_eq!(reason, "prefix-hit");
        }
    }
    assert!(
        saw_scraped_active,
        "expected live 25 ms scraper to observe active_requests >= 1 during 45 ms turns"
    );
    assert_eq!(lb0.requests_seen.load(Ordering::Acquire), 6);
    assert_eq!(lb1.requests_seen.load(Ordering::Acquire), 0);

    lshutdown.notify_waiters();
    lb0.stop();
    lb1.stop();
}

#[tokio::test]
async fn integration_heterogeneous_weighted_multi_target_alias_and_cross_tier_failover() {
    let b_6k = MockBackend::start_with_model("tier-6k", "Model-6K", 16, 0).await;
    let b_spark = MockBackend::start_with_model("tier-spark", "Model-Spark", 32, 0).await;

    let (addr, _state, shutdown) = start_router(
        vec![
            ("tier-6k", format!("{},weight=5", b_6k.url())),
            ("tier-spark", format!("{},weight=1", b_spark.url())),
        ],
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            max_prefix_imbalance: Some(1),
            aliases: vec![
                parse_model_alias("unified=Model-6K|Model-Spark?enable_thinking=true").unwrap(),
                parse_model_alias("Model-6K=Model-6K|Model-Spark").unwrap(),
                parse_model_alias("any=*").unwrap(),
            ],
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::from_millis(0),
            ..Default::default()
        },
    )
    .await;

    let client = test_client();

    // 1. `/v1/models` lists `unified` with summed `max_concurrency: 48` (16 + 32) and both backends.
    let models_resp = client
        .get(format!("http://{addr}/v1/models").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: serde_json::Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let data = models_json["data"].as_array().unwrap();
    let unified = data
        .iter()
        .find(|m| m["id"] == "unified")
        .expect("unified alias must be advertised");
    assert_eq!(unified["flare"]["max_concurrency"], 48);
    assert_eq!(
        unified["flare"]["backends"],
        serde_json::json!(["tier-6k", "tier-spark"])
    );
    assert_eq!(
        unified["alias_of"],
        serde_json::json!(["Model-6K", "Model-Spark"])
    );
    assert_eq!(unified["default_core_parameters"]["enable_thinking"], true);

    let any = data
        .iter()
        .find(|m| m["id"] == "any")
        .expect("wildcard alias must be advertised");
    assert_eq!(any["alias_of"], "*");
    assert_eq!(any["flare"]["max_concurrency"], 48);
    assert_eq!(
        any["flare"]["backends"],
        serde_json::json!(["tier-6k", "tier-spark"])
    );

    // Self-named multi-target alias replaces the raw `Model-6K` entry (zero duplicate IDs)
    // and advertises combined `max_concurrency: 48` across both tiers.
    let model_6k_entries: Vec<&serde_json::Value> =
        data.iter().filter(|m| m["id"] == "Model-6K").collect();
    assert_eq!(
        model_6k_entries.len(),
        1,
        "self-named alias must replace raw model entry without duplicates"
    );
    assert_eq!(model_6k_entries[0]["flare"]["max_concurrency"], 48);
    assert_eq!(
        model_6k_entries[0]["flare"]["backends"],
        serde_json::json!(["tier-6k", "tier-spark"])
    );

    // 2. `/status` exposes backend weights.
    let status_resp = client
        .get(format!("http://{addr}/status").parse().unwrap())
        .await
        .unwrap();
    let status_json: serde_json::Value =
        serde_json::from_slice(&status_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(status_json["backends"][0]["weight"], 5.0);
    assert_eq!(status_json["backends"][1]["weight"], 1.0);

    // 3. C=1 on `unified` lands on weight=5 `tier-6k` with rewritten `"model": "Model-6K"`.
    let shared_sys = "Heterogeneous unified alias prefix test. ".repeat(16);
    let turn1 = serde_json::to_vec(&serde_json::json!({
        "model": "unified",
        "stream": true,
        "messages": [
            {"role": "system", "content": shared_sys},
            {"role": "user", "content": "Turn 1"}
        ]
    }))
    .unwrap();
    let r1 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn1)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "tier-6k");
    let _ = r1.into_body().collect().await.unwrap();

    let seen_6k = b_6k.last_chat_body.lock().unwrap().clone().unwrap();
    assert_eq!(seen_6k["model"], "Model-6K");
    assert_eq!(seen_6k["core_parameters"]["enable_thinking"], true);
    assert_eq!(b_spark.requests_seen.load(Ordering::Acquire), 0);

    // 4. Follow-up turn stays sticky on `tier-6k` via canonical alias prefix.
    let turn2 = serde_json::to_vec(&serde_json::json!({
        "model": "unified",
        "stream": true,
        "messages": [
            {"role": "system", "content": shared_sys},
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": "OK"},
            {"role": "user", "content": "Turn 2"}
        ]
    }))
    .unwrap();
    let r2 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn2.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "tier-6k");
    assert_eq!(
        r2.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "prefix-hit"
    );
    let _ = r2.into_body().collect().await.unwrap();

    // 5. Stop `tier-6k` -> failover automatically routes to `tier-spark` with rewritten `"model": "Model-Spark"`!
    b_6k.stop();
    drop(b_6k);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let r3 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(turn2)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(
        r3.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "tier-spark"
    );
    assert_eq!(r3.headers().get(HEADER_ROUTER_REASON).unwrap(), "fallback");
    let _ = r3.into_body().collect().await.unwrap();

    let seen_spark = b_spark.last_chat_body.lock().unwrap().clone().unwrap();
    assert_eq!(seen_spark["model"], "Model-Spark");
    assert_eq!(seen_spark["core_parameters"]["enable_thinking"], true);

    shutdown.notify_waiters();
    b_spark.stop();
}

#[tokio::test]
async fn integration_graceful_shutdown_drains_inflight_sse_and_closes_idle_keepalive() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    b0.use_gates.store(true, Ordering::Release);

    let specs = vec![parse_backend_spec(&format!("pair-a={}", b0.url()), 0).unwrap()];
    let router = Router::new(specs, RouterConfig::default()).unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            shutdown_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    );
    state.poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shut_tx, shut_rx) = tokio::sync::oneshot::channel::<()>();
    let state_srv = Arc::clone(&state);
    let srv_handle = tokio::spawn(async move {
        serve(listener, state_srv, async move {
            let _ = shut_rx.await;
        })
        .await
    });

    // Open an idle keep-alive connection (via /health) AND an active gated SSE stream.
    let idle_client = test_client();
    let health = idle_client
        .get(format!("http://{addr}/health").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let _ = health.into_body().collect().await.unwrap();

    let stream_client = test_client();
    let body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "prompt": "Graceful drain SSE stream"
    }))
    .unwrap();
    let mut sse_resp = stream_client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);

    // Emit chunk 1 so stream is actively mid-generation.
    b0.gate_first_chunk.notify_one();
    let frame1 = tokio::time::timeout(Duration::from_secs(2), sse_resp.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(&frame1.into_data().unwrap())
            .unwrap()
            .contains("tok1")
    );

    // Trigger graceful shutdown while stream is still open!
    let _ = shut_tx.send(());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !state.is_shutting_down() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(state.is_shutting_down());
    assert!(
        !srv_handle.is_finished(),
        "server must wait for in-flight SSE stream before exiting"
    );

    // New connections must be refused once shutdown starts.
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());

    // Finish chunk 2 -> SSE completes cleanly and serve() exits well before the 5s timeout!
    b0.gate_second_chunk.notify_one();
    let rest = sse_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(std::str::from_utf8(&rest).unwrap().contains("[DONE]"));

    let exit_res = tokio::time::timeout(Duration::from_secs(2), srv_handle)
        .await
        .expect("server must exit promptly after active SSE finishes and idle keep-alive closes")
        .unwrap();
    assert!(exit_res.is_ok());

    drop(idle_client);
    b0.stop();
}

#[tokio::test]
async fn integration_admin_drain_undrain_security_and_live_reload() {
    let b0 = MockBackend::start("pair-a", 32, 0).await;
    let b1 = MockBackend::start("pair-b", 32, 0).await;

    // Part A: Dedicated loopback admin listener (no token) + disabled /admin/* on main listener.
    let specs = vec![
        parse_backend_spec(&format!("pair-a={},weight=2", b0.url()), 0).unwrap(),
        parse_backend_spec(&format!("pair-b={},weight=1", b1.url()), 1).unwrap(),
    ];
    let router = Router::new(specs, RouterConfig::default()).unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    );
    state.poll_all_once(true).await;

    let main_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let main_addr = main_listener.local_addr().unwrap();
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    let (shut_tx, shut_rx) = tokio::sync::oneshot::channel::<()>();
    let state_srv = Arc::clone(&state);
    let srv = tokio::spawn(async move {
        let _ = serve_with_admin(
            main_listener,
            Some(admin_listener),
            state_srv,
            async move {
                let _ = shut_rx.await;
            },
            std::future::pending(),
        )
        .await;
    });

    let client = test_client();

    // Main listener refuses /admin/* when no token is configured (404).
    let main_admin = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{main_addr}/admin/backends/pair-a/drain"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(main_admin.status(), StatusCode::NOT_FOUND);

    // Admin listener refuses /v1/* inference traffic (404) and serves GET /admin/backends (200).
    let admin_v1 = client
        .get(format!("http://{admin_addr}/v1/models").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(admin_v1.status(), StatusCode::NOT_FOUND);

    let list_resp = client
        .get(
            format!("http://{admin_addr}/admin/backends")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);

    // Warm prefix on pair-a, then open a gated SSE stream on pair-a and drain pair-a mid-stream!
    let shared_sys = "Drain-safe warm prefix test system prompt. ".repeat(14);
    let req_body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "messages": [
            {"role": "system", "content": shared_sys},
            {"role": "user", "content": "Warm turn"}
        ]
    }))
    .unwrap();
    let warm = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(req_body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(warm.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    let _ = warm.into_body().collect().await.unwrap();

    b0.use_gates.store(true, Ordering::Release);
    let mut inflight_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(req_body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        inflight_resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );

    // Drain pair-a via loopback admin listener while inflight_resp is mid-stream.
    let drain_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{admin_addr}/admin/backends/pair-a/drain"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(drain_resp.status(), StatusCode::OK);
    let drain_json: serde_json::Value =
        serde_json::from_slice(&drain_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(drain_json["draining"], true);
    assert_eq!(drain_json["inflight_requests"], 1);
    assert_eq!(drain_json["healthy_backends"], 1);

    // New traffic routes exclusively to pair-b; /v1/models reflects only pair-b (32 slots).
    let next_req = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(req_body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        next_req.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-b"
    );
    let _ = next_req.into_body().collect().await.unwrap();

    let models_resp = client
        .get(format!("http://{main_addr}/v1/models").parse().unwrap())
        .await
        .unwrap();
    let models_json: serde_json::Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(models_json["data"][0]["flare"]["max_concurrency"], 32);

    // In-flight SSE on drained pair-a finishes cleanly!
    b0.gate_first_chunk.notify_one();
    let first = inflight_resp.body_mut().frame().await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&first.into_data().unwrap())
            .unwrap()
            .contains("tok1")
    );
    b0.gate_second_chunk.notify_one();
    let rest = inflight_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(std::str::from_utf8(&rest).unwrap().contains("[DONE]"));
    b0.use_gates.store(false, Ordering::Release);

    // /metrics reports iris_backend_draining{backend="pair-a"} 1 and healthy_backends=1.
    let prom_resp = client
        .get(format!("http://{main_addr}/metrics").parse().unwrap())
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("iris_backend_draining{backend=\"pair-a\"} 1\n"));
    assert!(prom_text.contains("iris_backend_draining{backend=\"pair-b\"} 0\n"));

    // Undrain pair-a -> warm prefix still sticks on pair-a!
    let undrain_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{admin_addr}/admin/backends/pair-a/undrain"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(undrain_resp.status(), StatusCode::OK);
    let back_on_a = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(req_body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        back_on_a.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    assert_eq!(
        back_on_a.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "prefix-hit"
    );
    let _ = back_on_a.into_body().collect().await.unwrap();

    // Verify admin method/path error codes: 405 on GET drain, 404 unknown backend, 400 reload without --config.
    let bad_method = client
        .get(
            format!("http://{admin_addr}/admin/backends/pair-a/drain")
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_method.status(), StatusCode::METHOD_NOT_ALLOWED);

    let unknown_backend = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{admin_addr}/admin/backends/missing/drain"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown_backend.status(), StatusCode::NOT_FOUND);

    let reload_no_cfg = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{admin_addr}/admin/reload"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reload_no_cfg.status(), StatusCode::BAD_REQUEST);

    // Drain with ?clear_prefix=true removes pair-a's warm prefix entries from the LRU.
    let clear_drain = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "http://{admin_addr}/admin/backends/pair-a/drain?clear_prefix=true"
                ))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(clear_drain.status(), StatusCode::OK);
    let clear_json: serde_json::Value =
        serde_json::from_slice(&clear_drain.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(clear_json["prefix_cleared"], true);

    // Draining pair-b too leaves 0 routable healthy backends -> /health 503 & flare_proxy_healthy_backends 0!
    let _ = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{admin_addr}/admin/backends/pair-b/drain"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    let all_drained_health = client
        .get(format!("http://{main_addr}/health").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(all_drained_health.status(), StatusCode::SERVICE_UNAVAILABLE);
    let all_drained_prom = client
        .get(format!("http://{main_addr}/metrics").parse().unwrap())
        .await
        .unwrap();
    let all_drained_text = String::from_utf8(
        all_drained_prom
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(all_drained_text.contains("flare_proxy_healthy_backends 0\n"));

    let _ = shut_tx.send(());
    let _ = srv.await;

    struct TempFileGuard(std::path::PathBuf);
    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    // Part B: Bearer-token auth on main listener + live JSON config reload via POST /admin/reload.
    let cfg_path =
        std::env::temp_dir().join(format!("iris-v04-reload-{}.json", std::process::id()));
    let _cfg_guard = TempFileGuard(cfg_path.clone());
    let initial_cfg = serde_json::json!({
        "policy": "soft-pd",
        "backends": [
            { "id": "pair-a", "url": b0.url(), "weight": 1.0 },
            { "id": "pair-b", "url": b1.url(), "weight": 1.0 }
        ],
        "aliases": [
            { "alias": "v1", "target": "NemoChonk-Test" }
        ]
    });
    std::fs::write(&cfg_path, serde_json::to_vec(&initial_cfg).unwrap()).unwrap();

    let parsed = iris::config::IrisFileConfig::load_from_path(&cfg_path).unwrap();
    let r2 = Router::new(
        parsed.to_backend_specs().unwrap(),
        RouterConfig {
            aliases: parsed.to_model_aliases().unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let s2 = ProxyState::new(
        r2,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            admin_token: Some("test-bearer-secret".to_owned()),
            config_path: Some(cfg_path.clone()),
            ..Default::default()
        },
    );
    s2.poll_all_once(true).await;

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap();
    let (tx2, rx2) = tokio::sync::oneshot::channel::<()>();
    let srv2 = tokio::spawn(async move {
        let _ = serve(l2, s2, async move {
            let _ = rx2.await;
        })
        .await;
    });

    // Missing or wrong bearer token -> 401 with WWW-Authenticate: Bearer.
    let unauth = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/admin/reload"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(unauth.headers().get(WWW_AUTHENTICATE).unwrap(), "Bearer");

    let wrong = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/admin/reload"))
                .header(AUTHORIZATION, "Bearer wrong-token")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    // Duplicate Authorization headers must be rejected (401).
    let dup_auth = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/admin/reload"))
                .header(AUTHORIZATION, "Bearer test-bearer-secret")
                .header(AUTHORIZATION, "Bearer other")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_auth.status(), StatusCode::UNAUTHORIZED);

    // Update JSON file with new weights + new alias + unhealthy_threshold and POST /admin/reload
    // using case-insensitive RFC 9110 `bearer` scheme!
    let updated_cfg = serde_json::json!({
        "policy": "prefix",
        "max_prefix_imbalance": 3,
        "unhealthy_threshold": 5,
        "backends": [
            { "id": "pair-a", "url": b0.url(), "weight": 5.0 },
            { "id": "pair-b", "url": b1.url(), "weight": 1.0 }
        ],
        "aliases": [
            { "alias": "v2", "targets": ["NemoChonk-Test"] }
        ]
    });
    std::fs::write(&cfg_path, serde_json::to_vec(&updated_cfg).unwrap()).unwrap();

    let ok_reload = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/admin/reload"))
                .header(AUTHORIZATION, "bearer test-bearer-secret")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_reload.status(), StatusCode::OK);

    let st = client
        .get(format!("http://{addr2}/status").parse().unwrap())
        .await
        .unwrap();
    let st_json: serde_json::Value =
        serde_json::from_slice(&st.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(st_json["policy"], "prefix");
    assert_eq!(st_json["backends"][0]["weight"], 5.0);
    assert_eq!(st_json["aliases"][0]["alias"], "v2");

    // Broken JSON on reload -> 422 and previous config stays intact!
    std::fs::write(&cfg_path, b"{not valid json").unwrap();
    let bad_reload = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/admin/reload"))
                .header(AUTHORIZATION, "Bearer test-bearer-secret")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_reload.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let _ = tx2.send(());
    let _ = srv2.await;
    b0.stop();
    b1.stop();
}

#[tokio::test]
async fn integration_force_shutdown_and_shutdown_timeout_bound_stuck_streams() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    b0.use_gates.store(true, Ordering::Release);

    // Case 1: Second shutdown signal (`force_shutdown`) aborts drain immediately during stuck SSE.
    let specs = vec![parse_backend_spec(&format!("pair-a={}", b0.url()), 0).unwrap()];
    let router = Router::new(specs.clone(), RouterConfig::default()).unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            shutdown_timeout: Duration::from_secs(30),
            ..Default::default()
        },
    );
    state.poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shut_tx, shut_rx) = tokio::sync::oneshot::channel::<()>();
    let (force_tx, force_rx) = tokio::sync::oneshot::channel::<()>();
    let state_srv = Arc::clone(&state);
    let srv = tokio::spawn(async move {
        serve_with_admin(
            listener,
            None,
            state_srv,
            async move {
                let _ = shut_rx.await;
            },
            async move {
                let _ = force_rx.await;
            },
        )
        .await
    });

    let client = test_client();
    let body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "stream": true,
        "prompt": "Stuck stream"
    }))
    .unwrap();
    let _open_resp = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();

    let _ = shut_tx.send(());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !state.is_shutting_down() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!srv.is_finished());
    let _ = force_tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(2), srv)
        .await
        .expect("force_shutdown must abort 30s drain immediately")
        .unwrap();
    assert!(res.is_ok());

    // Case 2: Short `shutdown_timeout` exits cleanly even when a stream never finishes.
    let router2 = Router::new(specs, RouterConfig::default()).unwrap();
    let state2 = ProxyState::new(
        router2,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            shutdown_timeout: Duration::from_millis(80),
            ..Default::default()
        },
    );
    state2.poll_all_once(true).await;

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap();
    let (shut2_tx, shut2_rx) = tokio::sync::oneshot::channel::<()>();
    let srv2 = tokio::spawn(async move {
        serve(l2, state2, async move {
            let _ = shut2_rx.await;
        })
        .await
    });
    let _open_resp2 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr2}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body)))
                .unwrap(),
        )
        .await
        .unwrap();
    let _ = shut2_tx.send(());
    let res2 = tokio::time::timeout(Duration::from_secs(2), srv2)
        .await
        .expect("short shutdown_timeout must bound stuck stream")
        .unwrap();
    assert!(res2.is_ok());

    b0.stop();
}

#[tokio::test]
async fn integration_request_id_propagation_failover_and_embedded_iris_builder() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    let b1 = MockBackend::start("pair-b", 16, 0).await;

    let specs = vec![
        parse_backend_spec(&format!("pair-a={}", b0.url()), 0).unwrap(),
        parse_backend_spec(&format!("pair-b={}", b1.url()), 1).unwrap(),
    ];
    let server = IrisBuilder::new(specs)
        .router_config(RouterConfig {
            policy: RoutingPolicy::SoftPd,
            ..Default::default()
        })
        .proxy_config(ProxyConfig {
            metrics_interval: Duration::ZERO,
            max_body_bytes: 2048,
            ..Default::default()
        })
        .build()
        .expect("IrisBuilder should build server");
    server.state().poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shut_tx, shut_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let _ = server
            .serve(
                listener,
                None,
                async move {
                    let _ = shut_rx.await;
                },
                std::future::pending(),
            )
            .await;
    });

    let client = test_client();
    let body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "prompt": "Correlation test"
    }))
    .unwrap();

    // 1. Missing x-request-id -> iris generates one, forwards it upstream, and echoes it back.
    let r1 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let gen_id = r1
        .headers()
        .get(HEADER_REQUEST_ID)
        .expect("response must include generated x-request-id")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(gen_id.starts_with("iris-"));
    let _ = r1.into_body().collect().await.unwrap();
    assert_eq!(
        b0.last_request_id.lock().unwrap().as_deref(),
        Some(gen_id.as_str())
    );

    // 2. Caller-supplied x-request-id is preserved end-to-end.
    let r2 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(HEADER_REQUEST_ID, "client-trace-42")
                .body(Full::new(Bytes::from(body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(
        r2.headers().get_all(HEADER_REQUEST_ID).iter().count(),
        1,
        "upstream x-request-id must be deduplicated to a single response header"
    );
    assert_eq!(
        r2.headers().get(HEADER_REQUEST_ID).unwrap(),
        "client-trace-42"
    );
    let _ = r2.into_body().collect().await.unwrap();
    assert_eq!(
        b0.last_request_id.lock().unwrap().as_deref(),
        Some("client-trace-42")
    );

    // 2b. Non-routed endpoints (/v1/models and local 404) also echo x-request-id.
    let m_resp = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("http://{addr}/v1/models"))
                .header(HEADER_REQUEST_ID, "models-trace-1")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(m_resp.status(), StatusCode::OK);
    assert_eq!(
        m_resp.headers().get(HEADER_REQUEST_ID).unwrap(),
        "models-trace-1"
    );

    let nf_resp = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("http://{addr}/does-not-exist"))
                .header(HEADER_REQUEST_ID, "notfound-trace-2")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nf_resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        nf_resp.headers().get(HEADER_REQUEST_ID).unwrap(),
        "notfound-trace-2"
    );

    // 3. Failover propagates the same x-request-id to the retry backend.
    b0.stop();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let r3 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(HEADER_REQUEST_ID, "failover-trace-99")
                .body(Full::new(Bytes::from(body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(r3.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    assert_eq!(
        r3.headers().get(HEADER_REQUEST_ID).unwrap(),
        "failover-trace-99"
    );
    let _ = r3.into_body().collect().await.unwrap();
    assert_eq!(
        b1.last_request_id.lock().unwrap().as_deref(),
        Some("failover-trace-99")
    );

    // 4. Local 413 and 503 error responses also echo x-request-id.
    let too_big = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(HEADER_REQUEST_ID, "oversize-trace-7")
                .body(Full::new(Bytes::from(vec![b'x'; 4096])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        too_big.headers().get(HEADER_REQUEST_ID).unwrap(),
        "oversize-trace-7"
    );

    b1.stop();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let err_503 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(HEADER_REQUEST_ID, "down-trace-503")
                .body(Full::new(Bytes::from(
                    r#"{"model":"NemoChonk-Test","prompt":"hi"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_503.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        err_503.headers().get(HEADER_REQUEST_ID).unwrap(),
        "down-trace-503"
    );

    let _ = shut_tx.send(());
    let _ = srv.await;

    // 5. IrisServer::bind_and_serve rejects non-loopback admin_addr without admin_token
    // before binding the main listener.
    let bad_admin_srv = IrisBuilder::new(vec![
        parse_backend_spec("pair-a=http://192.0.2.1:8000", 0).unwrap(),
    ])
    .build()
    .unwrap();
    let bind_err = bad_admin_srv
        .bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            Some("0.0.0.0:0".parse().unwrap()),
            std::future::pending(),
            std::future::pending(),
        )
        .await
        .unwrap_err();
    assert_eq!(bind_err.kind(), std::io::ErrorKind::PermissionDenied);
}

#[tokio::test]
async fn integration_backend_restart_auto_clears_warm_prefix_via_poll() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    let b1 = MockBackend::start("pair-b", 16, 0).await;

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig::default(),
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    )
    .await;

    let client = test_client();
    let body = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk-Test",
        "prompt": "W".repeat(800)
    }))
    .unwrap();

    // Warm prefix onto pair-a.
    let r1 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body.clone())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    let _ = r1.into_body().collect().await.unwrap();
    assert!(!state.router.prefix_index().is_empty());

    // Simulate pair-a restarting (uptime drops from 1200s -> 1s) and poll once.
    b0.uptime_metric.store(1, Ordering::Release);
    state.poll_all_once(false).await;

    assert_eq!(
        state.router.prefix_index().len(),
        0,
        "detected backend restart must clear pair-a's warm prefix entries automatically"
    );

    let st = client
        .get(format!("http://{addr}/status").parse().unwrap())
        .await
        .unwrap();
    let st_json: serde_json::Value =
        serde_json::from_slice(&st.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(st_json["backends"][0]["restarts_total"], 1);
    assert_eq!(st_json["backends"][0]["prefix_clears_total"], 1);

    let prom = client
        .get(format!("http://{addr}/metrics").parse().unwrap())
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("iris_backend_restarts_total{backend=\"pair-a\"} 1\n"));

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}

#[tokio::test]
async fn integration_strips_browser_origin_and_sec_fetch_headers_upstream() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;

    let (addr, _state, shutdown) = start_router(
        vec![("pair-a", b0.url())],
        RouterConfig::default(),
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    )
    .await;

    let client = test_client();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .header(AUTHORIZATION, "Bearer client-api-key")
        .header("origin", "https://webui.example.test")
        .header("sec-fetch-site", "same-site")
        .header("sec-fetch-mode", "cors")
        .header("sec-fetch-dest", "empty")
        .header("x-custom-trace", "keep-me")
        .body(Full::new(Bytes::from(
            r#"{"model":"NemoChonk-Test","messages":[{"role":"user","content":"hi"}]}"#,
        )))
        .unwrap();

    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = resp.into_body().collect().await.unwrap();

    let seen = b0.last_headers.lock().unwrap().clone();
    assert!(
        !seen.iter().any(|(k, _)| k == "origin"),
        "Origin header must be stripped before upstream forwarding"
    );
    assert!(
        !seen.iter().any(|(k, _)| k.starts_with("sec-fetch-")),
        "Sec-Fetch-* headers must be stripped before upstream forwarding"
    );
    assert!(
        seen.iter()
            .any(|(k, v)| k == "authorization" && v == "Bearer client-api-key"),
        "Authorization header must be preserved"
    );
    assert!(
        seen.iter()
            .any(|(k, v)| k == "x-custom-trace" && v == "keep-me"),
        "custom client headers must be preserved"
    );

    shutdown.notify_waiters();
    b0.stop();
}

#[tokio::test]
async fn integration_stateful_responses_pinning_json_sse_crud_drain_restart_and_failover() {
    let b0 = MockBackend::start("pair-a", 16, 0).await;
    let b1 = MockBackend::start("pair-b", 16, 0).await;

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig::default(),
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    )
    .await;

    let client = test_client();

    // 1. Non-streaming JSON `POST /v1/responses` (chunk-split + nested `output[0].id` before
    // top-level `"id"`) lands on pair-a and pins ONLY the top-level response ID `resp_pair-a_1`.
    let r1 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"NemoChonk-Test","input":"Turn one"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    let r1_body = r1.into_body().collect().await.unwrap().to_bytes();
    let r1_json: serde_json::Value = serde_json::from_slice(&r1_body).unwrap();
    assert_eq!(r1_json["id"], "resp_pair-a_1");
    assert_eq!(state.router.response_pins().get("resp_pair-a_1"), Some(0));
    assert_eq!(
        state.router.response_pins().get("msg_nested_1"),
        None,
        "nested output item id must never be pinned"
    );

    // 2. Streaming SSE `POST /v1/responses` with `response.created` split mid-ID lands on pair-b
    // (load-balanced away from pair-a) and pins `resp_pair-b_1` zero-copy.
    let r2 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"NemoChonk-Test","stream":true,"input":"Different prompt"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    let _ = r2.into_body().collect().await.unwrap();
    assert_eq!(state.router.response_pins().get("resp_pair-b_1"), Some(1));

    // 3. Follow-up `POST /v1/responses` with `previous_response_id: resp_pair-a_1` MUST pin to
    // pair-a (`x-iris-reason: response-pin`) even when pair-a has higher active load and zero
    // shared text prefix!
    let busy_a = state.router.acquire(None, 1u64 << 1).unwrap();
    assert_eq!(busy_a.backend_idx(), 0);
    let r3 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"NemoChonk-Test","previous_response_id":"resp_pair-a_1","input":"Follow up"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(r3.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    assert_eq!(
        r3.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "response-pin"
    );
    let _ = r3.into_body().collect().await.unwrap();
    assert_eq!(state.router.response_pins().get("resp_pair-a_2"), Some(0));
    busy_a.mark_completed();
    drop(busy_a);

    // 4. `GET /v1/responses/{id}`, `/input_items`, and `POST /cancel` route to owning pair-b
    // even while pair-b is draining; meanwhile a new `POST /v1/responses` with
    // `previous_response_id` avoids draining pair-b and lands on healthy pair-a!
    state
        .router
        .set_backend_draining("pair-b", true, false)
        .unwrap();
    for (method, path) in [
        (Method::GET, "/v1/responses/resp_pair-b_1"),
        (Method::GET, "/v1/responses/resp_pair-b_1/input_items"),
        (Method::POST, "/v1/responses/resp_pair-b_1/cancel"),
    ] {
        let resp = client
            .request(
                Request::builder()
                    .method(method)
                    .uri(format!("http://{addr}{path}"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
        assert_eq!(
            resp.headers().get(HEADER_ROUTER_REASON).unwrap(),
            "response-pin"
        );
        let _ = resp.into_body().collect().await.unwrap();
    }

    let post_draining = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"NemoChonk-Test","previous_response_id":"resp_pair-b_1","input":"Avoid draining"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_draining.status(), StatusCode::OK);
    assert_eq!(
        post_draining.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    let _ = post_draining.into_body().collect().await.unwrap();

    // 5. `DELETE /v1/responses/resp_pair-b_1` routes to pair-b AND evicts the pin on 200 OK.
    let del = client
        .request(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("http://{addr}/v1/responses/resp_pair-b_1"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
    assert_eq!(del.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    assert_eq!(
        del.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "response-pin"
    );
    let _ = del.into_body().collect().await.unwrap();
    assert_eq!(state.router.response_pins().get("resp_pair-b_1"), None);

    // 6. Undrain pair-b, create a pin on pair-b, then simulate restart on pair-a ->
    // pair-a's pins clear automatically while pair-b's pin remains intact.
    state
        .router
        .set_backend_draining("pair-b", false, false)
        .unwrap();
    state.router.record_response_pin("resp_pair-b_live", 1);
    b0.uptime_metric.store(1, Ordering::Release);
    state.poll_all_once(false).await;
    assert_eq!(state.router.response_pins().get("resp_pair-a_1"), None);
    assert_eq!(state.router.response_pins().get("resp_pair-a_2"), None);
    assert_eq!(
        state.router.response_pins().get("resp_pair-b_live"),
        Some(1)
    );

    // 7. If pinned pair-b dies before response headers, failover retries pair-a cleanly!
    b1.stop();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let failover = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("http://{addr}/v1/responses/resp_pair-b_live"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(failover.status(), StatusCode::OK);
    assert_eq!(
        failover.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    assert_eq!(
        failover.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "fallback"
    );
    let _ = failover.into_body().collect().await.unwrap();

    shutdown.notify_waiters();
    b0.stop();
}

#[tokio::test]
async fn integration_responses_oversize_sse_multi_target_alias_and_negative_guards() {
    let b0 = MockBackend::start_with_model("pair-a", "Model-A", 16, 0).await;
    let b1 = MockBackend::start_with_model("pair-b", "Model-B", 16, 0).await;

    let (addr, state, shutdown) = start_router(
        vec![("pair-a", b0.url()), ("pair-b", b1.url())],
        RouterConfig {
            aliases: vec![parse_model_alias("unified=Model-A|Model-B").unwrap()],
            ..Default::default()
        },
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    )
    .await;
    let client = test_client();

    // 1. >18 KiB chunk-split `response.created` SSE line with multi-byte UTF-8 straddling 16 KiB
    // MUST still pin `resp_pair-a_1` and rewrite multi-target alias `unified` -> `Model-A`.
    let big_sse = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"unified","stream":true,"metadata":{"test_mode":"oversize_sse"},"input":"big tools"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(big_sse.status(), StatusCode::OK);
    assert_eq!(
        big_sse.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-a"
    );
    let _ = big_sse.into_body().collect().await.unwrap();
    assert_eq!(state.router.response_pins().get("resp_pair-a_1"), Some(0));
    assert_eq!(
        b0.last_chat_body.lock().unwrap().as_ref().unwrap()["model"],
        "Model-A"
    );

    // 2. Follow-up `POST /v1/responses` combining `previous_response_id` + multi-target alias
    // pins to pair-a and rewrites `unified` -> `Model-A` (and works on pair-b -> `Model-B` too).
    state.router.record_response_pin("resp_pinned_b1", 1);
    let aliased_pin = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/responses"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"unified","previous_response_id":"resp_pinned_b1","input":"alias pin"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(aliased_pin.status(), StatusCode::OK);
    assert_eq!(
        aliased_pin.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "pair-b"
    );
    assert_eq!(
        aliased_pin.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "response-pin"
    );
    let _ = aliased_pin.into_body().collect().await.unwrap();
    assert_eq!(
        b1.last_chat_body.lock().unwrap().as_ref().unwrap()["model"],
        "Model-B"
    );

    // 3. Negative pinning guards: 500 error and multi-header `Content-Encoding: gzip` must NOT pin.
    let pins_before = state.router.response_pins().len();
    for mode in ["error_500", "gzip_body"] {
        let resp = client
            .request(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("http://{addr}/v1/responses"))
                    .header(CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(format!(
                        r#"{{"model":"Model-A","metadata":{{"test_mode":"{mode}"}},"input":"neg"}}"#
                    ))))
                    .unwrap(),
            )
            .await
            .unwrap();
        let _ = resp.into_body().collect().await.unwrap();
    }
    assert_eq!(
        state.router.response_pins().len(),
        pins_before,
        "5xx and non-identity Content-Encoding responses must not insert pins"
    );

    // 4. Negative DELETE eviction guards: 404 DELETE and DELETE on `/cancel` subpath must NOT evict.
    state.router.record_response_pin("resp_missing_404", 0);
    let del_404 = client
        .request(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("http://{addr}/v1/responses/resp_missing_404"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_404.status(), StatusCode::NOT_FOUND);
    let _ = del_404.into_body().collect().await.unwrap();
    assert_eq!(
        state.router.response_pins().get("resp_missing_404"),
        Some(0),
        "non-2xx DELETE must not evict pin"
    );

    let del_subpath = client
        .request(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("http://{addr}/v1/responses/resp_pinned_b1/cancel"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_subpath.status(), StatusCode::OK);
    let _ = del_subpath.into_body().collect().await.unwrap();
    assert_eq!(
        state.router.response_pins().get("resp_pinned_b1"),
        Some(1),
        "DELETE on subpath must not evict pin"
    );

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}
