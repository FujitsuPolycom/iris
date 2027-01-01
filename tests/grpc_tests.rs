use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue, TE};
use http::{HeaderMap, Method, Request, Response, StatusCode, Version};
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

use iris::grpc::{
    GRPC_CONTINUATIONS_PREFIX, GRPC_STATUS_INVALID_ARGUMENT, GRPC_STATUS_NOT_FOUND,
    GRPC_STATUS_UNAVAILABLE, GRPC_STATUS_UNIMPLEMENTED, GrpcFramePeek, HEADER_IRIS_CONTINUATION_ID,
    HEADER_IRIS_MODEL, peek_append_parent_id, peek_append_response_id, peek_continuation_id,
    peek_create_response_id, peek_grpc_frame, peek_session_start_parent_id,
    peek_session_turn_completed_id, percent_encode_grpc_message,
};
use iris::metrics::FlareMetrics;
use iris::proxy::{
    HEADER_REQUEST_ID, HEADER_ROUTER_BACKEND, HEADER_ROUTER_REASON, ProxyConfig, ProxyState,
    serve_with_admin,
};
use iris::router::{Router, RouterConfig, parse_backend_spec, parse_model_alias};

// ---- Minimal protobuf + 5-byte gRPC frame encoders for test fixtures ----

fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
            out.push(byte);
        } else {
            out.push(byte);
            break;
        }
    }
}

fn encode_len_field(field_num: u32, payload: &[u8], out: &mut Vec<u8>) {
    let key = (u64::from(field_num) << 3) | 2;
    encode_varint(key, out);
    encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
    let key = u64::from(field_num) << 3;
    encode_varint(key, out);
    encode_varint(val, out);
}

fn encode_grpc_frame(compressed: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(compressed);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn encode_continuation_info(id: &str) -> Vec<u8> {
    let mut msg = Vec::new();
    encode_len_field(1, id.as_bytes(), &mut msg);
    encode_varint_field(3, 128, &mut msg);
    msg
}

fn encode_append_header_req(parent_id: &str) -> Vec<u8> {
    let mut header = Vec::new();
    encode_len_field(1, parent_id.as_bytes(), &mut header);
    encode_varint_field(2, 5, &mut header); // ROLE_TOOL
    let mut req = Vec::new();
    encode_len_field(1, &header, &mut req);
    req
}

fn encode_append_chunk_req(text: &str) -> Vec<u8> {
    let mut chunk = Vec::new();
    encode_len_field(1, text.as_bytes(), &mut chunk);
    let mut req = Vec::new();
    encode_len_field(2, &chunk, &mut req);
    req
}

fn encode_append_resp(new_id: &str) -> Vec<u8> {
    let info = encode_continuation_info(new_id);
    let mut resp = Vec::new();
    encode_len_field(1, &info, &mut resp);
    encode_varint_field(2, 64, &mut resp);
    resp
}

fn encode_session_start_turn(parent_id: Option<&str>) -> Vec<u8> {
    let mut start = Vec::new();
    if let Some(pid) = parent_id {
        encode_len_field(1, pid.as_bytes(), &mut start);
    }
    let mut ev = Vec::new();
    encode_len_field(1, &start, &mut ev);
    ev
}

fn encode_session_turn_completed(new_id: &str) -> Vec<u8> {
    let info = encode_continuation_info(new_id);
    let mut completed = Vec::new();
    encode_len_field(1, &info, &mut completed);
    encode_len_field(2, b"stop", &mut completed);
    let mut ev = Vec::new();
    encode_varint_field(1, 2, &mut ev); // sequence = 2
    encode_len_field(6, &completed, &mut ev); // TurnCompleted = field 6
    ev
}

// ---- Unit tests for gRPC framing, protobuf wire peeker, and percent-encoding ----

#[test]
fn grpc_frame_peeker_and_protobuf_wire_extractors_handle_valid_and_hostile_inputs() {
    // 5-byte gRPC frame peeking.
    assert_eq!(peek_grpc_frame(&[0, 0, 0, 0]), None);
    let empty = encode_grpc_frame(0, &[]);
    assert_eq!(
        peek_grpc_frame(&empty),
        Some(GrpcFramePeek::Uncompressed(&[]))
    );
    let compressed = encode_grpc_frame(1, b"abc");
    assert_eq!(
        peek_grpc_frame(&compressed),
        Some(GrpcFramePeek::Compressed)
    );
    let bad_flag = encode_grpc_frame(2, b"abc");
    assert_eq!(peek_grpc_frame(&bad_flag), None);
    let truncated = vec![0, 0, 0, 0, 10, 1, 2, 3];
    assert_eq!(peek_grpc_frame(&truncated), None);

    // Direct continuation_id (skipping fixed64, fixed32, varint, and unknown len fields).
    let mut direct = Vec::new();
    // field 2 fixed64 (wire type 1)
    encode_varint((2 << 3) | 1, &mut direct);
    direct.extend_from_slice(&42u64.to_le_bytes());
    // field 3 fixed32 (wire type 5)
    encode_varint((3 << 3) | 5, &mut direct);
    direct.extend_from_slice(&7u32.to_le_bytes());
    // field 1 continuation_id
    encode_len_field(1, b"cont_alpha_1", &mut direct);
    assert_eq!(
        peek_continuation_id(&direct).as_deref(),
        Some("cont_alpha_1")
    );
    assert_eq!(
        peek_create_response_id(&direct).as_deref(),
        Some("cont_alpha_1")
    );

    // Wrapped CreateContinuation response fallback (field 1 -> field 1).
    let wrapped = encode_append_resp("cont_wrapped_2");
    assert_eq!(
        peek_create_response_id(&wrapped).as_deref(),
        Some("cont_wrapped_2")
    );
    assert_eq!(
        peek_append_response_id(&wrapped).as_deref(),
        Some("cont_wrapped_2")
    );

    // Append parent & Session StartTurn / TurnCompleted.
    let append_req = encode_append_header_req("cont_parent_3");
    assert_eq!(
        peek_append_parent_id(&append_req).as_deref(),
        Some("cont_parent_3")
    );
    let root_turn = encode_session_start_turn(None);
    assert_eq!(peek_session_start_parent_id(&root_turn), None);
    let child_turn = encode_session_start_turn(Some("cont_parent_4"));
    assert_eq!(
        peek_session_start_parent_id(&child_turn).as_deref(),
        Some("cont_parent_4")
    );
    let completed = encode_session_turn_completed("cont_done_5");
    assert_eq!(
        peek_session_turn_completed_id(&completed).as_deref(),
        Some("cont_done_5")
    );

    // Hostile / malformed wire inputs fail closed cleanly without panicking.
    let mut bad_id = Vec::new();
    encode_len_field(1, b"../escape", &mut bad_id);
    assert_eq!(peek_continuation_id(&bad_id), None);
    let bad_varint = [0x80u8; 11];
    assert_eq!(peek_continuation_id(&bad_varint), None);
    let bad_wire_type = [((1u8 << 3) | 3), 0x01];
    assert_eq!(peek_continuation_id(&bad_wire_type), None);
    let field_zero = [0x02, 0x01, b'a'];
    assert_eq!(peek_continuation_id(&field_zero), None);

    // Percent-encoding per gRPC PROTOCOL-HTTP2.
    assert_eq!(
        percent_encode_grpc_message("hello world 100%\n"),
        "hello%20world%20100%25%0A"
    );
}

// ---- Streaming body helper supporting DATA + TRAILERS for mock H2 server & bidi client ----

enum FrameItem {
    Data(Bytes),
    Trailers(HeaderMap),
}

struct FrameChannelBody {
    rx: mpsc::Receiver<FrameItem>,
}

impl Body for FrameChannelBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(FrameItem::Data(b))) => Poll::Ready(Some(Ok(Frame::data(b)))),
            Poll::Ready(Some(FrameItem::Trailers(t))) => Poll::Ready(Some(Ok(Frame::trailers(t)))),
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

enum MockRespBody {
    Empty,
    Channel(FrameChannelBody),
}

impl Body for MockRespBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut *self {
            Self::Empty => Poll::Ready(None),
            Self::Channel(ch) => Pin::new(ch).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

struct MockH2Backend {
    addr: SocketAddr,
    alive: Arc<AtomicBool>,
    append_chunks_received: Arc<AtomicUsize>,
    session_frames_received: Arc<AtomicUsize>,
    last_grpc_headers: Arc<Mutex<Vec<(String, String)>>>,
    shutdown: Arc<Notify>,
}

impl MockH2Backend {
    async fn start(name: &str, model_id: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let alive = Arc::new(AtomicBool::new(true));
        let create_seq = Arc::new(AtomicUsize::new(0));
        let append_chunks_received = Arc::new(AtomicUsize::new(0));
        let session_frames_received = Arc::new(AtomicUsize::new(0));
        let last_grpc_headers = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(Notify::new());

        let name = name.to_owned();
        let model_id = model_id.to_owned();
        let alive_c = Arc::clone(&alive);
        let seq_c = Arc::clone(&create_seq);
        let append_c = Arc::clone(&append_chunks_received);
        let session_c = Arc::clone(&session_frames_received);
        let hdrs_c = Arc::clone(&last_grpc_headers);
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
                        let seq = Arc::clone(&seq_c);
                        let append = Arc::clone(&append_c);
                        let session = Arc::clone(&session_c);
                        let hdrs = Arc::clone(&hdrs_c);
                        let shut = Arc::clone(&shut_c);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let name = name.clone();
                                let model_id = model_id.clone();
                                let seq = Arc::clone(&seq);
                                let append = Arc::clone(&append);
                                let session = Arc::clone(&session);
                                let hdrs = Arc::clone(&hdrs);
                                async move {
                                    let path = req.uri().path().to_owned();
                                    let (tx, rx) = mpsc::channel::<FrameItem>(16);

                                    if path == "/metrics" {
                                        let _ = tx.send(FrameItem::Data(Bytes::from(
                                            "# TYPE flare_active_requests gauge\nflare_active_requests 0\n\
                                             # TYPE flare_free_request_slots gauge\nflare_free_request_slots 16\n\
                                             # TYPE flare_uptime_seconds gauge\nflare_uptime_seconds 500\n",
                                        ))).await;
                                        return Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, "text/plain")
                                                .body(MockRespBody::Channel(FrameChannelBody { rx }))
                                                .unwrap(),
                                        );
                                    }
                                    if path == "/v1/models" {
                                        let payload = serde_json::json!({
                                            "object": "list",
                                            "data": [{ "id": model_id, "object": "model" }]
                                        });
                                        let _ = tx
                                            .send(FrameItem::Data(Bytes::from(
                                                serde_json::to_vec(&payload).unwrap(),
                                            )))
                                            .await;
                                        return Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(MockRespBody::Channel(FrameChannelBody { rx }))
                                            .unwrap());
                                    }
                                    if path == "/v1/chat/completions" {
                                        let _ = req.into_body().collect().await;
                                        let _ = tx
                                            .send(FrameItem::Data(Bytes::from(format!(
                                                "{{\"backend\":\"{name}\"}}"
                                            ))))
                                            .await;
                                        return Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/json")
                                            .body(MockRespBody::Channel(FrameChannelBody { rx }))
                                            .unwrap());
                                    }

                                    if let Ok(mut guard) = hdrs.lock() {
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
                                    let test_mode = req
                                        .headers()
                                        .get("x-test-mode")
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("")
                                        .to_owned();
                                    if test_mode == "trailers-only-err" {
                                        let _ = req.into_body().collect().await;
                                        return Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, "application/grpc")
                                            .header("grpc-status", "7")
                                            .header("grpc-message", "permission%20denied")
                                            .body(MockRespBody::Empty)
                                            .unwrap());
                                    }

                                    let method = path
                                        .strip_prefix(GRPC_CONTINUATIONS_PREFIX)
                                        .unwrap_or("")
                                        .to_owned();
                                    let mut body = req.into_body();
                                    let mut ok_trailers = HeaderMap::new();
                                    ok_trailers.insert(
                                        HeaderName::from_static("grpc-status"),
                                        HeaderValue::from_static("0"),
                                    );

                                    match method.as_str() {
                                        "GetCapabilities" => {
                                            let _ = body.collect().await;
                                            let mut msg = Vec::new();
                                            encode_len_field(1, model_id.as_bytes(), &mut msg);
                                            let _ = tx
                                                .send(FrameItem::Data(Bytes::from(encode_grpc_frame(
                                                    0, &msg,
                                                ))))
                                                .await;
                                            let _ = tx.send(FrameItem::Trailers(ok_trailers)).await;
                                        }
                                        "CreateContinuation" => {
                                            let _ = body.collect().await;
                                            let n = seq.fetch_add(1, Ordering::AcqRel) + 1;
                                            let cid = format!("cont_{name}_{n}");
                                            let msg = encode_continuation_info(&cid);
                                            let _ = tx
                                                .send(FrameItem::Data(Bytes::from(encode_grpc_frame(
                                                    0, &msg,
                                                ))))
                                                .await;
                                            let _ = tx.send(FrameItem::Trailers(ok_trailers)).await;
                                        }
                                        "GetContinuation" => {
                                            let collected =
                                                body.collect().await.unwrap().to_bytes();
                                            let cid = match peek_grpc_frame(&collected) {
                                                Some(GrpcFramePeek::Uncompressed(m)) => {
                                                    peek_continuation_id(m).unwrap_or_default()
                                                }
                                                _ => String::new(),
                                            };
                                            let msg = encode_continuation_info(&cid);
                                            let _ = tx
                                                .send(FrameItem::Data(Bytes::from(encode_grpc_frame(
                                                    0, &msg,
                                                ))))
                                                .await;
                                            let _ = tx.send(FrameItem::Trailers(ok_trailers)).await;
                                        }
                                        "DeleteContinuation" => {
                                            let _ = body.collect().await;
                                            let mut msg = Vec::new();
                                            encode_varint_field(1, 1, &mut msg); // deleted = true
                                            let _ = tx
                                                .send(FrameItem::Data(Bytes::from(encode_grpc_frame(
                                                    0, &msg,
                                                ))))
                                                .await;
                                            let _ = tx.send(FrameItem::Trailers(ok_trailers)).await;
                                        }
                                        "Append" => {
                                            let collected =
                                                body.collect().await.unwrap().to_bytes();
                                            // Count total 5-byte gRPC frames received (1 header + N chunks).
                                            let mut pos = 0usize;
                                            let mut frames = 0usize;
                                            while pos + 5 <= collected.len() {
                                                let len = u32::from_be_bytes([
                                                    collected[pos + 1],
                                                    collected[pos + 2],
                                                    collected[pos + 3],
                                                    collected[pos + 4],
                                                ])
                                                    as usize;
                                                pos += 5 + len;
                                                frames += 1;
                                            }
                                            append.fetch_add(frames, Ordering::AcqRel);
                                            let n = seq.fetch_add(1, Ordering::AcqRel) + 1;
                                            let cid = format!("cont_{name}_app_{n}");
                                            let msg = encode_append_resp(&cid);
                                            let _ = tx
                                                .send(FrameItem::Data(Bytes::from(encode_grpc_frame(
                                                    0, &msg,
                                                ))))
                                                .await;
                                            let _ = tx.send(FrameItem::Trailers(ok_trailers)).await;
                                        }
                                        "Session" => {
                                            // True full-duplex bidirectional streaming: emit a
                                            // TurnCompleted event for every incoming client frame
                                            // BEFORE the client closes the request stream!
                                            tokio::spawn(async move {
                                                let mut buf = Vec::new();
                                                while let Some(Ok(frame)) = body.frame().await {
                                                    if let Some(data) = frame.data_ref() {
                                                        buf.extend_from_slice(data);
                                                        while buf.len() >= 5 {
                                                            let len = u32::from_be_bytes([
                                                                buf[1], buf[2], buf[3], buf[4],
                                                            ])
                                                                as usize;
                                                            if buf.len() < 5 + len {
                                                                break;
                                                            }
                                                            buf.drain(..5 + len);
                                                            let turn_num = session
                                                                .fetch_add(1, Ordering::AcqRel)
                                                                + 1;
                                                            let cid =
                                                                format!("cont_{name}_sess_{turn_num}");
                                                            let ev =
                                                                encode_session_turn_completed(&cid);
                                                            if tx
                                                                .send(FrameItem::Data(Bytes::from(
                                                                    encode_grpc_frame(0, &ev),
                                                                )))
                                                                .await
                                                                .is_err()
                                                            {
                                                                return;
                                                            }
                                                        }
                                                    }
                                                }
                                                let _ =
                                                    tx.send(FrameItem::Trailers(ok_trailers)).await;
                                            });
                                        }
                                        _ => {
                                            let mut err_trailers = HeaderMap::new();
                                            err_trailers.insert(
                                                HeaderName::from_static("grpc-status"),
                                                HeaderValue::from_static("12"),
                                            );
                                            let _ =
                                                tx.send(FrameItem::Trailers(err_trailers)).await;
                                        }
                                    }

                                    Ok(Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "application/grpc")
                                        .body(MockRespBody::Channel(FrameChannelBody { rx }))
                                        .unwrap())
                                }
                            });
                            let mut builder = AutoServerBuilder::new(TokioExecutor::new());
                            builder.http2().adaptive_window(true);
                            let conn = builder.serve_connection(io, svc);
                            tokio::pin!(conn);
                            tokio::select! {
                                _ = &mut conn => {}
                                _ = shut.notified() => {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = conn.await;
                                }
                            }
                        });
                    }
                }
            }
        });

        Self {
            addr,
            alive,
            append_chunks_received,
            session_frames_received,
            last_grpc_headers,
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

async fn collect_grpc_response(
    resp: Response<Incoming>,
) -> (StatusCode, HeaderMap, Bytes, Option<HeaderMap>) {
    let status = resp.status();
    let headers = resp.headers().clone();
    let collected = resp.into_body().collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    let bytes = collected.to_bytes();
    (status, headers, bytes, trailers)
}

fn grpc_status_from(headers: &HeaderMap, trailers: Option<&HeaderMap>) -> Option<String> {
    trailers
        .and_then(|t| t.get("grpc-status"))
        .or_else(|| headers.get("grpc-status"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned())
}

#[tokio::test]
async fn integration_h2c_continuations_full_lifecycle_bidi_drain_restart_and_failover() {
    let b0 = MockH2Backend::start("pair-a", "Model-A").await;
    let b1 = MockH2Backend::start("pair-b", "Model-B").await;

    let specs = vec![
        parse_backend_spec(&format!("pair-a={}", b0.url()), 0).unwrap(),
        parse_backend_spec(&format!("pair-b={}", b1.url()), 1).unwrap(),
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
    let addr = main_listener.local_addr().unwrap();
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    let shutdown = Arc::new(Notify::new());
    let shut_srv = Arc::clone(&shutdown);
    let state_srv = Arc::clone(&state);

    tokio::spawn(async move {
        let _ = serve_with_admin(
            main_listener,
            Some(admin_listener),
            state_srv,
            async move { shut_srv.notified().await },
            std::future::pending(),
        )
        .await;
    });

    let mut http1_conn = HttpConnector::new();
    http1_conn.set_nodelay(true);
    let http1_client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(http1_conn);

    let mut h2_conn = HttpConnector::new();
    h2_conn.set_nodelay(true);
    let h2_client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(h2_conn);

    // 1. Coexistence: HTTP/1.1 `/v1/chat/completions` + HTTP/2 `GetCapabilities` on same port!
    let h1_resp = http1_client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"Model-A","messages":[{"role":"user","content":"hi"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(h1_resp.status(), StatusCode::OK);
    let _ = h1_resp.into_body().collect().await.unwrap();

    // `GetCapabilities` with `x-iris-model: Model-B` targets pair-b!
    let cap_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetCapabilities"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .header(HEADER_IRIS_MODEL, "Model-B")
        .header(HEADER_REQUEST_ID, "grpc-cap-1")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &[]))))
        .unwrap();
    let (st, hdrs, _body, trailers) =
        collect_grpc_response(h2_client.request(cap_req).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    assert_eq!(hdrs.get(HEADER_REQUEST_ID).unwrap(), "grpc-cap-1");

    // 2. `CreateContinuation` lands on pair-a (via x-iris-model) and pins `cont_pair-a_1`.
    let create_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}CreateContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .header(HEADER_IRIS_MODEL, "Model-A")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &[]))))
        .unwrap();
    let (st, hdrs, body, trailers) =
        collect_grpc_response(h2_client.request(create_req).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    let created_id = match peek_grpc_frame(&body) {
        Some(GrpcFramePeek::Uncompressed(m)) => peek_create_response_id(m).unwrap(),
        _ => panic!("expected CreateContinuation response frame"),
    };
    assert_eq!(created_id, "cont_pair-a_1");
    assert_eq!(state.router.continuation_pins().get(&created_id), Some(0));

    // 3. `GetContinuation` pins directly to pair-a (`x-iris-reason: continuation-pin`) even
    // when pair-a has higher active load!
    let busy_a = state.router.acquire(None, 1u64 << 1).unwrap();
    let mut get_msg = Vec::new();
    encode_len_field(1, created_id.as_bytes(), &mut get_msg);
    let get_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &get_msg))))
        .unwrap();
    let (st, hdrs, _body, trailers) =
        collect_grpc_response(h2_client.request(get_req).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
    assert_eq!(hdrs.get(HEADER_ROUTER_REASON).unwrap(), "continuation-pin");
    busy_a.mark_completed();
    drop(busy_a);

    // 4. Client-streaming `Append` with split frame-1 + coalesced frame-2 + trailing chunk-3!
    {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut send_req, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake::<_, FrameChannelBody>(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let (tx, rx) = mpsc::channel::<FrameItem>(8);
        let f1 = encode_grpc_frame(0, &encode_append_header_req(&created_id));
        let f2 = encode_grpc_frame(0, &encode_append_chunk_req("stdout line 1\n"));
        let f3 = encode_grpc_frame(0, &encode_append_chunk_req("stdout line 2\n"));
        // Split frame 1 at byte 3, and coalesce tail of frame 1 + all of frame 2 in chunk 2!
        let part1 = Bytes::copy_from_slice(&f1[..3]);
        let mut part2 = Vec::from(&f1[3..]);
        part2.extend_from_slice(&f2);

        tokio::spawn(async move {
            let _ = tx.send(FrameItem::Data(part1)).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            let _ = tx.send(FrameItem::Data(Bytes::from(part2))).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            let _ = tx.send(FrameItem::Data(Bytes::from(f3))).await;
        });

        let req = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Append"))
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .body(FrameChannelBody { rx })
            .unwrap();
        let (st, hdrs, body, trailers) =
            collect_grpc_response(send_req.send_request(req).await.unwrap()).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
            Some("0")
        );
        assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-a");
        assert_eq!(hdrs.get(HEADER_ROUTER_REASON).unwrap(), "continuation-pin");
        assert_eq!(b0.append_chunks_received.load(Ordering::Acquire), 3);
        let app_id = match peek_grpc_frame(&body) {
            Some(GrpcFramePeek::Uncompressed(m)) => peek_append_response_id(m).unwrap(),
            _ => panic!("expected AppendResponse frame"),
        };
        assert_eq!(app_id, "cont_pair-a_app_2");
        assert_eq!(state.router.continuation_pins().get(&app_id), Some(0));
    }

    // 5. Full-duplex bidirectional `Session` (root turn -> live TurnCompleted pin BEFORE
    // stream closes -> Turn 2 on SAME open stream -> second pin -> trailers)!
    let sess_id_1: String;
    let sess_id_2: String;
    {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut send_req, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake::<_, FrameChannelBody>(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let (tx, rx) = mpsc::channel::<FrameItem>(8);
        // Send Turn 1 (root turn, targeting Model-B -> pair-b) while keeping `tx` OPEN!
        tx.send(FrameItem::Data(Bytes::from(encode_grpc_frame(
            0,
            &encode_session_start_turn(None),
        ))))
        .await
        .unwrap();

        let req = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Session"))
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .header(HEADER_IRIS_MODEL, "Model-B")
            .body(FrameChannelBody { rx })
            .unwrap();
        let mut resp = send_req.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");

        // Receive Turn 1's TurnCompleted frame BEFORE sending Turn 2 or closing `tx`!
        let f_turn1 = tokio::time::timeout(Duration::from_secs(2), resp.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let d1 = f_turn1.into_data().unwrap();
        sess_id_1 = match peek_grpc_frame(&d1) {
            Some(GrpcFramePeek::Uncompressed(m)) => peek_session_turn_completed_id(m).unwrap(),
            _ => panic!("expected TurnCompleted frame 1"),
        };
        assert_eq!(sess_id_1, "cont_pair-b_sess_1");
        // Pin MUST already be recorded live while the bidi stream is still open!
        assert_eq!(state.router.continuation_pins().get(&sess_id_1), Some(1));

        // Now send Turn 2 on the SAME open bidi stream and close `tx`.
        tx.send(FrameItem::Data(Bytes::from(encode_grpc_frame(
            0,
            &encode_session_start_turn(Some(&sess_id_1)),
        ))))
        .await
        .unwrap();
        drop(tx);

        let f_turn2 = tokio::time::timeout(Duration::from_secs(2), resp.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let d2 = f_turn2.into_data().unwrap();
        sess_id_2 = match peek_grpc_frame(&d2) {
            Some(GrpcFramePeek::Uncompressed(m)) => peek_session_turn_completed_id(m).unwrap(),
            _ => panic!("expected TurnCompleted frame 2"),
        };
        assert_eq!(sess_id_2, "cont_pair-b_sess_2");
        assert_eq!(state.router.continuation_pins().get(&sess_id_2), Some(1));

        // Final frame is trailing `grpc-status: 0`.
        let tail = tokio::time::timeout(Duration::from_secs(2), resp.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let tr = tail.into_trailers().expect("expected gRPC trailers");
        assert_eq!(tr.get("grpc-status").unwrap(), "0");
        assert_eq!(b1.session_frames_received.load(Ordering::Acquire), 2);
    }

    // 6. Follow-up pinned `Session` (no x-iris-model!) pins to pair-b via `parent_continuation_id`.
    {
        let pinned_sess_req = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Session"))
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .body(Full::new(Bytes::from(encode_grpc_frame(
                0,
                &encode_session_start_turn(Some(&sess_id_1)),
            ))))
            .unwrap();
        let (st, hdrs, _body, trailers) =
            collect_grpc_response(h2_client.request(pinned_sess_req).await.unwrap()).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
            Some("0")
        );
        assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
        assert_eq!(hdrs.get(HEADER_ROUTER_REASON).unwrap(), "continuation-pin");
    }

    // 7. Draining pair-b: `GetContinuation` still reaches draining pair-b, while `Append` /
    // pinned `Session` return gRPC `UNAVAILABLE` (14) instead of routing new turns onto it.
    state
        .router
        .set_backend_draining("pair-b", true, false)
        .unwrap();
    let mut get_b = Vec::new();
    encode_len_field(1, sess_id_1.as_bytes(), &mut get_b);
    let get_draining = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &get_b))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(get_draining).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");

    let append_draining = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Append"))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(
            0,
            &encode_append_header_req(&sess_id_1),
        ))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(append_draining).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_UNAVAILABLE.to_string().as_str())
    );

    // 8. `DeleteContinuation` succeeds on live draining pair-b and evicts `sess_id_1`.
    let del_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}DeleteContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &get_b))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(del_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    assert_eq!(state.router.continuation_pins().get(&sess_id_1), None);
    state
        .router
        .set_backend_draining("pair-b", false, false)
        .unwrap();

    // 9. Unknown continuation ID -> `NOT_FOUND` (5), unknown RPC -> `UNIMPLEMENTED` (12),
    // GET method -> `INVALID_ARGUMENT` (3), and admin listener -> HTTP 404.
    let mut missing_msg = Vec::new();
    encode_len_field(1, b"cont_does_not_exist", &mut missing_msg);
    let nf_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &missing_msg))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(nf_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_NOT_FOUND.to_string().as_str())
    );

    let unimpl_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}BogusMethod"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(unimpl_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_UNIMPLEMENTED.to_string().as_str())
    );

    let bad_method = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetCapabilities"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(bad_method).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_INVALID_ARGUMENT.to_string().as_str())
    );

    let admin_grpc = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{admin_addr}{GRPC_CONTINUATIONS_PREFIX}GetCapabilities"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (admin_st, _, _, _) =
        collect_grpc_response(h2_client.request(admin_grpc).await.unwrap()).await;
    assert_eq!(admin_st, StatusCode::NOT_FOUND);

    // 10. Restart on pair-a clears pair-a's continuation pins while preserving pair-b's `sess_id_2`.
    state.router.on_backend_restarted(0);
    assert_eq!(state.router.continuation_pins().get(&created_id), None);
    assert_eq!(
        state.router.continuation_pins().get("cont_pair-a_app_2"),
        None
    );
    assert_eq!(state.router.continuation_pins().get(&sess_id_2), Some(1));

    // Metrics & status expose continuation-pin counters and LRU entries.
    let prom = state.router.render_prometheus_metrics();
    assert!(prom.contains("iris_continuation_pins_total{backend=\"pair-a\"} 2\n"));
    assert!(prom.contains("iris_continuation_pins_total{backend=\"pair-b\"} 3\n"));
    assert!(
        prom.contains("iris_requests_total{backend=\"pair-a\",reason=\"continuation-pin\"} 2\n")
    );
    assert!(prom.contains("iris_continuation_pin_lru_entries "));
    let st_json = state.router.status_json();
    assert!(st_json["total_continuation_pins"].as_u64().unwrap() >= 5);

    // 11. Pre-connect failover: kill pair-a completely; unpinned root `Session` and
    // `GetCapabilities` fail over cleanly to healthy pair-b!
    b0.stop();
    tokio::time::sleep(Duration::from_millis(40)).await;

    let fo_cap = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetCapabilities"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &[]))))
        .unwrap();
    let (st, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(fo_cap).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");

    let fo_sess = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Session"))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(
            0,
            &encode_session_start_turn(None),
        ))))
        .unwrap();
    let (st, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(fo_sess).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");

    // Zero inflight leak check after all unary + streaming + bidi RPCs finish.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(state.router.backends()[0].inflight_requests(), 0);
    assert_eq!(state.router.backends()[1].inflight_requests(), 0);

    shutdown.notify_waiters();
    b1.stop();
}

#[tokio::test]
async fn integration_h2c_cold_review_regressions_root_append_trailers_only_sleeping_and_open_then_send()
 {
    let b0 = MockH2Backend::start("pair-a", "Model-A").await;
    let b1 = MockH2Backend::start("pair-b", "Model-B").await;

    let specs = vec![
        parse_backend_spec(&format!("pair-a={}", b0.url()), 0).unwrap(),
        parse_backend_spec(&format!("pair-b={}", b1.url()), 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            aliases: vec![parse_model_alias("alias-b=Model-B").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..Default::default()
        },
    );
    state.poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(Notify::new());
    let shut_srv = Arc::clone(&shutdown);
    let state_srv = Arc::clone(&state);
    tokio::spawn(async move {
        let _ = serve_with_admin(
            listener,
            None,
            state_srv,
            async move { shut_srv.notified().await },
            std::future::pending(),
        )
        .await;
    });

    let mut h2_conn = HttpConnector::new();
    h2_conn.set_nodelay(true);
    let h2_client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(h2_conn);

    // 1. [H1] Valid root `Append` (empty `parent_continuation_id`) routes via `x-iris-model`
    // (including `--alias`!) and pins the returned continuation ID.
    // Also verify `Origin`/`Sec-Fetch-*` are stripped and `grpc-accept-encoding: identity` forced.
    let root_append_header = encode_append_header_req("");
    let root_append = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Append"))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .header(HEADER_IRIS_MODEL, "alias-b")
        .header("origin", "https://browser.example.test")
        .header("sec-fetch-site", "cross-site")
        .header("grpc-accept-encoding", "identity,gzip,deflate")
        .body(Full::new(Bytes::from(encode_grpc_frame(
            0,
            &root_append_header,
        ))))
        .unwrap();
    let (st, hdrs, body, trailers) =
        collect_grpc_response(h2_client.request(root_append).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    let root_app_id = match peek_grpc_frame(&body) {
        Some(GrpcFramePeek::Uncompressed(m)) => peek_append_response_id(m).unwrap(),
        _ => panic!("expected root AppendResponse"),
    };
    assert_eq!(state.router.continuation_pins().get(&root_app_id), Some(1));
    let seen_b1 = b1.last_grpc_headers.lock().unwrap().clone();
    assert!(!seen_b1.iter().any(|(k, _)| k == "origin"));
    assert!(!seen_b1.iter().any(|(k, _)| k.starts_with("sec-fetch-")));
    assert!(
        seen_b1
            .iter()
            .any(|(k, v)| k == "grpc-accept-encoding" && v == "identity")
    );

    // 2. [H2] Trailers-Only (`END_STREAM=1`) upstream gRPC error must NOT increment `aborts_total`.
    let aborts_before = state.router.backends()[0]
        .aborts_total
        .load(Ordering::Relaxed);
    let to_err = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetCapabilities"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .header(HEADER_IRIS_MODEL, "Model-A")
        .header("x-test-mode", "trailers-only-err")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &[]))))
        .unwrap();
    let (st, hdrs, body, trailers) =
        collect_grpc_response(h2_client.request(to_err).await.unwrap()).await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("7")
    );
    assert_eq!(
        state.router.backends()[0]
            .aborts_total
            .load(Ordering::Relaxed),
        aborts_before,
        "Trailers-Only gRPC error must not increment aborts_total"
    );

    // 3. [H3] Pinned `Append` on a `Sleeping` replica still routes to that replica even while
    // a peer replica is `Healthy` (Helios wakes sleeping owners on Append/Session).
    state.router.backends()[1]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            sleeping: true,
            free_request_slots: 16,
            ..Default::default()
        });
    let wake_append = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Append"))
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(Bytes::from(encode_grpc_frame(
            0,
            &encode_append_header_req(&root_app_id),
        ))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(wake_append).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some("0")
    );
    assert_eq!(hdrs.get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
    assert_eq!(hdrs.get(HEADER_ROUTER_REASON).unwrap(), "continuation-pin");
    state.router.backends()[1]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            sleeping: false,
            free_request_slots: 16,
            ..Default::default()
        });

    // 4. [M2] Whitespace-padded `DeleteContinuation(" <id> ")` fails with `INVALID_ARGUMENT`
    // and MUST NOT evict the live pin `<id>`.
    let mut padded_del = Vec::new();
    encode_len_field(1, format!(" {root_app_id} ").as_bytes(), &mut padded_del);
    let pad_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}DeleteContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &padded_del))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(pad_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_INVALID_ARGUMENT.to_string().as_str())
    );
    assert_eq!(
        state.router.continuation_pins().get(&root_app_id),
        Some(1),
        "whitespace-padded DeleteContinuation must not evict live pin"
    );

    // 5. [M3] Compressed client frame (`flag == 1`) on multi-backend cluster returns `UNIMPLEMENTED` (12),
    // and [L1]/[L3] invalid flag (`flag == 2`) and malformed protobuf wire bytes return `INVALID_ARGUMENT` (3).
    let comp_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::from(encode_grpc_frame(1, b"gzipped"))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(comp_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_UNIMPLEMENTED.to_string().as_str())
    );

    let bad_flag_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Append"))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::from(encode_grpc_frame(2, b"junk"))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(bad_flag_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_INVALID_ARGUMENT.to_string().as_str())
    );

    let bad_wire_req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{addr}{GRPC_CONTINUATIONS_PREFIX}GetContinuation"
        ))
        .header(CONTENT_TYPE, "application/grpc")
        .body(Full::new(Bytes::from(encode_grpc_frame(0, &[0x0B, 0x01]))))
        .unwrap();
    let (_, hdrs, _, trailers) =
        collect_grpc_response(h2_client.request(bad_wire_req).await.unwrap()).await;
    assert_eq!(
        grpc_status_from(&hdrs, trailers.as_ref()).as_deref(),
        Some(GRPC_STATUS_INVALID_ARGUMENT.to_string().as_str())
    );

    // 6. [M4] Multi-backend open-then-send `Session` via `x-iris-continuation-id`:
    // Client awaits response HEADERS *before* sending Frame 1 -> zero 30s deadlock!
    {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut send_req, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake::<_, FrameChannelBody>(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let (tx, rx) = mpsc::channel::<FrameItem>(4);
        let req = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{addr}{GRPC_CONTINUATIONS_PREFIX}Session"))
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .header(HEADER_IRIS_CONTINUATION_ID, &root_app_id)
            .body(FrameChannelBody { rx })
            .unwrap();

        // Await response HEADERS BEFORE sending any client frame!
        let mut resp = tokio::time::timeout(Duration::from_secs(2), send_req.send_request(req))
            .await
            .expect("open-then-send Session must receive headers without waiting for Frame 1")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "pair-b");
        assert_eq!(
            resp.headers().get(HEADER_ROUTER_REASON).unwrap(),
            "continuation-pin"
        );

        // Now send Frame 1 after stream is open and verify response completes cleanly.
        tx.send(FrameItem::Data(Bytes::from(encode_grpc_frame(
            0,
            &encode_session_start_turn(Some(&root_app_id)),
        ))))
        .await
        .unwrap();
        drop(tx);
        let f = tokio::time::timeout(Duration::from_secs(2), resp.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(f.into_data().is_ok());
    }

    // 7. [M4] Single-backend open-then-send `Session` (no metadata header needed!).
    {
        let single_router = Router::new(
            vec![parse_backend_spec(&format!("solo={}", b0.url()), 0).unwrap()],
            RouterConfig::default(),
        )
        .unwrap();
        let single_state = ProxyState::new(
            single_router,
            ProxyConfig {
                metrics_interval: Duration::ZERO,
                ..Default::default()
            },
        );
        let sl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let saddr = sl.local_addr().unwrap();
        let sshut = Arc::new(Notify::new());
        let sshut_c = Arc::clone(&sshut);
        tokio::spawn(async move {
            let _ = serve_with_admin(
                sl,
                None,
                single_state,
                async move { sshut_c.notified().await },
                std::future::pending(),
            )
            .await;
        });

        let tcp = TcpStream::connect(saddr).await.unwrap();
        let (mut send_req, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake::<_, FrameChannelBody>(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let (tx, rx) = mpsc::channel::<FrameItem>(4);
        let req = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{saddr}{GRPC_CONTINUATIONS_PREFIX}Session"))
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .body(FrameChannelBody { rx })
            .unwrap();
        let resp = tokio::time::timeout(Duration::from_secs(2), send_req.send_request(req))
            .await
            .expect("single-backend open-then-send Session must not deadlock")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        tx.send(FrameItem::Data(Bytes::from(encode_grpc_frame(
            0,
            &encode_session_start_turn(None),
        ))))
        .await
        .unwrap();
        drop(tx);
        let _ = resp.into_body().collect().await.unwrap();
        sshut.notify_waiters();
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(state.router.backends()[0].inflight_requests(), 0);
    assert_eq!(state.router.backends()[1].inflight_requests(), 0);

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}
