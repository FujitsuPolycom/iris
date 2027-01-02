use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue, TE};
use http::{HeaderMap, Method, Request, Response, StatusCode, Version};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::TcpStream;

use crate::prefix::{PrefixAnalysis, is_valid_response_id};
use crate::proxy::{
    HEADER_PRIORITY, HEADER_REQUEST_ID, HEADER_ROUTER_BACKEND, HEADER_ROUTER_REASON, ProxyBody,
    ProxyState, attach_request_id, collect_connection_headers, parse_priority_header,
};
use crate::router::{AcquireMode, AcquireOutcome, RequestLease, RequestPriority, Router};

/// gRPC service path prefix for HyperFlare's native `flare code` continuation service
/// (`helios/proto/continuations.proto`).
pub const GRPC_CONTINUATIONS_PREFIX: &str = "/flare.continuations.v1.ContinuationService/";

/// Optional gRPC request metadata header to select a specific model/alias on unpinned RPCs.
pub const HEADER_IRIS_MODEL: &str = "x-iris-model";
/// Optional gRPC request metadata header to supply `parent_continuation_id` ahead of Frame 1
/// (enables open-then-send bidirectional `Session` streams on multi-backend clusters).
pub const HEADER_IRIS_CONTINUATION_ID: &str = "x-iris-continuation-id";

/// HTTP/2 server limits to bound per-connection memory and stream fan-out.
pub const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
pub const HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;

/// Bounded buffer limit for unary gRPC bodies and initial frame-1 peeking on streaming RPCs.
const MAX_GRPC_FIRST_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Timeout waiting for a unary gRPC body or frame 1 of a streaming RPC.
const GRPC_INITIAL_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Bounded per-frame tap limit when sniffing downstream gRPC metadata frames.
const MAX_TAP_FRAME_BYTES: usize = 16 * 1024 * 1024;

// Standard gRPC status codes (gRPC over HTTP/2 PROTOCOL-HTTP2).
pub const GRPC_STATUS_INVALID_ARGUMENT: u8 = 3;
pub const GRPC_STATUS_DEADLINE_EXCEEDED: u8 = 4;
pub const GRPC_STATUS_NOT_FOUND: u8 = 5;
pub const GRPC_STATUS_RESOURCE_EXHAUSTED: u8 = 8;
pub const GRPC_STATUS_UNIMPLEMENTED: u8 = 12;
pub const GRPC_STATUS_INTERNAL: u8 = 13;
pub const GRPC_STATUS_UNAVAILABLE: u8 = 14;

/// Supported `flare.continuations.v1.ContinuationService` RPC methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuationRpc {
    GetCapabilities,
    CreateContinuation,
    GetContinuation,
    DeleteContinuation,
    Append,
    Session,
}

impl ContinuationRpc {
    pub fn from_method(method: &str) -> Option<Self> {
        match method {
            "GetCapabilities" => Some(Self::GetCapabilities),
            "CreateContinuation" => Some(Self::CreateContinuation),
            "GetContinuation" => Some(Self::GetContinuation),
            "DeleteContinuation" => Some(Self::DeleteContinuation),
            "Append" => Some(Self::Append),
            "Session" => Some(Self::Session),
            _ => None,
        }
    }

    pub fn is_streaming(self) -> bool {
        matches!(self, Self::Append | Self::Session)
    }

    fn allows_draining_pin(self) -> bool {
        matches!(self, Self::GetContinuation | Self::DeleteContinuation)
    }
}

/// Bounds-checked view of the first 5-byte gRPC length-prefixed frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcFramePeek<'a> {
    Uncompressed(&'a [u8]),
    Compressed,
}

/// Inspect the first gRPC 5-byte length-prefixed frame without copying.
/// Returns `None` if truncated or if the compression flag is invalid (`> 1`).
pub fn peek_grpc_frame(frame: &[u8]) -> Option<GrpcFramePeek<'_>> {
    if frame.len() < 5 {
        return None;
    }
    let compressed = frame[0];
    let len = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let end = 5usize.checked_add(len)?;
    if frame.len() < end {
        return None;
    }
    match compressed {
        0 => Some(GrpcFramePeek::Uncompressed(&frame[5..end])),
        1 => Some(GrpcFramePeek::Compressed),
        _ => None,
    }
}

/// Decode a standard unsigned protobuf base-128 varint (at most 10 bytes).
fn read_varint(buf: &[u8], mut pos: usize) -> Option<(u64, usize)> {
    let mut val = 0u64;
    for shift in 0..10u32 {
        let byte = *buf.get(pos)?;
        pos += 1;
        if shift == 9 && byte > 1 {
            return None;
        }
        val |= u64::from(byte & 0x7f) << (shift * 7);
        if (byte & 0x80) == 0 {
            return Some((val, pos));
        }
    }
    None
}

/// Walk wire fields in a protobuf message, invoking `on_len_field` for every length-delimited
/// (wire type 2) occurrence matching `target_field`. Rejects malformed wire types or bounds.
fn visit_len_fields<'a, F>(msg: &'a [u8], target_field: u32, mut on_len_field: F) -> bool
where
    F: FnMut(&'a [u8]),
{
    let mut pos = 0usize;
    while pos < msg.len() {
        let Some((key, next)) = read_varint(msg, pos) else {
            return false;
        };
        pos = next;
        let field_num = key >> 3;
        let wire_type = (key & 0x07) as u8;
        if field_num == 0 || field_num > u64::from(u32::MAX) {
            return false;
        }
        match wire_type {
            0 => {
                let Some((_, next)) = read_varint(msg, pos) else {
                    return false;
                };
                pos = next;
            }
            1 => {
                let Some(end) = pos.checked_add(8) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                pos = end;
            }
            2 => {
                let Some((len_u64, next)) = read_varint(msg, pos) else {
                    return false;
                };
                let Ok(len) = usize::try_from(len_u64) else {
                    return false;
                };
                let Some(end) = next.checked_add(len) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                if field_num as u32 == target_field {
                    on_len_field(&msg[next..end]);
                }
                pos = end;
            }
            5 => {
                let Some(end) = pos.checked_add(4) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                pos = end;
            }
            _ => return false,
        }
    }
    true
}

fn try_peek_string_field(msg: &[u8], field_num: u32) -> Result<Option<String>, ()> {
    let mut found: Option<&[u8]> = None;
    if !visit_len_fields(msg, field_num, |slice| {
        found = Some(slice);
    }) {
        return Err(());
    }
    let Some(slice) = found else {
        return Ok(None);
    };
    let s = std::str::from_utf8(slice).map_err(|_| ())?;
    if s.is_empty() {
        Ok(None)
    } else {
        Ok(Some(s.to_owned()))
    }
}

fn try_peek_continuation_id(msg: &[u8]) -> Result<Option<String>, ()> {
    let Some(id) = try_peek_string_field(msg, 1)? else {
        return Ok(None);
    };
    if is_valid_response_id(&id) {
        Ok(Some(id))
    } else {
        Err(())
    }
}

fn try_peek_append_parent_id(msg: &[u8]) -> Result<Option<String>, ()> {
    let mut found: Result<Option<String>, ()> = Ok(None);
    if !visit_len_fields(msg, 1, |header| {
        if found.is_ok() {
            match try_peek_continuation_id(header) {
                Ok(Some(id)) => found = Ok(Some(id)),
                Ok(None) => {}
                Err(()) => found = Err(()),
            }
        }
    }) {
        return Err(());
    }
    found
}

fn try_peek_session_start_parent_id(msg: &[u8]) -> Result<Option<String>, ()> {
    let mut found: Result<Option<String>, ()> = Ok(None);
    if !visit_len_fields(msg, 1, |start_turn| {
        if found.is_ok() {
            match try_peek_continuation_id(start_turn) {
                Ok(Some(id)) => found = Ok(Some(id)),
                Ok(None) => {}
                Err(()) => found = Err(()),
            }
        }
    }) {
        return Err(());
    }
    found
}

/// Peek direct field `1` (`continuation_id`) from `GetContinuationRequest`,
/// `DeleteContinuationRequest`, or `ContinuationInfo`.
pub fn peek_continuation_id(msg: &[u8]) -> Option<String> {
    try_peek_continuation_id(msg).ok().flatten()
}

/// Peek `continuation_id` from `CreateContinuation` response (`ContinuationInfo` field `1`,
/// with fallback to a wrapped `field 1 -> field 1` message if present).
pub fn peek_create_response_id(msg: &[u8]) -> Option<String> {
    if let Some(id) = peek_continuation_id(msg) {
        return Some(id);
    }
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |sub| {
        if let Some(id) = peek_continuation_id(sub) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `AppendRequest` field `1` (`AppendHeader`) -> field `1` (`parent_continuation_id`).
pub fn peek_append_parent_id(msg: &[u8]) -> Option<String> {
    try_peek_append_parent_id(msg).ok().flatten()
}

/// Peek `AppendResponse` field `1` (`ContinuationInfo`) -> field `1` (`continuation_id`).
pub fn peek_append_response_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |info| {
        if let Some(id) = peek_continuation_id(info) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `SessionClientEvent` field `1` (`StartTurn`) -> field `1` (`parent_continuation_id`).
/// Returns `None` when absent or empty (root turn).
pub fn peek_session_start_parent_id(msg: &[u8]) -> Option<String> {
    try_peek_session_start_parent_id(msg).ok().flatten()
}

/// Peek `SessionServerEvent` field `6` (`TurnCompleted`) -> field `1` (`ContinuationInfo`)
/// -> field `1` (`continuation_id`).
pub fn peek_session_turn_completed_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 6, |turn_completed| {
        let _ = visit_len_fields(turn_completed, 1, |info| {
            if let Some(id) = peek_continuation_id(info) {
                found = Some(id);
            }
        });
    }) {
        return None;
    }
    found
}

/// Percent-encode a `grpc-message` value per gRPC over HTTP/2 (`PROTOCOL-HTTP2`).
pub fn percent_encode_grpc_message(msg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(msg.len());
    for &b in msg.as_bytes() {
        if (0x21..=0x7E).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Build a valid gRPC Trailers-Only error response (`200 OK`, `content-type: application/grpc`,
/// `grpc-status`, percent-encoded `grpc-message`).
pub fn grpc_error_response(code: u8, message: &str, request_id: &str) -> Response<ProxyBody> {
    let encoded = percent_encode_grpc_message(message);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/grpc"))
        .header(
            HeaderName::from_static("grpc-status"),
            HeaderValue::from_str(&code.to_string())
                .unwrap_or_else(|_| HeaderValue::from_static("13")),
        );
    if !encoded.is_empty()
        && let Ok(hv) = HeaderValue::from_str(&encoded)
    {
        builder = builder.header(HeaderName::from_static("grpc-message"), hv);
    }
    let resp = builder.body(ProxyBody::Full(None)).unwrap_or_else(|_| {
        Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(ProxyBody::Full(None))
            .expect("static response builder")
    });
    attach_request_id(resp, request_id)
}

fn is_stripped_grpc_request_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    let lower = name.as_str();
    if matches!(
        lower,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
            | "expect"
            | "te"
            | "origin"
            | "grpc-accept-encoding"
            | HEADER_REQUEST_ID
            | HEADER_PRIORITY
            | HEADER_IRIS_MODEL
            | HEADER_IRIS_CONTINUATION_ID
    ) || lower.starts_with("sec-fetch-")
    {
        return true;
    }
    dynamic_hop.contains(lower)
}

fn is_stripped_grpc_response_header(name: &HeaderName, dynamic_hop: &HashSet<String>) -> bool {
    let lower = name.as_str();
    if matches!(
        lower,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "upgrade"
            | "te"
            | HEADER_REQUEST_ID
            | HEADER_PRIORITY
            | HEADER_ROUTER_BACKEND
            | HEADER_ROUTER_REASON
    ) {
        return true;
    }
    dynamic_hop.contains(lower)
}

// ---- Bounded frame readers & replay body ----

async fn read_body_bounded(
    mut body: Incoming,
    max_bytes: usize,
    request_id: &str,
) -> Result<Bytes, Box<Response<ProxyBody>>> {
    let read_fut = async {
        let mut out = Vec::new();
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|err| {
                Box::new(grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    &format!("failed reading gRPC request body: {err}"),
                    request_id,
                ))
            })?;
            if let Some(data) = frame.data_ref() {
                if out.len().saturating_add(data.len()) > max_bytes {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "gRPC request exceeded maximum allowed size",
                        request_id,
                    )));
                }
                out.extend_from_slice(data);
            }
        }
        Ok(Bytes::from(out))
    };
    tokio::time::timeout(GRPC_INITIAL_READ_TIMEOUT, read_fut)
        .await
        .map_err(|_| {
            Box::new(grpc_error_response(
                GRPC_STATUS_DEADLINE_EXCEEDED,
                "timed out waiting for gRPC request body",
                request_id,
            ))
        })?
}

struct FirstGrpcFrame {
    prefix: Bytes,
    rest: Incoming,
}

async fn read_first_grpc_frame(
    mut body: Incoming,
    max_frame_bytes: usize,
    request_id: &str,
) -> Result<FirstGrpcFrame, Box<Response<ProxyBody>>> {
    let read_fut = async {
        let mut buf = Vec::new();
        let mut expected_total: Option<usize> = None;

        loop {
            if expected_total.is_none() && buf.len() >= 5 {
                if buf[0] > 1 {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "invalid gRPC frame compression flag",
                        request_id,
                    )));
                }
                let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                if msg_len > max_frame_bytes {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "initial gRPC frame exceeded maximum allowed size",
                        request_id,
                    )));
                }
                let total = 5usize.checked_add(msg_len).ok_or_else(|| {
                    Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "initial gRPC frame length overflow",
                        request_id,
                    ))
                })?;
                expected_total = Some(total);
            }
            if let Some(total) = expected_total
                && buf.len() >= total
            {
                return Ok(FirstGrpcFrame {
                    prefix: Bytes::from(buf),
                    rest: body,
                });
            }
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        let cap =
                            expected_total.unwrap_or_else(|| max_frame_bytes.saturating_add(5));
                        if buf.len().saturating_add(data.len()) > cap.saturating_add(64 * 1024) {
                            return Err(Box::new(grpc_error_response(
                                GRPC_STATUS_RESOURCE_EXHAUSTED,
                                "initial gRPC frame chunk exceeded maximum allowed size",
                                request_id,
                            )));
                        }
                        buf.extend_from_slice(data);
                    }
                }
                Some(Err(err)) => {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        &format!("failed reading initial gRPC frame: {err}"),
                        request_id,
                    )));
                }
                None => {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "truncated or missing initial gRPC frame",
                        request_id,
                    )));
                }
            }
        }
    };
    tokio::time::timeout(GRPC_INITIAL_READ_TIMEOUT, read_fut)
        .await
        .map_err(|_| {
            Box::new(grpc_error_response(
                GRPC_STATUS_DEADLINE_EXCEEDED,
                "timed out waiting for initial gRPC frame",
                request_id,
            ))
        })?
}

struct ReplayGrpcBody {
    prefix: Option<Bytes>,
    rest: Incoming,
}

impl Body for ReplayGrpcBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(prefix) = self.prefix.take()
            && !prefix.is_empty()
        {
            return Poll::Ready(Some(Ok(Frame::data(prefix))));
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.as_ref().is_none_or(Bytes::is_empty) && self.rest.is_end_stream()
    }
}

/// Abort-on-drop guard for the upstream HTTP/2 streaming connection driver task so abrupt
/// client disconnects immediately tear down the upstream stream.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// ---- Incremental zero-delay downstream gRPC frame tap ----

enum TapState {
    Header { buf: [u8; 5], len: usize },
    Payload { buf: Vec<u8>, remaining: usize },
    Skip { remaining: usize },
}

struct GrpcFrameTap {
    state: TapState,
}

impl Default for GrpcFrameTap {
    fn default() -> Self {
        Self {
            state: TapState::Header {
                buf: [0u8; 5],
                len: 0,
            },
        }
    }
}

impl GrpcFrameTap {
    fn feed<F>(&mut self, mut chunk: &[u8], mut on_uncompressed_frame: F)
    where
        F: FnMut(&[u8]),
    {
        while !chunk.is_empty() {
            match &mut self.state {
                TapState::Header { buf, len } => {
                    let take = (5 - *len).min(chunk.len());
                    buf[*len..*len + take].copy_from_slice(&chunk[..take]);
                    *len += take;
                    chunk = &chunk[take..];
                    if *len == 5 {
                        let compressed = buf[0];
                        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                        if msg_len == 0 {
                            if compressed == 0 {
                                on_uncompressed_frame(&[]);
                            }
                            self.state = TapState::Header {
                                buf: [0u8; 5],
                                len: 0,
                            };
                        } else if compressed == 0 && msg_len <= MAX_TAP_FRAME_BYTES {
                            self.state = TapState::Payload {
                                buf: Vec::with_capacity(msg_len.min(4096)),
                                remaining: msg_len,
                            };
                        } else {
                            self.state = TapState::Skip { remaining: msg_len };
                        }
                    }
                }
                TapState::Payload { buf, remaining } => {
                    let take = (*remaining).min(chunk.len());
                    buf.extend_from_slice(&chunk[..take]);
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        on_uncompressed_frame(buf);
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
                TapState::Skip { remaining } => {
                    let take = (*remaining).min(chunk.len());
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
            }
        }
    }
}

/// Optional ownership of a dedicated streaming HTTP/2 connection driver kept alive until EOF/drop.
enum UpstreamH2Keeper {
    Pooled,
    Dedicated {
        _send_request: hyper::client::conn::http2::SendRequest<ReplayGrpcBody>,
        _conn_driver: AbortOnDrop,
    },
}

/// Zero-copy downstream gRPC response body preserving both `DATA` and `TRAILERS` frames verbatim
/// while tapping continuation IDs and managing the RAII [`RequestLease`].
pub struct GrpcResponseBody {
    upstream: Incoming,
    rpc: ContinuationRpc,
    router: Arc<Router>,
    backend_idx: usize,
    lease: Option<RequestLease>,
    tap: GrpcFrameTap,
    pending_register_id: Option<String>,
    pending_delete_id: Option<String>,
    initial_grpc_status_ok: bool,
    saw_trailers: bool,
    finished: bool,
    _keeper: UpstreamH2Keeper,
}

impl Body for GrpcResponseBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = &mut *self;
        if this.finished {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    if !data.is_empty()
                        && let Some(lease) = this.lease.as_ref()
                    {
                        lease.mark_first_byte();
                    }
                    let rpc = this.rpc;
                    let router = &this.router;
                    let backend_idx = this.backend_idx;
                    let pending_register_id = &mut this.pending_register_id;
                    this.tap.feed(data, |msg| match rpc {
                        ContinuationRpc::CreateContinuation => {
                            if let Some(id) = peek_create_response_id(msg) {
                                *pending_register_id = Some(id);
                            }
                        }
                        ContinuationRpc::Append => {
                            if let Some(id) = peek_append_response_id(msg) {
                                *pending_register_id = Some(id);
                            }
                        }
                        ContinuationRpc::Session => {
                            if let Some(id) = peek_session_turn_completed_id(msg) {
                                router.record_continuation_pin(&id, backend_idx);
                            }
                        }
                        ContinuationRpc::GetCapabilities
                        | ContinuationRpc::GetContinuation
                        | ContinuationRpc::DeleteContinuation => {}
                    });
                } else if let Some(trailers) = frame.trailers_ref() {
                    if let Some(lease) = this.lease.as_ref() {
                        lease.mark_first_byte();
                    }
                    this.saw_trailers = true;
                    let status_str = trailers
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .map(str::trim);
                    if status_str == Some("0")
                        && let Some(id) = this.pending_register_id.take()
                    {
                        this.router.record_continuation_pin(&id, this.backend_idx);
                    }
                    if matches!(status_str, Some("0" | "5"))
                        && let Some(del_id) = this.pending_delete_id.take()
                    {
                        this.router.remove_continuation_pin(&del_id);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finished = true;
                if let Some(lease) = this.lease.take() {
                    lease.backend().errors_total.fetch_add(1, Ordering::Relaxed);
                }
                if !this.saw_trailers {
                    let mut trailers = HeaderMap::new();
                    trailers.insert(
                        HeaderName::from_static("grpc-status"),
                        HeaderValue::from_static("14"),
                    );
                    let encoded =
                        percent_encode_grpc_message(&format!("upstream gRPC stream error: {err}"));
                    if let Ok(hv) = HeaderValue::from_str(&encoded) {
                        trailers.insert(HeaderName::from_static("grpc-message"), hv);
                    }
                    return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
                }
                Poll::Ready(None)
            }
            Poll::Ready(None) => {
                this.finished = true;
                if this.initial_grpc_status_ok
                    && let Some(id) = this.pending_register_id.take()
                {
                    this.router.record_continuation_pin(&id, this.backend_idx);
                }
                if let Some(lease) = this.lease.take() {
                    lease.mark_completed();
                }
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.finished || self.upstream.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.upstream.size_hint()
    }
}

fn parse_backend_tcp_target(backend_url: &str) -> Result<(String, u16), String> {
    let uri: http::Uri = backend_url
        .parse()
        .map_err(|e| format!("invalid backend URL '{backend_url}': {e}"))?;
    if uri.scheme_str() != Some("http") {
        return Err(format!(
            "unsupported backend URL scheme in '{backend_url}': h2c gRPC requires plain http://"
        ));
    }
    let raw_host = uri
        .host()
        .ok_or_else(|| format!("backend URL '{backend_url}' missing host"))?;
    let connect_host = raw_host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri.port_u16().unwrap_or(80);
    Ok((connect_host, port))
}

fn build_upstream_grpc_request<B>(
    backend_url: &str,
    path_and_query: &str,
    incoming_headers: &HeaderMap,
    dynamic_hop: &HashSet<String>,
    request_id: &str,
    body: B,
) -> Result<Request<B>, Box<Response<ProxyBody>>> {
    let upstream_url = format!("{backend_url}{path_and_query}");
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(&upstream_url)
        .version(Version::HTTP_2);

    let mut has_content_type = false;
    if let Some(hdrs) = builder.headers_mut() {
        for (k, v) in incoming_headers {
            if is_stripped_grpc_request_header(k, dynamic_hop) {
                continue;
            }
            if *k == CONTENT_TYPE {
                has_content_type = true;
            }
            hdrs.append(k.clone(), v.clone());
        }
        if !has_content_type {
            hdrs.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
        }
        hdrs.insert(
            HeaderName::from_static("grpc-accept-encoding"),
            HeaderValue::from_static("identity"),
        );
        hdrs.insert(TE, HeaderValue::from_static("trailers"));
        if let Ok(hv) = HeaderValue::from_str(request_id) {
            hdrs.insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
        }
    }

    builder.body(body).map_err(|err| {
        Box::new(grpc_error_response(
            GRPC_STATUS_INTERNAL,
            &format!("failed building upstream gRPC request: {err}"),
            request_id,
        ))
    })
}

fn build_downstream_grpc_response(
    state: &ProxyState,
    rpc: ContinuationRpc,
    lease: RequestLease,
    pending_delete_id: Option<String>,
    upstream_resp: Response<Incoming>,
    request_id: &str,
    keeper: UpstreamH2Keeper,
) -> Response<ProxyBody> {
    let backend_idx = lease.backend_idx();
    let backend_id = lease.backend().id.clone();
    let reason_str = lease.reason().as_str();
    let priority_str = lease.priority().as_str();
    let (up_parts, up_body) = upstream_resp.into_parts();
    let resp_dynamic_hop = collect_connection_headers(&up_parts.headers);

    let initial_grpc_status = up_parts
        .headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned());

    // Handle Trailers-Only OK/NOT_FOUND on DeleteContinuation immediately.
    if matches!(initial_grpc_status.as_deref(), Some("0" | "5"))
        && let Some(ref del_id) = pending_delete_id
    {
        state.router.remove_continuation_pin(del_id);
    }
    if initial_grpc_status.is_some() {
        lease.mark_first_byte();
    }

    let mut resp_builder = Response::builder().status(up_parts.status);
    if let Some(hdrs) = resp_builder.headers_mut() {
        for (k, v) in &up_parts.headers {
            if is_stripped_grpc_response_header(k, &resp_dynamic_hop) {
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
        hdrs.insert(
            HeaderName::from_static(HEADER_PRIORITY),
            HeaderValue::from_static(priority_str),
        );
        if let Ok(hv) = HeaderValue::from_str(request_id) {
            hdrs.insert(HeaderName::from_static(HEADER_REQUEST_ID), hv);
        }
    }

    if up_body.is_end_stream() {
        // Hyper sends Trailers-Only (`END_STREAM=1`) responses without polling `Body::poll_frame`.
        // Mark TTFT + completion here so upstream gRPC errors do not falsely increment `aborts_total`.
        lease.mark_first_byte();
        lease.mark_completed();
        drop(lease);
        drop(keeper);
        return resp_builder
            .body(ProxyBody::Full(None))
            .unwrap_or_else(|_| {
                grpc_error_response(
                    GRPC_STATUS_INTERNAL,
                    "failed building downstream gRPC response",
                    request_id,
                )
            });
    }

    let body = GrpcResponseBody {
        upstream: up_body,
        rpc,
        router: Arc::clone(&state.router),
        backend_idx,
        lease: Some(lease),
        tap: GrpcFrameTap::default(),
        pending_register_id: None,
        pending_delete_id: if initial_grpc_status.is_some() {
            None
        } else {
            pending_delete_id
        },
        initial_grpc_status_ok: initial_grpc_status.as_deref() == Some("0"),
        saw_trailers: initial_grpc_status.is_some(),
        finished: false,
        _keeper: keeper,
    };

    resp_builder
        .body(ProxyBody::Grpc(Box::new(body)))
        .unwrap_or_else(|_| {
            grpc_error_response(
                GRPC_STATUS_INTERNAL,
                "failed building downstream gRPC response",
                request_id,
            )
        })
}

fn acquire_grpc_lease(
    state: &ProxyState,
    rpc: ContinuationRpc,
    pinned_id: Option<&str>,
    requested_model: Option<&str>,
    priority: RequestPriority,
    exclude_mask: u64,
    request_id: &str,
) -> Result<RequestLease, Box<Response<ProxyBody>>> {
    if let Some(cid) = pinned_id {
        if let Some(lease) = state.router.acquire_for_continuation_id_with_priority(
            cid,
            rpc.allows_draining_pin(),
            priority,
            exclude_mask,
        ) {
            return Ok(lease);
        }
        // If this pin exists in the table, its owning replica is currently draining/unhealthy/excluded.
        if state.router.continuation_pins().contains(cid) {
            return Err(Box::new(grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                "backend owning continuation is unavailable or draining",
                request_id,
            )));
        }
        // On multi-backend clusters, never misroute an unknown/expired continuation ID to a random peer.
        if state.router.backends().len() > 1 {
            return Err(Box::new(grpc_error_response(
                GRPC_STATUS_NOT_FOUND,
                "continuation not found",
                request_id,
            )));
        }
    }

    let analysis = requested_model.map(|m| PrefixAnalysis {
        model: Some(m.to_owned()),
        ..Default::default()
    });
    match state.router.acquire_with_priority(
        analysis,
        priority,
        AcquireMode::Immediate,
        exclude_mask,
    ) {
        AcquireOutcome::Admitted(lease) => Ok(lease),
        AcquireOutcome::ShouldQueue | AcquireOutcome::NoHealthyBackends => {
            Err(Box::new(grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                "no healthy backends available",
                request_id,
            )))
        }
    }
}

/// Handle `flare.continuations.v1.ContinuationService` HTTP/2 (`h2c`) gRPC RPCs.
pub async fn handle_continuations_grpc(
    state: Arc<ProxyState>,
    req: Request<Incoming>,
    request_id: String,
) -> Response<ProxyBody> {
    let (parts, body) = req.into_parts();
    if parts.method != Method::POST {
        return grpc_error_response(
            GRPC_STATUS_INVALID_ARGUMENT,
            "gRPC requests require HTTP POST",
            &request_id,
        );
    }

    let path = parts.uri.path();
    let method_name = path
        .strip_prefix(GRPC_CONTINUATIONS_PREFIX)
        .unwrap_or("")
        .trim_end_matches('/');
    let Some(rpc) = ContinuationRpc::from_method(method_name) else {
        return grpc_error_response(
            GRPC_STATUS_UNIMPLEMENTED,
            &format!("unknown ContinuationService method '{method_name}'"),
            &request_id,
        );
    };

    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(path);
    let dynamic_hop = collect_connection_headers(&parts.headers);
    let requested_model = parts
        .headers
        .get(HEADER_IRIS_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let alias_priority = requested_model.and_then(|m| {
        state
            .router
            .config()
            .aliases
            .iter()
            .find(|a| a.alias == m)
            .and_then(|a| a.default_priority)
    });
    let priority = parse_priority_header(&parts.headers)
        .or(alias_priority)
        .unwrap_or(RequestPriority::Normal);
    let explicit_continuation_id = match parts.headers.get(HEADER_IRIS_CONTINUATION_ID) {
        Some(v) => {
            let Ok(raw) = v.to_str() else {
                return grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    "invalid x-iris-continuation-id header",
                    &request_id,
                );
            };
            if is_valid_response_id(raw) {
                Some(raw.to_owned())
            } else {
                return grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    "invalid x-iris-continuation-id header",
                    &request_id,
                );
            }
        }
        None => None,
    };
    let max_frame_bytes = state.config.max_body_bytes.min(MAX_GRPC_FIRST_FRAME_BYTES);
    let multi_backend = state.router.backends().len() > 1;

    if rpc.is_streaming() {
        // For `Session`, bypass Frame-1 buffering when single-backend or when caller supplies
        // `x-iris-continuation-id` metadata, supporting open-then-send bidi clients without deadlock.
        let (pinned_id, replay_prefix, rest_body) = if rpc == ContinuationRpc::Session
            && (explicit_continuation_id.is_some() || !multi_backend)
        {
            (explicit_continuation_id, None, body)
        } else {
            let first = match read_first_grpc_frame(body, max_frame_bytes, &request_id).await {
                Ok(f) => f,
                Err(err_resp) => return *err_resp,
            };

            let pinned_id: Option<String> = match peek_grpc_frame(&first.prefix) {
                Some(GrpcFramePeek::Uncompressed(msg)) => {
                    let parsed = match rpc {
                        ContinuationRpc::Append => try_peek_append_parent_id(msg),
                        ContinuationRpc::Session => try_peek_session_start_parent_id(msg),
                        _ => Ok(None),
                    };
                    match parsed {
                        Ok(id) => id,
                        Err(()) => {
                            return grpc_error_response(
                                GRPC_STATUS_INVALID_ARGUMENT,
                                "malformed protobuf payload in initial gRPC frame",
                                &request_id,
                            );
                        }
                    }
                }
                Some(GrpcFramePeek::Compressed) => {
                    if multi_backend {
                        return grpc_error_response(
                            GRPC_STATUS_UNIMPLEMENTED,
                            "compressed gRPC request frames are not supported for multi-backend continuation routing",
                            &request_id,
                        );
                    }
                    None
                }
                None => {
                    return grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "malformed initial gRPC frame",
                        &request_id,
                    );
                }
            };
            (pinned_id, Some(first.prefix), first.rest)
        };

        // Connect and complete HTTP/2 handshake BEFORE consuming `rest_body` so dead backends
        // fail over cleanly for unpinned root `Append` / `Session` streams.
        let max_attempts = if pinned_id.is_some() {
            1
        } else {
            state.router.backends().len()
        };
        let mut exclude_mask = 0u64;
        let mut connected: Option<(
            RequestLease,
            hyper::client::conn::http2::SendRequest<ReplayGrpcBody>,
            AbortOnDrop,
        )> = None;

        for _ in 0..max_attempts {
            let lease = match acquire_grpc_lease(
                &state,
                rpc,
                pinned_id.as_deref(),
                requested_model,
                priority,
                exclude_mask,
                &request_id,
            ) {
                Ok(l) => l,
                Err(err_resp) => return *err_resp,
            };
            exclude_mask |= 1u64 << lease.backend_idx();

            let (host, port) = match parse_backend_tcp_target(&lease.backend().url) {
                Ok(pair) => pair,
                Err(msg) => {
                    lease.mark_completed();
                    return grpc_error_response(GRPC_STATUS_INTERNAL, &msg, &request_id);
                }
            };

            let stream = match tokio::time::timeout(
                state.config.connect_timeout,
                TcpStream::connect((host.as_str(), port)),
            )
            .await
            {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    s
                }
                _ => {
                    lease.backend().errors_total.fetch_add(1, Ordering::Relaxed);
                    lease.backend().telemetry.mark_unhealthy_now();
                    lease.mark_completed();
                    drop(lease);
                    continue;
                }
            };

            let handshake = tokio::time::timeout(
                state.config.connect_timeout,
                hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                    .timer(TokioTimer::new())
                    .adaptive_window(true)
                    .keep_alive_interval(Some(Duration::from_secs(30)))
                    .keep_alive_timeout(Duration::from_secs(15))
                    .keep_alive_while_idle(true)
                    .handshake(TokioIo::new(stream)),
            )
            .await;

            match handshake {
                Ok(Ok((send_req, conn))) => {
                    let driver = AbortOnDrop(tokio::spawn(async move {
                        let _ = conn.await;
                    }));
                    connected = Some((lease, send_req, driver));
                    break;
                }
                _ => {
                    lease.backend().errors_total.fetch_add(1, Ordering::Relaxed);
                    lease.backend().telemetry.mark_unhealthy_now();
                    lease.mark_completed();
                    drop(lease);
                    continue;
                }
            }
        }

        let Some((lease, mut send_request, conn_driver)) = connected else {
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                "no reachable upstream backend for gRPC stream",
                &request_id,
            );
        };

        let replay_body = ReplayGrpcBody {
            prefix: replay_prefix,
            rest: rest_body,
        };
        let up_req = match build_upstream_grpc_request(
            &lease.backend().url,
            path_and_query,
            &parts.headers,
            &dynamic_hop,
            &request_id,
            replay_body,
        ) {
            Ok(r) => r,
            Err(err_resp) => {
                lease.mark_completed();
                return *err_resp;
            }
        };

        let up_resp = match send_request.send_request(up_req).await {
            Ok(r) => r,
            Err(err) => {
                lease.backend().errors_total.fetch_add(1, Ordering::Relaxed);
                lease.mark_completed();
                return grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!("upstream gRPC stream failed: {err}"),
                    &request_id,
                );
            }
        };

        return build_downstream_grpc_response(
            &state,
            rpc,
            lease,
            None,
            up_resp,
            &request_id,
            UpstreamH2Keeper::Dedicated {
                _send_request: send_request,
                _conn_driver: conn_driver,
            },
        );
    }

    // Unary RPC path: GetCapabilities, CreateContinuation, GetContinuation, DeleteContinuation.
    let req_bytes = match read_body_bounded(body, max_frame_bytes, &request_id).await {
        Ok(b) => b,
        Err(err_resp) => return *err_resp,
    };

    let pinned_id: Option<String> = match rpc {
        ContinuationRpc::GetContinuation | ContinuationRpc::DeleteContinuation => {
            match peek_grpc_frame(&req_bytes) {
                Some(GrpcFramePeek::Uncompressed(msg)) => match try_peek_continuation_id(msg) {
                    Ok(Some(id)) => Some(id),
                    Ok(None) => {
                        return grpc_error_response(
                            GRPC_STATUS_NOT_FOUND,
                            "continuation not found",
                            &request_id,
                        );
                    }
                    Err(()) => {
                        return grpc_error_response(
                            GRPC_STATUS_INVALID_ARGUMENT,
                            "malformed protobuf payload or invalid continuation_id",
                            &request_id,
                        );
                    }
                },
                Some(GrpcFramePeek::Compressed) => {
                    if multi_backend {
                        return grpc_error_response(
                            GRPC_STATUS_UNIMPLEMENTED,
                            "compressed gRPC request frames are not supported for multi-backend continuation routing",
                            &request_id,
                        );
                    }
                    None
                }
                None => {
                    return grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "malformed gRPC request frame",
                        &request_id,
                    );
                }
            }
        }
        _ => None,
    };

    let max_attempts = if pinned_id.is_some() {
        1
    } else {
        state.router.backends().len()
    };
    let mut exclude_mask = 0u64;

    for _ in 0..max_attempts {
        let lease = match acquire_grpc_lease(
            &state,
            rpc,
            pinned_id.as_deref(),
            requested_model,
            priority,
            exclude_mask,
            &request_id,
        ) {
            Ok(l) => l,
            Err(err_resp) => return *err_resp,
        };
        exclude_mask |= 1u64 << lease.backend_idx();

        let up_req = match build_upstream_grpc_request(
            &lease.backend().url,
            path_and_query,
            &parts.headers,
            &dynamic_hop,
            &request_id,
            Full::new(req_bytes.clone()),
        ) {
            Ok(r) => r,
            Err(err_resp) => {
                lease.mark_completed();
                return *err_resp;
            }
        };

        match state.h2c_client.request(up_req).await {
            Ok(up_resp) => {
                let pending_delete_id = (rpc == ContinuationRpc::DeleteContinuation)
                    .then_some(pinned_id)
                    .flatten();
                return build_downstream_grpc_response(
                    &state,
                    rpc,
                    lease,
                    pending_delete_id,
                    up_resp,
                    &request_id,
                    UpstreamH2Keeper::Pooled,
                );
            }
            Err(_) => {
                lease.backend().errors_total.fetch_add(1, Ordering::Relaxed);
                lease.backend().telemetry.mark_unhealthy_now();
                lease.mark_completed();
                drop(lease);
                continue;
            }
        }
    }

    grpc_error_response(
        GRPC_STATUS_UNAVAILABLE,
        "no healthy backends available",
        &request_id,
    )
}
