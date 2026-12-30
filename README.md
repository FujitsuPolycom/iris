# iris

A lean, pure-Rust, HyperFlare-native prefix-aware and Soft-PD (Prefill-Decode isolation) HTTP/1.1 + SSE load balancer.

Designed for the HyperFlare ecosystem (`Helios`, `Selene`, `Eos`, `Orbit`, `Flare`), `iris` fronts multiple independent `flare` replicas with zero-copy SSE streaming, BLAKE3 prefix locality, Soft-PD prefill isolation, Selene KV-pool intake awareness, full native Flare `/metrics` aggregation, and short `--alias` model/`core_parameters` presets — in 11 direct crates with `#![forbid(unsafe_code)]`.

## Key Features

- **Zero-copy HTTP/1.1 + SSE streaming proxy (`src/proxy.rs`)**: Built on `hyper` 1.x + `tokio` with pooled upstream connections, configurable request body limit (default 256 MiB), automatic pre-response failover, merged `/v1/models` (`flare.max_concurrency` summed across replicas), and diagnostic `x-iris-backend` / `x-iris-reason` headers.
- **Canonical BLAKE3 prefix index (`src/prefix.rs`)**: Hashes OpenAI-compatible requests (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`) into 256-byte (~64-token) chained BLAKE3 blocks stored in a bounded O(1) LRU index. Multimodal `image_url` / base64 payloads are digested directly from borrowed JSON slices without copying multi-megabyte strings.
- **Soft-PD + `--max-prefix-imbalance` scheduler (`src/router.rs`)**: Tracks router-local `inflight_requests` and `inflight_prefill_tokens` with RAII drop guards. Prefill tokens release on the **first non-empty upstream response/SSE chunk (TTFT)** or on drop/abort. Short interactive requests steer off replicas mid-long-prefill onto idle peers, while `--max-prefix-imbalance` bounds lead skew so heavy shared-prefix bursts scale smoothly across replicas.
- **Race-free stale-scrape completion tracking (`src/metrics.rs`, `src/router.rs`)**: Captures each backend's router completion counter before `/metrics` scrapes so stale `flare_active_requests` and saturation gauges never cause phantom evictions on rapid back-to-back turns.
- **Selene intake-pressure awareness (`src/metrics.rs`, `src/router.rs`)**: Scrapes native Flare 0.8.0 gauges including `flare_host_cache_inbound_waiting` and labeled `flare_host_cache_pool_refusal_drops_total{reason="..."}` (tracked as per-scrape deltas), steering new traffic away from replicas experiencing Selene host-cache intake backpressure. With `--shared-selene`, prefix affinity scales down on busy/prefilling replicas to leverage cross-replica Selene KV restore.
- **Full native Flare `/metrics` aggregation**: Serves strict OpenMetrics-compliant aggregated `flare_*` metrics alongside `iris_*` router counters/histograms and `flare_proxy_healthy_backends`, plus drop-in `GET /metrics?format=json` (and `Accept: application/json`) aggregation.
- **Short model & `core_parameters` presets (`--alias`)**: Repeatable `--alias ALIAS=TARGET[?k1=v1,k2=v2]` rewrites matching `"model"` requests, injects default `"core_parameters"` (caller-supplied keys always win), advertises aliases in `/v1/models` and `/status`, and hashes prefixes against the resolved model and merged parameters.

## Quick Start

### Basic dual-replica Soft-PD cluster

```bash
iris \
  --listen 0.0.0.0:8050 \
  --backend replica-a=http://127.0.0.1:8051 \
  --backend replica-b=http://127.0.0.1:8052 \
  --policy soft-pd
```

### Shared Selene KV pool with model/`core_parameters` aliases

```bash
iris \
  --listen 0.0.0.0:8050 \
  --backend replica-a=http://127.0.0.1:8051 \
  --backend replica-b=http://127.0.0.1:8052 \
  --shared-selene \
  --policy soft-pd \
  --alias fast=DeepSeek-V4.1-Flash \
  --alias steered=DeepSeek-V4.1-Flash?steering_scale=1.0,enable_thinking=true
```

Backends may be specified as either `http://host:port` (auto-named `backend-0`, `backend-1`, ...) or `name=http://host:port`.

## CLI Options

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `0.0.0.0:8050` | Bind address (`host:port`) |
| `--backend` | *(required, repeatable)* | Upstream backend URL (`http://host:port` or `name=http://host:port`) |
| `--alias` | *(optional, repeatable)* | Model alias preset (`ALIAS=TARGET[?k1=v1,k2=v2]`) with optional default `core_parameters` |
| `--policy` | `soft-pd` | Routing policy: `soft-pd`, `prefix`, or `least-loaded` |
| `--shared-selene` | `false` | Reduce prefix stickiness on busy/prefilling backends sharing a Selene KV pool |
| `--max-prefix-imbalance` | `1` (with `--shared-selene`), `2` (without) | Max active-request lead a prefix-sticky backend may hold before spilling (`0` disables spillover) |
| `--metrics-interval-ms` | `500` | Background Flare `/metrics` scrape interval in milliseconds (`0` disables polling) |
| `--prefill-busy-threshold` | `4096` | Uncached prefill token threshold for Soft-PD prefill-isolation steering |
| `--prefix-lru-entries` | `32768` | Maximum chained block hashes retained in the bounded prefix LRU index |
| `--connect-timeout-ms` | `5000` | Upstream TCP connect timeout in milliseconds |
| `--max-body-bytes` | `268435456` | Maximum buffered inference request body size in bytes (256 MiB) |
| `--unhealthy-threshold` | `3` | Consecutive failed background health polls before marking a backend unhealthy |

## Endpoints

| Endpoint | Description |
| --- | --- |
| `GET /health`, `GET /healthz` | Returns `200 OK` when at least one backend is healthy, `503 Service Unavailable` otherwise |
| `GET /status`, `GET /proxy/status` | JSON snapshot of backend health, live Flare telemetry, in-flight requests/prefill tokens, prefix-hit rate, Soft-PD steers, and configured aliases |
| `GET /metrics` | Aggregated native `flare_*` Prometheus metrics + `flare_proxy_healthy_backends` + `iris_*` router metrics (`iris_requests_total`, `iris_prefix_hits_total`, `iris_soft_pd_steers_total`, `iris_backend_inflight_requests`, `iris_backend_inflight_prefill_tokens`, `iris_backend_healthy`, `iris_prefix_lru_entries`, `iris_ttft_seconds`, `iris_uptime_seconds`) |
| `GET /metrics?format=json` | Aggregated native Flare JSON metrics (also triggered by `Accept: application/json`) |
| `GET /v1/models` | Deduplicated model list with summed `flare.max_concurrency` and advertised `--alias` entries |
| `POST /v1/chat/completions`, `/v1/completions`, `/v1/responses` | Prefix-aware / Soft-PD routed inference with alias rewriting, zero-copy SSE streaming, and `x-iris-backend` / `x-iris-reason` headers |
| `* /v1/*` | Routed pass-through to the optimal healthy backend (with alias rewriting on `POST`) |

## Build & Test

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --release --locked
cargo build --release --locked
```

## Upstream-Ready Notes

- **License**: Apache-2.0
- **Rust Edition**: `2024` (MSRV `1.88`)
- **Safety**: `#![forbid(unsafe_code)]` across library and binary crates
- **Dependencies**: 11 lean, audited direct crates (`blake3`, `bytes`, `clap`, `http`, `http-body`, `http-body-util`, `hyper`, `hyper-util`, `serde`, `serde_json`, `tokio`)
