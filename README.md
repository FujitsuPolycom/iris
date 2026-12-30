# iris

A lean, pure-Rust, HyperFlare-native prefix-aware and Soft-PD (Prefill-Decode isolation) HTTP/1.1 + SSE load balancer.

Designed for the HyperFlare ecosystem (`Helios`, `Selene`, `Eos`, `Orbit`, `Flare`), `iris` fronts multiple independent `flare` replicas with zero-copy SSE streaming, BLAKE3 prefix locality, Soft-PD prefill isolation, Selene KV-pool intake awareness, full native Flare `/metrics` aggregation, and short `--alias` model/`core_parameters` presets — in 11 direct crates with `#![forbid(unsafe_code)]`.

## Key Features

- **Zero-copy HTTP/1.1 + SSE streaming proxy (`src/proxy.rs`)**: Built on `hyper` 1.x + `tokio` with pooled upstream connections, configurable request body limit (default 256 MiB), automatic pre-response failover, merged `/v1/models` (`flare.max_concurrency` summed across replicas), and diagnostic `x-iris-backend` / `x-iris-reason` headers.
- **Canonical BLAKE3 prefix index (`src/prefix.rs`)**: Hashes OpenAI-compatible requests (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`) into 256-byte (~64-token) chained BLAKE3 blocks stored in a bounded O(1) LRU index. Multimodal `image_url` / base64 payloads are digested directly from borrowed JSON slices without copying multi-megabyte strings.
- **Soft-PD + weighted heterogeneous scheduling (`src/router.rs`)**: Tracks router-local `inflight_requests` and `inflight_prefill_tokens` with RAII drop guards. Optional per-backend `--backend name=url,weight=<W>` (or `,w=<W>`) uses queueing-theory projected normalized load `(active + 1) / weight` and scale-invariant `--max-prefix-imbalance` so fast GPU tiers absorb interactive and low-concurrency traffic before spilling proportionally onto slower tiers. Prefill tokens release on the **first non-empty upstream response/SSE chunk (TTFT)** or on drop/abort.
- **Race-free stale-scrape completion tracking (`src/metrics.rs`, `src/router.rs`)**: Captures each backend's router completion counter before `/metrics` scrapes so stale `flare_active_requests` and saturation gauges never cause phantom evictions on rapid back-to-back turns.
- **Selene intake-pressure awareness (`src/metrics.rs`, `src/router.rs`)**: Scrapes native Flare 0.8.0 gauges including `flare_host_cache_inbound_waiting` and labeled `flare_host_cache_pool_refusal_drops_total{reason="..."}` (tracked as per-scrape deltas), steering new traffic away from replicas experiencing Selene host-cache intake backpressure. With `--shared-selene`, prefix affinity scales down on busy/prefilling replicas to leverage cross-replica Selene KV restore.
- **Full native Flare `/metrics` aggregation**: Serves strict OpenMetrics-compliant aggregated `flare_*` metrics alongside `iris_*` router counters/histograms and `flare_proxy_healthy_backends`, plus drop-in `GET /metrics?format=json` (and `Accept: application/json`) aggregation.
- **Single, multi-target, and wildcard model aliases (`--alias`)**: Repeatable `--alias ALIAS=TARGET1[|TARGET2|*][?k1=v1,k2=v2]` normalizes heterogeneous backend model names under one unified alias, injects default `"core_parameters"` (caller-supplied keys always win), merges matching backends and sums `flare.max_concurrency` in `/v1/models`, hashes prefixes canonically across heterogeneous tiers, and rewrites `"model"` per selected backend (including across failover).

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

### Weighted heterogeneous 4-pair cluster with multi-target alias

```bash
iris \
  --listen 0.0.0.0:8055 \
  --backend fast-pair0=http://127.0.0.1:8053,weight=5 \
  --backend fast-pair1=http://127.0.0.1:8054,weight=5 \
  --backend bulk-pair0=http://127.0.0.1:8061,weight=1 \
  --backend bulk-pair1=http://127.0.0.1:8062,weight=1 \
  --policy soft-pd \
  --max-prefix-imbalance 1 \
  --alias 'unified-model=Model-Fast-Quant|Model-Bulk-Quant'
```

At concurrency `C=1..10`, requests stay on the `weight=5` fast pairs (`5+5+0+0`); at `C=11..12` overflow spills proportionally onto the `weight=1` pairs (`5+5+1+1`), with automatic per-backend model-ID rewriting and cross-tier failover.

Backends may be specified as `http://host:port[,weight=W]` (auto-named `backend-0`, `backend-1`, ...) or `name=http://host:port[,weight=W]` (shorthand `,w=W` is also accepted; default weight is `1.0`).

## CLI Options

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `0.0.0.0:8050` | Bind address (`host:port`) |
| `--backend` | *(required, repeatable)* | Upstream backend URL (`http://host:port` or `name=http://host:port[,weight=W]`; `,w=W` shorthand supported) |
| `--alias` | *(optional, repeatable)* | Model alias preset (`ALIAS=TARGET1[|TARGET2|*][?k1=v1,k2=v2]`) with optional default `core_parameters` |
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

## Live Dashboard (`iris top`)

Built into the default `tui` feature (enabled by default; disable with `--no-default-features` for the lean 11-crate server-only build), `iris top` renders a live, colorful Iris Prism terminal dashboard polling `GET /status` over the existing `hyper` HTTP/1.1 client (no TLS/reqwest bloat, compatible with `v0.1.0` and `v0.2.0+` routers):

```bash
# Live interactive dashboard (defaults to http://127.0.0.1:8052, 250 ms refresh)
iris top http://192.0.2.10:8055

# Single colorful ANSI frame directly to stdout (great for SSH/CI/scripts)
iris top http://192.0.2.10:8055 --once

# Plain monochrome frame (also honors NO_COLOR)
iris top http://192.0.2.10:8055 --once --no-color
```

| Option / Hotkey | Behavior |
| --- | --- |
| `[URL]` | Target `iris` URL (`http://host:port`, `http://host:port/`, or `host:port`; default `http://127.0.0.1:8052`) |
| `--interval-ms <MS>` | Poll interval in milliseconds, clamped to `100..=10000` (default `250`) |
| `--once` | Fetch one snapshot, print one ANSI frame to stdout without entering alternate screen, and exit |
| `--no-color` | Disable ANSI colors (also respects `NO_COLOR`) |
| `q` / `Esc` / `Ctrl-C` | Quit cleanly and restore terminal state |
| `p` / `Space` | Pause / resume polling |
| `r` | Reset 60-sample activity sparkline history |
| `+` / `=` · `-` | Speed up (toward `100 ms`) or slow down (toward `5000 ms`) refresh rate |
| `f` · `s` | Toggle compact vs. wide backend table (`f`); cycle sort order (`order`/`load`/`weight`/`id`) (`s`) |

## Build & Test

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
cargo test --release --locked
cargo test --release --locked --no-default-features
cargo build --release --locked
```

## Upstream-Ready Notes

- **License**: Apache-2.0
- **Rust Edition**: `2024` (MSRV `1.88`)
- **Safety**: `#![forbid(unsafe_code)]` across library and binary crates
- **Dependencies**: 11 lean core crates (`blake3`, `bytes`, `clap`, `http`, `http-body`, `http-body-util`, `hyper`, `hyper-util`, `serde`, `serde_json`, `tokio`), plus 2 optional MIT TUI crates (`ratatui`, `crossterm`) gated behind the default `tui` feature (`--no-default-features` compiles with zero TUI dependencies)
