# iris

A lean, pure-Rust, HyperFlare-native prefix-aware and Soft-PD (Prefill-Decode isolation) HTTP/1.1 + SSE load balancer.

Designed for the HyperFlare ecosystem (`Helios`, `Selene`, `Eos`, `Orbit`, `Flare`), `iris` fronts multiple independent `flare` replicas with zero-copy SSE streaming, BLAKE3 prefix locality, Soft-PD prefill isolation, Selene KV-pool intake awareness, full native Flare `/metrics` aggregation, live backend drain/undrain, graceful `SIGTERM` connection draining, hot-reloadable JSON config, and a colorful multi-cluster TUI (`iris top`) — in 11 direct crates with `#![forbid(unsafe_code)]`.

## Key Features

- **Zero-copy HTTP/1.1 + SSE streaming proxy (`src/proxy.rs`)**: Built on `hyper` 1.x + `tokio` with pooled upstream connections, configurable request body limit (default 256 MiB), automatic pre-response failover, merged `/v1/models` (`flare.max_concurrency` summed across active replicas), graceful `SIGTERM`/`SIGINT` stream draining (`--shutdown-timeout-ms`, second signal force-exits), end-to-end `x-request-id` propagation/generation (preserved across failovers and error responses), and diagnostic `x-iris-backend` / `x-iris-reason` headers.
- **Canonical BLAKE3 prefix index (`src/prefix.rs`)**: Hashes OpenAI-compatible requests (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`) into 256-byte (~64-token) chained BLAKE3 blocks stored in a bounded O(1) LRU index (with free-list reclamation and single-pass `serde_json::Value` extraction on aliased requests). Multimodal `image_url` / base64 payloads are digested directly from borrowed JSON slices without copying multi-megabyte strings.
- **Soft-PD + weighted heterogeneous scheduling & adaptive KV feedback (`src/router.rs`, `src/metrics.rs`)**: Tracks router-local `inflight_requests` and `inflight_prefill_tokens` with RAII drop guards, plus a lock-free 256-sample rolling TTFT ring (`p50`/`p95`/`avg` ms in `/status`). Automatically clears stale warm-prefix entries when an upstream `flare` replica restarts (`flare_uptime_seconds` drop or monotonic cache-counter reset), and scales down prefix stickiness under active KV eviction thrash (`>90%` KV usage with shrinking cached tokens or collapsing recent cache hit rate). Optional per-backend `--backend name=url,weight=<W>` (or `,w=<W>`) uses queueing-theory projected normalized load `(active + 1) / weight` and scale-invariant `--max-prefix-imbalance`. Prefill tokens release on the **first non-empty upstream response/SSE chunk (TTFT)** or on drop/abort.
- **Live backend drain / undrain (`src/router.rs`, `src/proxy.rs`)**: Zero-restart backend isolation via opt-in `--admin-listen` (loopback-only unless a bearer token is configured) and/or `IRIS_ADMIN_TOKEN` / `--admin-token-file` (constant-time auth). Draining stops routing new requests immediately, lets in-flight SSE streams finish naturally, keeps background health scraping active, and preserves the warm prefix LRU (or optionally clears a backend's prefix bits with `?clear_prefix=true`).
- **Declarative JSON config & live reload (`src/config.rs`)**: `--config iris.json` defines backends, weights, multi-target aliases, and policy settings without fragile shell quoting (`|`), and supports atomic Tier-1 live reload via `SIGHUP` (Unix) or `POST /admin/reload` (all platforms) to update weights, aliases, policy, and thresholds while keeping the prefix LRU warm.
- **Race-free stale-scrape completion tracking & instant token rates (`src/metrics.rs`, `src/router.rs`)**: Captures each backend's router completion counter before `/metrics` scrapes so stale `flare_active_requests` never cause phantom evictions on rapid back-to-back turns, and tracks monotonic-clock instant decode and prefill `tok/s` from `flare_generated_tokens_total` and `flare_prefill_tokens_total`.
- **Selene intake-pressure awareness (`src/metrics.rs`, `src/router.rs`)**: Scrapes native Flare gauges including `flare_host_cache_inbound_waiting` and labeled `flare_host_cache_pool_refusal_drops_total{reason="..."}` (tracked as per-scrape deltas), steering new traffic away from replicas experiencing Selene host-cache intake backpressure.
- **Full native Flare `/metrics` aggregation**: Serves strict OpenMetrics-compliant aggregated `flare_*` metrics alongside `iris_*` router counters/histograms (`iris_backend_draining`, `iris_ttft_seconds`, etc.) and `flare_proxy_healthy_backends`, plus drop-in `GET /metrics?format=json` (and `Accept: application/json`) aggregation.
- **Single, multi-target, and wildcard model aliases (`--alias` / JSON config)**: Repeatable `--alias ALIAS=TARGET1[|TARGET2|*][?k1=v1,k2=v2]` or declarative JSON `aliases` normalizes heterogeneous backend model names under one unified alias, injects default `"core_parameters"` (caller-supplied keys always win), merges matching backends and sums `flare.max_concurrency` in `/v1/models`, hashes prefixes canonically across heterogeneous tiers, and rewrites `"model"` per selected backend (including across failover).

## Quick Start

### Basic dual-replica Soft-PD cluster with loopback admin control

```bash
iris \
  --listen 0.0.0.0:8050 \
  --admin-listen 127.0.0.1:9050 \
  --backend replica-a=http://127.0.0.1:8051 \
  --backend replica-b=http://127.0.0.1:8052 \
  --policy soft-pd

# Isolate replica-b without restarting iris or losing warm prefix LRU
curl -X POST http://127.0.0.1:9050/admin/backends/replica-b/drain
# Re-admit replica-b when maintenance / benchmarking finishes
curl -X POST http://127.0.0.1:9050/admin/backends/replica-b/undrain
```

### Declarative JSON config (`--config iris.json`) with live reload

```json
{
  "listen": "0.0.0.0:8055",
  "admin_listen": "127.0.0.1:9055",
  "policy": "soft-pd",
  "max_prefix_imbalance": 1,
  "shutdown_timeout_ms": 30000,
  "backends": [
    { "id": "fast-pair0", "url": "http://127.0.0.1:8053", "weight": 5.0 },
    { "id": "fast-pair1", "url": "http://127.0.0.1:8054", "weight": 5.0 },
    { "id": "bulk-pair0", "url": "http://127.0.0.1:8061", "weight": 1.0 },
    { "id": "bulk-pair1", "url": "http://127.0.0.1:8062", "weight": 1.0 }
  ],
  "aliases": [
    {
      "alias": "unified-model",
      "targets": ["Model-Fast-Quant", "Model-Bulk-Quant"],
      "core_parameters": { "enable_thinking": true }
    }
  ]
}
```

```bash
iris --config iris.json

# Hot-reload weights, aliases, policy, or thresholds without dropping streams or prefix LRU:
kill -HUP $(pgrep -x iris)
# Or cross-platform (Linux / Windows) via admin endpoint:
curl -X POST http://127.0.0.1:9055/admin/reload
```

Backends on the CLI may be specified as `http://host:port[,weight=W][,draining=true]` (auto-named `backend-0`, `backend-1`, ...) or `name=http://host:port[,weight=W][,draining=true]` (shorthand `,w=W` is also accepted; default weight is `1.0`). Explicit CLI flags override `--config` values at startup.

## CLI Options

| Flag | Default | Description |
| --- | --- | --- |
| `--config` | *(optional)* | Declarative JSON config file (`iris.json`); supports live Tier-1 reload via `SIGHUP` / `POST /admin/reload` |
| `--listen` | `0.0.0.0:8050` | Bind address (`host:port`) |
| `--admin-listen` | *(disabled)* | Optional dedicated admin listener (`host:port`). Loopback binds need no token; non-loopback binds refuse startup unless `IRIS_ADMIN_TOKEN` or `--admin-token-file` is set |
| `--admin-token-file` | *(disabled)* | File containing admin bearer token (overridden by `IRIS_ADMIN_TOKEN` env var; never passed in argv). Also enables authenticated `/admin/*` on `--listen` |
| `--backend` | *(required unless in `--config`)* | Upstream backend URL (`http://host:port` or `name=http://host:port[,weight=W][,draining=true]`) |
| `--alias` | *(optional, repeatable)* | Model alias preset (`ALIAS=TARGET1[|TARGET2|*][?k1=v1,k2=v2]`) with optional default `core_parameters` |
| `--policy` | `soft-pd` | Routing policy: `soft-pd`, `prefix`, or `least-loaded` |
| `--shared-selene` | `false` | Reduce prefix stickiness on busy/prefilling backends sharing a Selene KV pool |
| `--max-prefix-imbalance` | `1` (with `--shared-selene`), `2` (without) | Max active-request lead a prefix-sticky backend may hold before spilling (`0` disables spillover) |
| `--metrics-interval-ms` | `500` | Background Flare `/metrics` scrape interval in milliseconds (`0` disables polling) |
| `--prefill-busy-threshold` | `4096` | Uncached prefill token threshold for Soft-PD prefill-isolation steering |
| `--prefix-lru-entries` | `32768` | Maximum chained block hashes retained in the bounded prefix LRU index |
| `--connect-timeout-ms` | `5000` | Upstream TCP connect timeout in milliseconds |
| `--shutdown-timeout-ms` | `30000` | Graceful shutdown drain timeout in milliseconds for active SSE streams (`0` exits immediately) |
| `--max-body-bytes` | `268435456` | Maximum buffered inference request body size in bytes (256 MiB) |
| `--unhealthy-threshold` | `3` | Consecutive failed background health polls before marking a backend unhealthy |

## Endpoints

| Endpoint | Description |
| --- | --- |
| `GET /health`, `GET /healthz` | Returns `200 OK` when not shutting down and at least one non-draining backend is healthy, `503 Service Unavailable` otherwise |
| `GET /status`, `GET /proxy/status` | JSON snapshot of backend health, drain state, instant decode/prefill `tok/s`, live rolling `ttft` (`p50`/`p95`/`avg` ms), in-flight requests/prefill tokens, prefix-hit rate, Soft-PD steers, and configured aliases |
| `GET /metrics` | Aggregated native `flare_*` Prometheus metrics + `flare_proxy_healthy_backends` + `iris_*` router metrics (`iris_requests_total`, `iris_prefix_hits_total`, `iris_soft_pd_steers_total`, `iris_backend_inflight_requests`, `iris_backend_inflight_prefill_tokens`, `iris_backend_healthy`, `iris_backend_draining`, `iris_backend_restarts_total`, `iris_prefix_lru_entries`, `iris_ttft_seconds`, `iris_uptime_seconds`) |
| `GET /metrics?format=json` | Aggregated native Flare JSON metrics (also triggered by `Accept: application/json`) |
| `GET /v1/models` | Deduplicated model list with summed `flare.max_concurrency` across non-draining healthy replicas and advertised `--alias` entries |
| `POST /v1/chat/completions`, `/v1/completions`, `/v1/responses` | Prefix-aware / Soft-PD routed inference with alias rewriting, zero-copy SSE streaming, and `x-iris-backend` / `x-iris-reason` headers |
| `* /v1/*` | Routed pass-through to the optimal healthy non-draining backend (with alias rewriting on `POST`) |
| `GET /admin/backends` | *(Admin only — disabled by default)* List backends with weight, health, draining flag, and in-flight counts |
| `POST /admin/backends/{id}/drain` | *(Admin only)* Mark backend draining (`?clear_prefix=true` also clears its warm prefix bits) |
| `POST /admin/backends/{id}/undrain` | *(Admin only)* Re-admit a drained backend to routing |
| `POST /admin/reload` | *(Admin only)* Atomically reload `--config` JSON file (weights, aliases, policy, thresholds, explicit drain flags) |

> **Admin security note:** `iris` intentionally stays TLS-free to keep the server binary lean (11 core crates). Bind `--admin-listen` to loopback (`127.0.0.1`) or place bearer-authenticated admin endpoints behind an encrypted transport (SSH tunnel, Tailscale, or TLS reverse proxy).

## Live Dashboard (`iris top`)

Built into the default `tui` feature (enabled by default; disable with `--no-default-features` for the lean 11-crate server-only build), `iris top` renders a live, colorful Iris Prism terminal dashboard polling `GET /status` over the existing `hyper` HTTP/1.1 client (no TLS/reqwest bloat, compatible with `v0.1.0` through `v0.5.0+` routers):

```bash
# Single cluster (defaults to http://127.0.0.1:8052, 250 ms refresh)
iris top http://192.0.2.10:8055

# Multi-cluster monitoring with parallel polling, Tab / 1-9 switching, and live node drain/undrain (`↑/↓` + `d`/`D`)
iris top --admin-token-file ~/.iris-admin.token \
  funnel=http://192.0.2.10:8055 pair=http://192.0.2.10:8052 spark=http://192.0.2.20:8050

# Or point a target at a separate loopback/SSH-tunneled admin listener (no token needed on loopback)
iris top funnel=http://127.0.0.1:8055,admin=http://127.0.0.1:9055

# Single colorful ANSI frame directly to stdout (great for SSH/CI/scripts)
iris top http://192.0.2.10:8055 --once

# Plain monochrome frame (also honors NO_COLOR)
iris top http://192.0.2.10:8055 --once --no-color
```

| Option / Hotkey | Behavior |
| --- | --- |
| `[URL...]` | One or more target `iris` URLs (`http://host:port`, `host:port`, or `label=http://host:port[,admin=http://host:port]`; default `http://127.0.0.1:8052`) |
| `--admin-token-file <PATH>` | Admin bearer token file for interactive `d`/`D` drain/undrain (overridden by `IRIS_ADMIN_TOKEN`; falls back to `IRIS_ADMIN_TOKEN_FILE`) |
| `--interval-ms <MS>` | Poll interval in milliseconds, clamped to `100..=10000` (default `250`) |
| `--once` | Fetch one snapshot per target in parallel, print ANSI frame(s) to stdout, and exit |
| `--no-color` | Disable ANSI colors (also respects `NO_COLOR`) |
| `↑` / `↓` · `j` / `k` | Select a backend in the active cluster (`▸` cursor follows backend ID across sorts) |
| `d` · `D` | Toggle the selected backend OFF (`drain`) / ON (`undrain`); `D` drains and clears its warm prefix LRU (`?clear_prefix=true`) |
| `Tab` / `Shift-Tab` · `[` / `]` · `1`–`9` | Switch active cluster tab (preserving per-cluster sparkline history) |
| `q` / `Esc` / `Ctrl-C` | Quit cleanly and restore terminal state |
| `p` / `Space` | Pause / resume polling |
| `r` | Reset 60-sample activity sparkline history for the active cluster |
| `+` / `=` · `-` | Speed up (toward `100 ms`) or slow down (toward `5000 ms`) refresh rate |
| `f` · `s` | Toggle compact vs. wide backend table (`f`); cycle sort order (`order`/`load`/`weight`/`id`) (`s`) |

## Prebuilt Binaries

Tagged releases (`v*`) publish verified prebuilt archives and `SHA256SUMS.txt` on [GitHub Releases](https://github.com/FujitsuPolycom/iris/releases) for:
- `x86_64-unknown-linux-gnu` (full TUI + `-headless` 11-crate server build, Ubuntu 24.04 / GLIBC 2.39+)
- `aarch64-unknown-linux-gnu` (full TUI + `-headless` 11-crate server build for GB10 / ARM64 Linux)
- `x86_64-pc-windows-msvc` (`iris.exe` with `iris top` TUI)
- `aarch64-apple-darwin` (Apple Silicon macOS with `iris top` TUI)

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
- **Embedding**: Clean `IrisBuilder` / `IrisServer` facade in `src/lib.rs` and modular TUI (`src/tui/{mod,model,render}.rs`) gated behind the default `tui` feature
- **Dependencies**: 11 lean core crates (`blake3`, `bytes`, `clap`, `http`, `http-body`, `http-body-util`, `hyper`, `hyper-util`, `serde`, `serde_json`, `tokio`), plus 2 optional MIT TUI crates (`ratatui`, `crossterm`) gated behind the default `tui` feature (`--no-default-features` compiles with zero TUI dependencies)
