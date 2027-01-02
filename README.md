# iris

A lean, pure-Rust, HyperFlare-native prefix-aware and Soft-PD (Prefill-Decode isolation) HTTP/1.1 + HTTP/2 (`h2c`) gRPC + SSE load balancer with a live multi-cluster TUI (`iris top`).

`Apache-2.0` · Rust `2024` (MSRV `1.88`) · `#![forbid(unsafe_code)]` · **11 direct core crates** (`--no-default-features`)

![iris top — live 4x TP2 SM120 + GB10 HyperFlare cluster](docs/iris-top.png)

## Features

- **Prefix-Sticky + Soft-PD & Disaggregated PD scheduling:** Chained 256-byte BLAKE3 prefix blocks + multi-turn anchors (zero-copy base64 image hashing, single-pass JSON), TTFT prefill release, weighted heterogeneous tiers (`weight=W`), automatic shared-Selene pool grouping via `GET /v1/model/info` (`flare.selene.scope_id`), disaggregated Decode awareness (relaxes Soft-PD on healthy remote-prefill nodes and penalizes `strict_failed` / `fallback` handoffs), and Selene intake backpressure avoidance.
- **Request priorities, fast-tier slush reserves & slow-tier backfill queue:** Tag requests via `x-iris-priority: high|normal|low` (stripped upstream, echoed on responses) or alias defaults (`?iris_priority=high` / JSON `"priority"`), reserve fast-tier slots (`reserve=N`) exclusively for `high`-priority traffic, cap slow-tier occupancy (`soft_cap=N`) with a model-aware priority backfill queue (`--max-queue-depth`) that backfills queued work onto newly freed fast slots first (with configurable `--soft-cap-wait-ms` burst release, zero cross-model HOL blocking, and `429 Retry-After: 1` when full).
- **Hot-load adapter cohort-sticky routing:** Polls `GET /v1/adapters` (and serves merged `/v1/adapters`), canonicalizes JSON & `multipart/form-data` `"adapters"` cohorts on `/v1/images/{generations,edits}` and `/v1/videos` identically to Helios, and pins requests to replicas already patched to that VRAM cohort (avoiding full-drain weight reloads).
- **Auto restart recovery & adaptive KV feedback:** Detects upstream `flare` restarts (`flare_uptime_seconds` or monotonic counter drops), auto-clears only that backend's prefix LRU, `/v1/responses` pins, and `ContinuationService` pins and refreshes `/v1/models`, and dials down prefix stickiness (`0.35×`) under KV eviction thrash (`>90%` KV).
- **Zero-copy HTTP/1.1 + HTTP/2 (`h2c`) gRPC + SSE & browser compat:** Automatic pre-response failover, merged `/v1/models` (summed `flare.max_concurrency`), bounded LRU replica pinning for `/v1/responses` (`previous_response_id` + `GET`/`DELETE`/`cancel`/`input_items`) and `flare code` gRPC (`/flare.continuations.v1.ContinuationService/*`, including streaming `Append` and bidirectional `Session`), strips browser `Origin` / `Sec-Fetch-*` headers for Helios `v0.7.10+`, graceful `SIGTERM` stream draining (`--shutdown-timeout-ms`), end-to-end `x-request-id` tracing, and `x-iris-backend` / `x-iris-reason` headers.
- **Model aliases & live ops:** Single, multi-target (`|`), and wildcard (`*`) aliases with default `core_parameters`; opt-in fail-closed admin drain/undrain (`--admin-listen` / `--admin-token-file` / `IRIS_ADMIN_TOKEN`); declarative `--config iris.json` with atomic `SIGHUP` / `POST /admin/reload`.
- **Full Flare `/metrics` aggregation & `iris top`:** Aggregated Prometheus & JSON (`?format=json`) metrics plus an interactive multi-cluster TUI with confirmed node drain/undrain, selectable themes, and toggleable HyperFlare-style Braille activity graphs (`g`).

## Install

Download verified prebuilt binaries (`x86_64` & `aarch64` Linux full/headless built on Ubuntu 24.04 / `GLIBC >= 2.34`, Windows, macOS) + `SHA256SUMS.txt` from [GitHub Releases](https://github.com/FujitsuPolycom/iris/releases):

```bash
ARCH=$(uname -m)
curl -fsSL "https://github.com/FujitsuPolycom/iris/releases/download/v0.11.2/iris-v0.11.2-${ARCH}-unknown-linux-gnu.tar.gz" \
  | tar -xz -C /tmp iris
sudo install -m 0755 /tmp/iris /usr/local/bin/iris && rm -f /tmp/iris
```

Or build from source:

```bash
cargo build --release --locked                        # full (with iris top TUI)
cargo build --release --locked --no-default-features  # 11-crate server-only binary
```

## Quick Start

```bash
iris \
  --listen 0.0.0.0:8050 \
  --admin-listen 127.0.0.1:9050 \
  --backend replica-a=http://127.0.0.1:8051,weight=5,reserve=2 \
  --backend replica-b=http://127.0.0.1:8052,weight=1,soft_cap=8 \
  --max-queue-depth 64 --soft-cap-wait-ms 15000 \
  --policy soft-pd \
  --alias 'unified=Model-Fast|Model-Bulk?enable_thinking=true' \
  --alias 'interactive=Model-Fast|Model-Bulk?iris_priority=high'
```

Declarative JSON config (`iris --config iris.json`) supports live reload via `kill -HUP <pid>` or `POST /admin/reload` without dropping active streams or warm prefix LRU:

```json
{
  "listen": "0.0.0.0:8055",
  "admin_listen": "127.0.0.1:9055",
  "policy": "soft-pd",
  "max_prefix_imbalance": 1,
  "max_queue_depth": 64,
  "queue_timeout_ms": 60000,
  "soft_cap_wait_ms": 15000,
  "backends": [
    { "id": "fast-0", "url": "http://127.0.0.1:8053", "weight": 5.0, "reserve": 2 },
    { "id": "bulk-0", "url": "http://127.0.0.1:8061", "weight": 1.0, "soft_cap": 8 }
  ],
  "aliases": [
    { "alias": "unified", "targets": ["Model-Fast", "Model-Bulk"] },
    { "alias": "interactive", "targets": ["Model-Fast", "Model-Bulk"], "priority": "high" }
  ]
}
```

## CLI Options & Endpoints

| Flag | Default | Description |
| --- | --- | --- |
| `--config <PATH>` | *(none)* | JSON config file (live-reloadable via `SIGHUP` / `POST /admin/reload`) |
| `--listen <ADDR>` | `0.0.0.0:8050` | Proxy HTTP/1.1 + HTTP/2 (`h2c`) bind address |
| `--admin-listen <ADDR>` | *(disabled)* | Dedicated admin listener (non-loopback requires `IRIS_ADMIN_TOKEN` or `--admin-token-file`) |
| `--admin-token-file <PATH>` | *(disabled)* | Bearer token file (overridden by `IRIS_ADMIN_TOKEN`; also enables `/admin/*` on `--listen`) |
| `--backend <SPEC>` | *(required)* | `[name=]http://host:port[,weight=W][,draining=true][,reserve=N][,soft_cap=N]` (repeatable) |
| `--alias <SPEC>` | *(none)* | `ALIAS=TARGET1[\|TARGET2\|*][?k=v,iris_priority=high\|normal\|low]` (repeatable) |
| `--max-queue-depth` | `0` *(off)* | Bounded priority backfill queue capacity (`429 Retry-After: 1` when full) |
| `--queue-timeout-ms` / `--soft-cap-wait-ms` | `60000` / `15000` | Max queue wait (`503` on timeout) / wait before bursting above `soft_cap` (`0` disables burst) |
| `--policy` | `soft-pd` | `soft-pd`, `prefix`, or `least-loaded` |
| `--shared-selene` | `false` | Spill prefix-sticky traffic across peers sharing a Selene KV pool |
| `--max-prefix-imbalance` | `1` / `2` | Max active lead before spilling (`1` with `--shared-selene`, `2` without, `0` disables) |
| `--metrics-interval-ms` | `500` | Background `/metrics` scrape interval (`0` disables polling) |
| `--prefill-busy-threshold` | `4096` | Uncached token threshold for Soft-PD prefill steering |
| `--prefix-lru-entries` | `32768` | Bounded prefix block LRU capacity |
| `--connect-timeout-ms` / `--shutdown-timeout-ms` | `5000` / `30000` | Upstream connect timeout / graceful `SIGTERM` drain window |
| `--max-body-bytes` / `--unhealthy-threshold` | `256 MiB` / `3` | Request body limit / consecutive failed probes before unhealthy |

- **Proxy:** `POST /v1/{chat/completions,completions,responses}`, `POST /v1/{images/generations,images/edits,videos}`, `* /v1/*`, `POST /flare.continuations.v1.ContinuationService/*` (`h2c` HTTP/2 gRPC; multi-backend `Session` routes on Frame 1 or `x-iris-continuation-id` metadata, optional `x-iris-model` for unpinned RPCs), `GET /v1/{models,adapters}`, `GET /health[z]`, `GET /status`, `GET /metrics[?format=json]`
- **Admin (opt-in, TLS-free — bind loopback or front with SSH/Tailscale/TLS):** `GET /admin/backends`, `POST /admin/backends/{id}/drain[?clear_prefix=true]`, `POST /admin/backends/{id}/undrain`, `POST /admin/reload`

## Live Dashboard (`iris top`)

```bash
iris top --admin-token-file ~/.iris-admin.token \
  funnel=http://192.0.2.10:8055 pair=http://192.0.2.10:8052 spark=http://192.0.2.20:8050

# Or loopback/SSH-tunneled admin URL per target, snapshot mode, or custom theme:
iris top funnel=http://127.0.0.1:8055,admin=http://127.0.0.1:9055 --theme nord
iris top http://192.0.2.10:8055 --once --no-color
```

| Flag / Key | Behavior |
| --- | --- |
| `--theme <NAME>` / `t` | Cycle & persist color theme: `slate` *(default)*, `nord`, `amber`, `mono`, `prism` (`--theme` > `IRIS_THEME` > saved `top.json`) |
| `--activity-style` / `g` | Toggle & persist `Live Activity` style: `bars` *(sparklines)* or `graphs` *(HyperFlare Braille 120s charts)* (`--activity-style` > `IRIS_ACTIVITY_STYLE` > `top.json`) |
| `--admin-token-file` | Bearer token file for `d`/`D` (`IRIS_ADMIN_TOKEN` > flag > `IRIS_ADMIN_TOKEN_FILE`) |
| `--interval-ms` / `--once` / `--no-color` | Poll rate (`100..=10000` ms, default `250`), single-frame stdout dump, monochrome |
| `↑`/`↓` · `j`/`k` · `d` · `D` | Select backend (`▸`) · toggle OFF (`drain`) / ON (`undrain`) · drain + clear prefix LRU *(confirms with `y`/`Enter`)* |
| `Tab` / `1`–`9` · `f` · `s` | Switch cluster tabs · toggle wide/compact · cycle sort (`order`/`load`/`weight`/`id`) |
| `p`/`Space` · `r` · `+`/`-` · `q` | Pause · reset activity history & peaks *(confirms with `y`/`Enter`)* · adjust rate · quit *(confirms with `y`/`Enter`; `Ctrl+C` exits immediately)* |

## Embed & Test

Embed directly in Rust via `iris::IrisBuilder` / `iris::IrisServer` (`src/lib.rs`). Run the full suite:

```bash
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo clippy --no-default-features --all-targets -- -D warnings
cargo test --release --locked && cargo test --release --locked --no-default-features
```
