#![cfg(feature = "tui")]

use std::collections::VecDeque;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use tokio::net::TcpListener;

use iris::metrics::{FlareMetrics, HealthState};
use iris::proxy::{ProxyConfig, ProxyState, serve};
use iris::router::{
    Router, RouterConfig, RoutingPolicy, TtftSummary, parse_backend_spec, parse_model_alias,
};
use iris::tui::{
    AliasStatus, BackendStatus, HISTORY_LEN, MetricHistory, SortMode, StatusSnapshot, TargetSpec,
    TopApp, build_http_client, clamp_interval_ms, draw, fetch_status, format_latency_ms,
    format_tok_rate, format_tokens, format_uptime, format_weight, normalize_target_url,
    parse_target_spec, render_once_frame, render_sparkline,
};

fn key_press(code: KeyCode) -> KeyEvent {
    KeyEvent {
        code,
        modifiers: KeyModifiers::NONE,
        kind: KeyEventKind::Press,
        state: KeyEventState::NONE,
    }
}

fn sample_idle_4_backend_snapshot() -> StatusSnapshot {
    StatusSnapshot {
        status: "ok".to_owned(),
        uptime_s: 9834.831,
        policy: "soft-pd".to_owned(),
        shared_selene: false,
        max_prefix_imbalance: 1,
        prefill_busy_threshold: 4096,
        healthy_backends: 4,
        total_backends: 4,
        prefix_lru_entries: 3079,
        prefix_lru_capacity: 32768,
        total_inflight_requests: 1,
        total_inflight_prefill_tokens: 390,
        total_routed: 44,
        total_prefix_hits: 27,
        prefix_hit_rate: 27.0 / 44.0,
        total_soft_pd_steers: 2,
        aliases: vec![AliasStatus {
            alias: "unified-v4".to_owned(),
            target_model: "Model-Fast-2.75bpw".to_owned(),
            target_models: vec!["Model-Fast-2.75bpw".to_owned(), "Model-Bulk-FP8".to_owned()],
            core_parameters: Default::default(),
        }],
        backends: vec![
            BackendStatus {
                id: "fast-pair0".to_owned(),
                url: "http://192.0.2.10:8053".to_owned(),
                weight: 5.0,
                health: HealthState::Healthy,
                inflight_requests: 0,
                inflight_prefill_tokens: 0,
                routed_total: 19,
                prefix_hits_total: 17,
                soft_pd_steers_total: 0,
                least_loaded_total: 2,
                max_concurrency: 16,
                telemetry: FlareMetrics {
                    scraped: true,
                    active_requests: 0,
                    free_request_slots: 16,
                    total_kv_tokens: 2_523_136,
                    cached_kv_tokens: 1_355_392,
                    free_kv_tokens: 192_896,
                    generated_tokens_last_minute: 1284,
                    cache_hits_total: 1101,
                    cache_lookups_total: 1205,
                    cache_reused_tokens_total: 79_432_536,
                    ..FlareMetrics::default()
                },
                ..BackendStatus::default()
            },
            BackendStatus {
                id: "fast-pair1".to_owned(),
                url: "http://192.0.2.10:8054".to_owned(),
                weight: 5.0,
                health: HealthState::Healthy,
                inflight_requests: 1,
                inflight_prefill_tokens: 390,
                routed_total: 17,
                prefix_hits_total: 9,
                soft_pd_steers_total: 2,
                least_loaded_total: 6,
                max_concurrency: 16,
                telemetry: FlareMetrics {
                    scraped: true,
                    active_requests: 1,
                    free_request_slots: 15,
                    kv_cache_usage_ratio: 0.0125,
                    total_kv_tokens: 2_510_208,
                    cached_kv_tokens: 1_575_296,
                    free_kv_tokens: 19_456,
                    generated_tokens_last_minute: 648,
                    cache_hits_total: 1348,
                    cache_lookups_total: 1386,
                    cache_reused_tokens_total: 130_478_857,
                    ..FlareMetrics::default()
                },
                ..BackendStatus::default()
            },
            BackendStatus {
                id: "bulk-pair-a".to_owned(),
                url: "http://192.0.2.21:8052".to_owned(),
                weight: 1.0,
                health: HealthState::Healthy,
                routed_total: 5,
                prefix_hits_total: 1,
                least_loaded_total: 4,
                max_concurrency: 32,
                telemetry: FlareMetrics {
                    scraped: true,
                    free_request_slots: 32,
                    total_kv_tokens: 1_683_456,
                    cached_kv_tokens: 696_832,
                    free_kv_tokens: 15_872,
                    cache_hits_total: 221,
                    cache_lookups_total: 299,
                    cache_reused_tokens_total: 10_537_612,
                    ..FlareMetrics::default()
                },
                ..BackendStatus::default()
            },
            BackendStatus {
                id: "bulk-pair-b".to_owned(),
                url: "http://192.0.2.22:8051".to_owned(),
                weight: 1.0,
                health: HealthState::Healthy,
                routed_total: 3,
                least_loaded_total: 3,
                max_concurrency: 32,
                telemetry: FlareMetrics {
                    scraped: true,
                    free_request_slots: 32,
                    total_kv_tokens: 1_630_208,
                    cached_kv_tokens: 858_624,
                    free_kv_tokens: 173_568,
                    cache_hits_total: 417,
                    cache_lookups_total: 493,
                    cache_reused_tokens_total: 20_993_837,
                    ..FlareMetrics::default()
                },
                ..BackendStatus::default()
            },
        ],
        ..StatusSnapshot::default()
    }
}

fn sample_heavy_pressure_snapshot() -> StatusSnapshot {
    let mut snap = sample_idle_4_backend_snapshot();
    snap.shared_selene = true;
    snap.healthy_backends = 3;
    snap.total_inflight_requests = 14;
    snap.total_inflight_prefill_tokens = 128_000;
    snap.backends[0].inflight_requests = 14;
    snap.backends[0].inflight_prefill_tokens = 128_000;
    snap.backends[0].errors_total = 3;
    snap.backends[0].telemetry.active_requests = 15;
    snap.backends[0].telemetry.pending_requests = 4;
    snap.backends[0].telemetry.parked_requests = 2;
    snap.backends[0].telemetry.swapped_requests = 1;
    snap.backends[0].telemetry.preemptions_total = 5;
    snap.backends[0].telemetry.host_cache_inbound_waiting = 6;
    snap.backends[0]
        .telemetry
        .host_cache_pool_refusal_drops_total = 2;
    snap.backends[0].telemetry.kv_cache_usage_ratio = 0.91;
    snap.backends[0].telemetry.generated_tokens_last_minute = 36_000;
    snap.backends[3].health = HealthState::Unhealthy;
    snap
}

#[test]
fn url_normalization_and_interval_clamping() {
    assert_eq!(
        normalize_target_url("http://192.0.2.10:8055").unwrap(),
        "http://192.0.2.10:8055"
    );
    assert_eq!(
        normalize_target_url("http://192.0.2.10:8055/").unwrap(),
        "http://192.0.2.10:8055"
    );
    assert_eq!(
        normalize_target_url("http://192.0.2.10:8055/status").unwrap(),
        "http://192.0.2.10:8055"
    );
    assert_eq!(
        normalize_target_url("192.0.2.10:8055").unwrap(),
        "http://192.0.2.10:8055"
    );
    assert!(normalize_target_url("https://192.0.2.10:8055").is_err());
    assert!(normalize_target_url("   ").is_err());

    assert_eq!(clamp_interval_ms(10), 100);
    assert_eq!(clamp_interval_ms(250), 250);
    assert_eq!(clamp_interval_ms(99_999), 10_000);
}

#[test]
fn status_json_deserializes_v0_1_and_v0_2_payloads() {
    let v01 = r#"{
        "status": "ok",
        "uptime_s": 14814.337,
        "policy": "soft-pd",
        "shared_selene": false,
        "prefill_busy_threshold": 4096,
        "healthy_backends": 2,
        "total_backends": 2,
        "prefix_lru_entries": 6,
        "prefix_lru_capacity": 32768,
        "total_routed": 3,
        "total_prefix_hits": 1,
        "prefix_hit_rate": 0.3333,
        "aliases": [{
            "alias": "fast",
            "target_model": "Model-V1",
            "core_parameters": {}
        }],
        "backends": [{
            "id": "pair0",
            "url": "http://127.0.0.1:8053",
            "health": "healthy",
            "max_concurrency": 16,
            "routed_total": 3,
            "telemetry": {
                "scraped": true,
                "total_kv_tokens": 2523136,
                "generated_tokens_last_minute": 1200
            }
        }]
    }"#;
    let parsed_v01: StatusSnapshot = serde_json::from_str(v01).expect("v0.1.0 JSON should parse");
    assert_eq!(parsed_v01.backends.len(), 1);
    assert!((parsed_v01.backends[0].weight - 1.0).abs() < 1e-9);
    assert_eq!(parsed_v01.aliases[0].effective_targets(), vec!["Model-V1"]);
    assert!((parsed_v01.total_tok_per_sec() - 20.0).abs() < 1e-6);

    let v02 = r#"{
        "status": "ok",
        "uptime_s": 120.5,
        "policy": "prefix",
        "shared_selene": true,
        "healthy_backends": 1,
        "total_backends": 1,
        "aliases": [{
            "alias": "unified",
            "target_model": "Model-A",
            "target_models": ["Model-A", "Model-B"],
            "core_parameters": {"enable_thinking": true}
        }],
        "backends": [{
            "id": "fast-0",
            "url": "http://192.0.2.10:8053",
            "weight": 5.0,
            "health": "sleeping",
            "max_concurrency": 16,
            "telemetry": {
                "scraped": true,
                "sleeping": true,
                "total_kv_tokens": 1000000
            }
        }]
    }"#;
    let parsed_v02: StatusSnapshot = serde_json::from_str(v02).expect("v0.2.0 JSON should parse");
    assert!((parsed_v02.backends[0].weight - 5.0).abs() < 1e-9);
    assert_eq!(parsed_v02.backends[0].health, HealthState::Sleeping);
    assert_eq!(
        parsed_v02.aliases[0].effective_targets(),
        vec!["Model-A", "Model-B"]
    );
}

#[test]
fn formatting_ring_buffer_and_sparkline_helpers() {
    assert_eq!(format_tokens(0), "0");
    assert_eq!(format_tokens(390), "390");
    assert_eq!(format_tokens(4_096), "4.1K");
    assert_eq!(format_tokens(128_000), "128K");
    assert_eq!(format_tokens(8_347_008), "8.35M");
    assert_eq!(format_tokens(241_442_842), "241.4M");
    assert_eq!(format_tokens(1_250_000_000), "1.25B");

    assert_eq!(format_tok_rate(0.0), "0.0");
    assert_eq!(format_tok_rate(32.2), "32.2");
    assert_eq!(format_tok_rate(1_250.0), "1.25K");

    assert_eq!(format_uptime(45.0), "45s");
    assert_eq!(format_uptime(125.0), "2m 05s");
    assert_eq!(format_uptime(9834.8), "2h 43m");
    assert_eq!(format_uptime(100_000.0), "1d 03h");

    assert_eq!(format_weight(5.0), "w=5");
    assert_eq!(format_weight(1.5), "w=1.5");

    let mut hist = MetricHistory::default();
    let mut snap = sample_idle_4_backend_snapshot();
    for i in 0..(HISTORY_LEN + 15) {
        snap.total_inflight_prefill_tokens = (i as u64) * 100;
        hist.push_snapshot(&snap);
    }
    assert_eq!(hist.len(), HISTORY_LEN);
    assert_eq!(
        hist.peak_inflight_prefill,
        ((HISTORY_LEN + 14) as u64) * 100
    );

    let spark = render_sparkline(&VecDeque::from([0, 25, 50, 75, 100]), 8);
    assert_eq!(spark.chars().count(), 8);
    assert!(spark.starts_with("···"));
    assert!(spark.ends_with('█'));

    hist.reset();
    assert!(hist.is_empty());
    assert_eq!(hist.peak_inflight_prefill, 0);
}

#[test]
fn interactive_hotkeys_and_windows_release_filter() {
    let mut app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, false);
    app.apply_snapshot(sample_idle_4_backend_snapshot());

    // Key release events (common on Windows) must be ignored.
    let release_p = KeyEvent {
        code: KeyCode::Char('p'),
        modifiers: KeyModifiers::NONE,
        kind: KeyEventKind::Release,
        state: KeyEventState::NONE,
    };
    assert!(!app.handle_key(release_p));
    assert!(!app.paused);

    assert!(!app.handle_key(key_press(KeyCode::Char('p'))));
    assert!(app.paused);
    assert!(!app.handle_key(key_press(KeyCode::Char(' '))));
    assert!(!app.paused);

    assert!(!app.handle_key(key_press(KeyCode::Char('+'))));
    assert!(app.interval_ms < 250);
    assert!(!app.handle_key(key_press(KeyCode::Char('-'))));
    assert_eq!(app.interval_ms, 250);

    assert!(!app.handle_key(key_press(KeyCode::Char('f'))));
    assert!(app.compact_mode);
    assert!(!app.handle_key(key_press(KeyCode::Char('s'))));
    assert_eq!(app.sort_mode, SortMode::Load);

    assert!(!app.handle_key(key_press(KeyCode::Char('r'))));
    assert_eq!(app.history.len(), 1);

    assert!(app.handle_key(key_press(KeyCode::Char('q'))));
    assert!(app.handle_key(key_press(KeyCode::Esc)));
    let ctrl_c = KeyEvent {
        code: KeyCode::Char('c'),
        modifiers: KeyModifiers::CONTROL,
        kind: KeyEventKind::Press,
        state: KeyEventState::NONE,
    };
    assert!(app.handle_key(ctrl_c));
}

#[test]
fn test_backend_renders_idle_heavy_and_disconnected_across_sizes() {
    let sizes = [(80u16, 24u16), (120u16, 35u16), (160u16, 45u16)];

    // (a) Idle 4-backend cluster
    let mut idle_app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    idle_app.apply_snapshot(sample_idle_4_backend_snapshot());

    for (w, h) in sizes {
        let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
        terminal.draw(|f| draw(f, &idle_app)).unwrap();
        let text = render_once_frame(&idle_app, w, h);
        assert!(!text.contains('\x1b'), "no_color frame must not emit ANSI");
        assert!(text.contains("IRIS"), "missing header logo at {w}x{h}");
        assert!(text.contains("4/4"), "missing fleet health at {w}x{h}");
        assert!(text.contains("8.35M"), "missing KV total at {w}x{h}");
        assert!(text.contains("soft-pd"), "missing policy at {w}x{h}");
        assert!(text.contains("fast-pair0"), "missing backend at {w}x{h}");
        assert!(text.contains("unified-v4"), "missing alias at {w}x{h}");
    }

    // (b) Heavy prefill-busy + Selene pressure + alarms + ANSI colors enabled
    let mut heavy_app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, false);
    heavy_app.apply_snapshot(sample_heavy_pressure_snapshot());

    for (w, h) in sizes {
        let colored = render_once_frame(&heavy_app, w, h);
        assert!(
            colored.contains("\x1b[0;1;38;2;") || colored.contains(";38;2;"),
            "colored frame must emit 24-bit ANSI sequences at {w}x{h}"
        );
        assert!(
            colored.contains("shared-selene"),
            "missing shared-selene pill at {w}x{h}"
        );
        assert!(
            colored.contains("🔥"),
            "missing prefill fire badge at {w}x{h}"
        );
        assert!(
            colored.contains("3/4"),
            "missing degraded fleet health at {w}x{h}"
        );
        if w >= 120 {
            assert!(colored.contains("pk:2"), "missing parked alarm at {w}x{h}");
            assert!(colored.contains("sl:8"), "missing selene alarm at {w}x{h}");
            assert!(colored.contains("e:3"), "missing error alarm at {w}x{h}");
        }
    }

    // (c) Disconnected / reconnecting state (both before and after receiving a snapshot)
    let mut connecting_app = TopApp::new("http://192.0.2.99:8055".to_owned(), 250, true);
    connecting_app.apply_error("connection refused".to_owned());
    for (w, h) in sizes {
        let text = render_once_frame(&connecting_app, w, h);
        assert!(text.contains("RECONNECTING"), "missing status at {w}x{h}");
        assert!(
            text.contains("Connecting to Iris"),
            "missing card at {w}x{h}"
        );
    }

    // Disconnected AFTER a valid snapshot retains last fleet data + shows RECONNECTING.
    idle_app.apply_error("timeout after 3000ms".to_owned());
    let text = render_once_frame(&idle_app, 120, 35);
    assert!(text.contains("RECONNECTING"));
    assert!(text.contains("fast-pair0"));
}

#[tokio::test]
async fn fetch_status_roundtrips_against_live_local_iris_server() {
    let specs = vec![
        parse_backend_spec("pair-a=http://127.0.0.1:1,weight=5", 0).unwrap(),
        parse_backend_spec("pair-b=http://127.0.0.1:2,weight=1", 1).unwrap(),
    ];
    let aliases = vec![parse_model_alias("demo=Model-A|Model-B").unwrap()];
    let router = Router::new(
        specs,
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: true,
            aliases,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            ..ProxyConfig::default()
        },
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let _ = serve(listener, state, async move {
            let _ = rx.await;
        })
        .await;
    });

    let client = build_http_client(Duration::from_secs(2));
    let base_url = format!("http://{addr}");
    let snap = fetch_status(&client, &base_url, Duration::from_secs(2))
        .await
        .expect("fetch_status should succeed against live local iris");

    assert_eq!(snap.total_backends, 2);
    assert_eq!(snap.policy, "soft-pd");
    assert!(snap.shared_selene);
    assert_eq!(snap.backends[0].id, "pair-a");
    assert!((snap.backends[0].weight - 5.0).abs() < 1e-9);
    assert_eq!(snap.aliases.len(), 1);
    assert_eq!(snap.aliases[0].alias, "demo");

    let mut app = TopApp::new(base_url, 250, false);
    app.apply_snapshot(snap);
    let frame = render_once_frame(&app, 120, 30);
    assert!(frame.contains("pair-a"));
    assert!(frame.contains("demo"));

    let _ = tx.send(());
    let _ = srv.await;
}

#[test]
fn v04_target_specs_latency_formatting_draining_ttft_and_multi_url_tabs() {
    let labeled = parse_target_spec("funnel=192.0.2.10:8055").unwrap();
    assert_eq!(labeled.label, "funnel");
    assert_eq!(labeled.url, "http://192.0.2.10:8055");

    let bare = parse_target_spec("http://192.0.2.20:8050/").unwrap();
    assert_eq!(bare.label, "192.0.2.20:8050");
    assert_eq!(bare.url, "http://192.0.2.20:8050");
    assert!(parse_target_spec("=http://192.0.2.10:8055").is_err());

    assert_eq!(format_latency_ms(0.0), "—");
    assert_eq!(format_latency_ms(42.5), "42.5ms");
    assert_eq!(format_latency_ms(320.0), "320ms");
    assert_eq!(format_latency_ms(1_450.0), "1.45s");
    assert_eq!(format_latency_ms(12_300.0), "12.3s");

    // Deserializing v0.4.0 `/status` JSON prefers instant decode_tok_per_sec over 1m avg.
    let v04 = r#"{
        "status": "ok",
        "uptime_s": 500.0,
        "policy": "soft-pd",
        "healthy_backends": 1,
        "draining_backends": 1,
        "total_backends": 2,
        "total_decode_tok_per_sec": 412.5,
        "total_prefill_tok_per_sec": 9200.0,
        "ttft": {
            "count": 40,
            "window_samples": 40,
            "p50_ms": 42.5,
            "p95_ms": 180.0,
            "avg_ms": 65.2
        },
        "backends": [
            {
                "id": "fast-0",
                "url": "http://192.0.2.10:8053",
                "weight": 5.0,
                "health": "healthy",
                "draining": false,
                "decode_tok_per_sec": 412.5,
                "prefill_tok_per_sec": 9200.0,
                "telemetry": { "scraped": true, "generated_tokens_last_minute": 60 }
            },
            {
                "id": "fast-1",
                "url": "http://192.0.2.10:8054",
                "weight": 5.0,
                "health": "healthy",
                "draining": true,
                "decode_tok_per_sec": 0.0,
                "prefill_tok_per_sec": 0.0,
                "telemetry": { "scraped": true, "generated_tokens_last_minute": 600 }
            }
        ]
    }"#;
    let snap_a: StatusSnapshot = serde_json::from_str(v04).expect("v0.4.0 JSON must parse");
    assert!((snap_a.total_tok_per_sec() - 412.5).abs() < 1e-6);
    assert!((snap_a.total_prefill_tok_per_sec() - 9200.0).abs() < 1e-6);
    assert_eq!(snap_a.effective_draining_backends(), 1);
    assert!(snap_a.backends[1].draining);

    let mut snap_b = sample_idle_4_backend_snapshot();
    snap_b.ttft = Some(TtftSummary {
        count: 10,
        window_samples: 10,
        p50_ms: 85.0,
        p95_ms: 420.0,
        avg_ms: 110.0,
    });

    // Multi-URL app preserves independent history per target across Tab / BackTab / 1-9 switches.
    let mut app = TopApp::new_multi(
        vec![
            TargetSpec {
                label: "funnel".to_owned(),
                url: "http://192.0.2.10:8055".to_owned(),
            },
            TargetSpec {
                label: "spark".to_owned(),
                url: "http://192.0.2.20:8050".to_owned(),
            },
        ],
        250,
        true,
    );
    app.apply_snapshot_for(0, snap_a.clone());
    app.apply_snapshot_for(0, snap_a);
    app.apply_snapshot_for(1, snap_b);

    assert_eq!(app.active_target, 0);
    assert_eq!(app.history.len(), 2);

    let frame0 = render_once_frame(&app, 128, 34);
    assert!(frame0.contains("Clusters:"));
    assert!(frame0.contains("1:funnel"));
    assert!(frame0.contains("2:spark"));
    assert!(frame0.contains("DRAIN"));
    assert!(frame0.contains("drn 1"));
    assert!(frame0.contains("42.5ms"));
    assert!(frame0.contains("180ms"));
    assert!(frame0.contains("412.5 tok/s"));

    // Tab switches to target 1 with its own 1-sample history!
    assert!(!app.handle_key(key_press(KeyCode::Tab)));
    assert_eq!(app.active_target, 1);
    assert_eq!(app.history.len(), 1);
    assert_eq!(app.target_url, "http://192.0.2.20:8050");
    let frame1 = render_once_frame(&app, 128, 34);
    assert!(frame1.contains("85.0ms"));
    assert!(frame1.contains("fast-pair0"));

    // BackTab and numeric key '1'/'2' switch cleanly without losing target 0's 2-sample history.
    assert!(!app.handle_key(key_press(KeyCode::BackTab)));
    assert_eq!(app.active_target, 0);
    assert_eq!(app.history.len(), 2);
    assert!(!app.handle_key(key_press(KeyCode::Char('2'))));
    assert_eq!(app.active_target, 1);
    assert!(!app.handle_key(key_press(KeyCode::Char('1'))));
    assert_eq!(app.active_target, 0);

    // Narrow 80x24 terminal must keep multi-URL tabs, TTFT p50/p95, and draining visible without clipping!
    let narrow = render_once_frame(&app, 80, 24);
    assert!(narrow.contains("1:funnel"), "missing tab at 80x24");
    assert!(narrow.contains("[Tab/1-9]"), "missing Tab hint at 80x24");
    assert!(narrow.contains("drn 1"), "missing drain count at 80x24");
    assert!(narrow.contains("42.5ms"), "missing TTFT p50 at 80x24");
    assert!(narrow.contains("180ms"), "missing TTFT p95 at 80x24");

    // In --once mode, a disconnected cluster frame omits interactive quit prose.
    let mut once_err = TopApp::new("http://192.0.2.99:8055".to_owned(), 250, true);
    once_err.once_mode = true;
    once_err.apply_error("connection refused".to_owned());
    let err_frame = render_once_frame(&once_err, 100, 24);
    assert!(err_frame.contains("connection refused"));
    assert!(!err_frame.contains("Press q / Esc / Ctrl-C"));

    // v0.5.0 `/status` JSON renders live reuse tok/s and KV eviction alarm cleanly.
    let v05 = r#"{
        "status": "ok",
        "uptime_s": 120.0,
        "policy": "soft-pd",
        "healthy_backends": 1,
        "total_backends": 1,
        "total_decode_tok_per_sec": 300.0,
        "total_reused_tok_per_sec": 12400.0,
        "backends": [{
            "id": "pair-a",
            "url": "http://192.0.2.10:8053",
            "weight": 1.0,
            "health": "healthy",
            "reused_tok_per_sec": 12400.0,
            "recent_cache_hit_ratio": 0.18,
            "kv_eviction_pressure": true,
            "restarts_total": 1,
            "telemetry": {
                "scraped": true,
                "total_kv_tokens": 1000000,
                "kv_cache_usage_ratio": 0.94,
                "cached_kv_tokens": 150000
            }
        }]
    }"#;
    let snap_v05: StatusSnapshot = serde_json::from_str(v05).expect("v0.5.0 JSON should parse");
    assert!((snap_v05.total_reused_tok_per_sec() - 12_400.0).abs() < 1e-6);
    assert!(snap_v05.backends[0].kv_eviction_pressure);
    assert!((snap_v05.backends[0].cache_hit_rate().unwrap() - 0.18).abs() < 1e-6);

    let mut app_v05 = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    app_v05.apply_snapshot(snap_v05);
    let wide_v05 = render_once_frame(&app_v05, 128, 30);
    assert!(wide_v05.contains("12.4K/s reuse"));
    assert!(wide_v05.contains("evict"));
    assert!(wide_v05.contains("rst:1"));
    assert!(wide_v05.contains("18%"));

    // Narrow 80x24 terminal uses compact Card 2 reuse rate and compact "ev" + "r1" badges.
    let narrow_v05 = render_once_frame(&app_v05, 80, 24);
    assert!(narrow_v05.contains("12.4K/s"));
    assert!(narrow_v05.contains("ev"));
    assert!(narrow_v05.contains("r1"));

    // Mega/Giga token-rate formatting scales cleanly.
    assert_eq!(iris::tui::format_tok_rate(1_500_000.0), "1.50M");
    assert_eq!(iris::tui::format_tok_rate(25_400_000.0), "25.4M");
    assert_eq!(iris::tui::format_tok_rate(2_500_000_000.0), "2.50B");
}
