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
            default_priority: None,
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

    // `r` opens a confirmation modal; `Esc` cancels without quitting, `y` confirms reset.
    assert!(!app.handle_key(key_press(KeyCode::Char('r'))));
    assert!(app.pending_confirm.is_some());
    assert!(!app.handle_key(key_press(KeyCode::Esc)));
    assert!(app.pending_confirm.is_none());
    assert!(!app.handle_key(key_press(KeyCode::Char('r'))));
    assert!(!app.handle_key(key_press(KeyCode::Char('y'))));
    assert!(app.pending_confirm.is_none());
    assert_eq!(app.history.len(), 1);

    // `Esc` when idle does NOT quit; `q` opens quit confirmation modal; `n`/`Esc` cancels;
    // `y` or `Enter` confirms quit; `Ctrl+C` exits immediately without confirmation.
    assert!(!app.handle_key(key_press(KeyCode::Esc)));
    assert!(app.pending_confirm.is_none());

    assert!(!app.handle_key(key_press(KeyCode::Char('q'))));
    assert_eq!(app.pending_confirm, Some(iris::tui::PendingConfirm::Quit));
    let quit_modal = render_once_frame(&app, 120, 32);
    assert!(quit_modal.contains("Confirm Quit"));
    assert!(quit_modal.contains("Quit iris top?"));
    assert!(!app.handle_key(key_press(KeyCode::Char('q')))); // stray q ignored while confirming
    assert!(!app.handle_key(key_press(KeyCode::Esc))); // Esc cancels modal
    assert!(app.pending_confirm.is_none());

    assert!(!app.handle_key(key_press(KeyCode::Char('q'))));
    assert!(app.handle_key(key_press(KeyCode::Char('y'))));

    assert!(!app.handle_key(key_press(KeyCode::Char('Q'))));
    assert!(app.handle_key(key_press(KeyCode::Enter)));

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
                admin_url: None,
            },
            TargetSpec {
                label: "spark".to_owned(),
                url: "http://192.0.2.20:8050".to_owned(),
                admin_url: None,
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

    // In --once mode, a disconnected cluster frame omits interactive quit prose, whereas
    // interactive mode displays the updated quit hint.
    let mut once_err = TopApp::new("http://192.0.2.99:8055".to_owned(), 250, true);
    once_err.apply_error("connection refused".to_owned());
    let interactive_err_frame = render_once_frame(&once_err, 100, 24);
    assert!(interactive_err_frame.contains("Press q (confirm) or Ctrl-C to exit."));
    once_err.once_mode = true;
    let err_frame = render_once_frame(&once_err, 100, 24);
    assert!(err_frame.contains("connection refused"));
    assert!(!err_frame.contains("Press q"));
    assert!(!err_frame.contains("Ctrl-C"));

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

#[tokio::test]
async fn interactive_backend_selection_and_live_drain_undrain_toggle() {
    use iris::proxy::{ProxyConfig, ProxyState, serve_with_admin};
    use iris::router::{Router, RouterConfig, parse_backend_spec};
    use iris::tui::{
        NoticeKind, TopAction, build_http_client, fetch_status, parse_target_spec,
        post_backend_drain,
    };

    // 1. TargetSpec `,admin=` parsing, IPv6, case-insensitive HTTP, and invalid URL rejection.
    let spec_admin =
        parse_target_spec("funnel=http://192.0.2.10:8055,admin=127.0.0.1:9055/").unwrap();
    assert_eq!(spec_admin.label, "funnel");
    assert_eq!(spec_admin.url, "http://192.0.2.10:8055");
    assert_eq!(
        spec_admin.admin_url.as_deref(),
        Some("http://127.0.0.1:9055")
    );

    let bare_admin = parse_target_spec("127.0.0.1:8055,admin=HTTP://[::1]:9055/").unwrap();
    assert_eq!(bare_admin.label, "127.0.0.1:8055");
    assert_eq!(bare_admin.url, "http://127.0.0.1:8055");
    assert_eq!(bare_admin.admin_url.as_deref(), Some("http://[::1]:9055"));

    assert!(parse_target_spec("127.0.0.1:8055,bad=127.0.0.1:9055").is_err());
    assert!(parse_target_spec("127.0.0.1:8055,admin=a,admin=b").is_err());
    assert!(parse_target_spec("127.0.0.1:8055,").is_err());
    assert!(parse_target_spec("127.0.0.1:8055?foo=bar").is_err());
    assert!(parse_target_spec("http://127.0.0.1:8055?a=1").is_err());
    assert!(parse_target_spec("http://127.0.0.1:8055#frag").is_err());
    assert!(parse_target_spec("http://user:pass@127.0.0.1:8055").is_err());
    assert!(parse_target_spec("https://127.0.0.1:8055").is_err());

    // TopConfig Debug output must redact admin_token.
    let dbg_cfg = format!(
        "{:?}",
        iris::tui::TopConfig {
            urls: vec!["http://127.0.0.1:8055".to_owned()],
            interval_ms: 250,
            once: false,
            no_color: true,
            theme: iris::tui::TopTheme::Slate,
            activity_style: iris::tui::ActivityStyle::Bars,
            admin_token: Some("super-secret-value-xyz".to_owned()),
        }
    );
    assert!(dbg_cfg.contains("[REDACTED]"));
    assert!(!dbg_cfg.contains("super-secret-value-xyz"));

    // Theme default is toned-down `slate`; `t` cycles Slate -> Nord -> Amber -> Mono -> Prism -> Slate.
    assert_eq!(iris::tui::TopTheme::default(), iris::tui::TopTheme::Slate);
    assert_eq!(
        iris::tui::TopTheme::parse_name("NORD").unwrap(),
        iris::tui::TopTheme::Nord
    );
    assert_eq!(
        iris::tui::TopTheme::parse_name("monochrome").unwrap(),
        iris::tui::TopTheme::Mono
    );
    assert!(iris::tui::TopTheme::parse_name("invalid").is_err());
    {
        let mut themed = TopApp::new("http://127.0.0.1:8055".to_owned(), 250, false);
        themed.apply_snapshot(sample_idle_4_backend_snapshot());
        assert_eq!(themed.theme, iris::tui::TopTheme::Slate);
        let slate_frame = render_once_frame(&themed, 120, 30);
        assert!(
            slate_frame.contains("─"),
            "slate theme should use calm thin rule"
        );
        assert!(slate_frame.contains("slate"));

        for expected in [
            iris::tui::TopTheme::Nord,
            iris::tui::TopTheme::Amber,
            iris::tui::TopTheme::Mono,
            iris::tui::TopTheme::Prism,
            iris::tui::TopTheme::Slate,
        ] {
            let key = if expected == iris::tui::TopTheme::Prism {
                KeyEvent::new_with_kind(
                    KeyCode::Char('T'),
                    KeyModifiers::SHIFT,
                    KeyEventKind::Press,
                )
            } else {
                key_press(KeyCode::Char('t'))
            };
            assert_eq!(themed.handle_key_action(key), TopAction::None);
            assert_eq!(themed.theme, expected);
            let f = render_once_frame(&themed, 120, 30);
            assert!(f.contains(expected.label()));
            if expected == iris::tui::TopTheme::Prism {
                assert!(f.contains("━"), "prism theme should use rainbow heavy rule");
                assert_ne!(f, slate_frame);
            }
        }

        // Ctrl+T and Alt+T must NOT change the theme.
        for mods in [KeyModifiers::CONTROL, KeyModifiers::ALT] {
            let ev = KeyEvent::new_with_kind(KeyCode::Char('t'), mods, KeyEventKind::Press);
            assert_eq!(themed.handle_key_action(ev), TopAction::None);
            assert_eq!(themed.theme, iris::tui::TopTheme::Slate);
        }

        // Single-cluster 80x24 with compact + weight + 5-char theme does not clip `[t]slate`.
        themed.no_color = true;
        themed.compact_mode = true;
        themed.sort_mode = iris::tui::SortMode::Weight;
        let narrow_single = render_once_frame(&themed, 80, 24);
        assert!(narrow_single.contains("[t]slate"));

        // `--no-color` emits zero ANSI escapes and `[soft-pd]` pills across ALL 5 themes,
        // and unhealthy backends remain visually distinct via `✕` and `DOWN`.
        let mut down_app = TopApp::new("http://127.0.0.1:8055".to_owned(), 250, true);
        down_app.apply_snapshot(sample_heavy_pressure_snapshot());
        for theme in [
            iris::tui::TopTheme::Slate,
            iris::tui::TopTheme::Nord,
            iris::tui::TopTheme::Amber,
            iris::tui::TopTheme::Mono,
            iris::tui::TopTheme::Prism,
        ] {
            down_app.theme = theme;
            let plain = render_once_frame(&down_app, 120, 34);
            assert!(
                !plain.contains('\x1b'),
                "no_color leaked ANSI for {theme:?}"
            );
            assert!(plain.contains("[soft-pd]"));
            assert!(plain.contains("✕ bulk-pair-b"));
            assert!(plain.contains("DOWN"));
        }
    }

    // Empty `{}` JSON must NOT deserialize as a valid BackendToggleResult.
    assert!(serde_json::from_str::<iris::tui::BackendToggleResult>("{}").is_err());

    // 2. Spin up a real local iris server with bearer-token admin auth on main listener.
    let specs = vec![
        parse_backend_spec("pair-a=http://127.0.0.1:19101,weight=5", 0).unwrap(),
        parse_backend_spec("pair-b=http://127.0.0.1:19102,weight=1", 1).unwrap(),
    ];
    let router = Router::new(specs, RouterConfig::default()).unwrap();
    let state = ProxyState::new(
        router,
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            admin_token: Some("tui-secret-token-0123456789".to_owned()),
            ..Default::default()
        },
    );
    let main_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let main_addr = main_listener.local_addr().unwrap();
    let (shut_tx, shut_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let _ = serve_with_admin(
            main_listener,
            None,
            state,
            async move {
                let _ = shut_rx.await;
            },
            std::future::pending(),
        )
        .await;
    });

    let base_url = format!("http://{main_addr}");
    let client = build_http_client(Duration::from_secs(2));

    // Hostile/traversal backend IDs are rejected locally before issuing HTTP requests.
    for bad_id in ["", ".", "..", "a/b", "a?b", "a#b", "a%2fb", "a\\b", "a;b"] {
        assert!(
            post_backend_drain(
                &client,
                &base_url,
                bad_id,
                true,
                false,
                Some("tui-secret-token-0123456789"),
                Duration::from_secs(2),
            )
            .await
            .is_err(),
            "backend id '{bad_id}' should be rejected"
        );
    }

    let snap = fetch_status(&client, &base_url, Duration::from_secs(2))
        .await
        .expect("fetch /status");

    let mut app = TopApp::new(base_url.clone(), 250, true);
    app.apply_snapshot(snap.clone());
    assert_eq!(
        app.selected_backend().map(|b| b.id.as_str()),
        Some("pair-a")
    );

    // Interactive render shows cursor `▸` and contextual `[d] turn pair-a OFF` (and narrow `[D] clr`).
    let frame_init = render_once_frame(&app, 120, 28);
    assert!(frame_init.contains("▸● pair-a"));
    assert!(frame_init.contains("turn pair-a OFF"));
    let narrow_init = render_once_frame(&app, 80, 24);
    assert!(narrow_init.contains("[D] clr"));

    // `--once` mode suppresses interactive selection cursor and footer hints.
    app.once_mode = true;
    let frame_once = render_once_frame(&app, 120, 28);
    assert!(!frame_once.contains("▸"));
    assert!(!frame_once.contains("turn pair-a OFF"));
    app.once_mode = false;

    // Arrow Down moves cursor from default first row (`pair-a`) to `pair-b`, and cursor stays pinned by ID across sort changes.
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Down)),
        TopAction::None
    );
    assert_eq!(app.selected_backend_id.as_deref(), Some("pair-b"));
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('s'))),
        TopAction::None
    );
    assert_eq!(app.selected_backend_id.as_deref(), Some("pair-b"));

    // Ctrl+D, Super+D, and Meta+D must NOT trigger a drain toggle.
    for mods in [
        KeyModifiers::CONTROL,
        KeyModifiers::SUPER,
        KeyModifiers::META,
    ] {
        let ev = KeyEvent::new_with_kind(KeyCode::Char('d'), mods, KeyEventKind::Press);
        assert_eq!(app.handle_key_action(ev), TopAction::None);
    }

    // Pressing `d` on `pair-b` opens a confirmation modal first (never fires immediately);
    // stray keys like `q`/`Down` are ignored while deciding, `n`/`Esc` cancels cleanly,
    // and `y` / `Enter` emits the confirmed ToggleBackendDrain action.
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('d'))),
        TopAction::None
    );
    assert!(app.pending_confirm.is_some());
    let modal_frame = render_once_frame(&app, 120, 28);
    assert!(modal_frame.contains("Confirm Drain Node"));
    assert!(modal_frame.contains("Turn pair-b OFF (drain)?"));
    assert!(modal_frame.contains("[y / Enter]"));
    // Stray `q` or `Down` must NOT quit or change selection while confirming.
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('q'))),
        TopAction::None
    );
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Down)),
        TopAction::None
    );
    assert_eq!(app.selected_backend_id.as_deref(), Some("pair-b"));
    // `n` cancels cleanly.
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('n'))),
        TopAction::None
    );
    assert!(app.pending_confirm.is_none());
    // Re-open and confirm with `y`.
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('d'))),
        TopAction::None
    );
    let action = app.handle_key_action(key_press(KeyCode::Char('y')));
    assert!(app.pending_confirm.is_none());
    assert_eq!(
        action,
        TopAction::ToggleBackendDrain {
            target_idx: 0,
            admin_url: base_url.clone(),
            backend_id: "pair-b".to_owned(),
            drain: true,
            clear_prefix: false,
        }
    );

    // Missing token returns a clear 401 error without leaking secrets.
    let err_unauth = post_backend_drain(
        &client,
        &base_url,
        "pair-b",
        true,
        false,
        None,
        Duration::from_secs(2),
    )
    .await
    .unwrap_err();
    assert!(err_unauth.contains("401"));
    app.apply_toggle_result(0, "pair-b", false, Err(err_unauth));
    assert_eq!(app.notice.as_ref().unwrap().kind, NoticeKind::Error);

    // Shift+D opens confirmation modal with clear_prefix=true; `Enter` confirms and drains `pair-b`!
    let shift_d =
        KeyEvent::new_with_kind(KeyCode::Char('D'), KeyModifiers::SHIFT, KeyEventKind::Press);
    assert_eq!(app.handle_key_action(shift_d), TopAction::None);
    let clear_modal = render_once_frame(&app, 120, 28);
    assert!(clear_modal.contains("Confirm Drain + Clear Prefix"));
    let act_clear = app.handle_key_action(key_press(KeyCode::Enter));
    assert_eq!(
        act_clear,
        TopAction::ToggleBackendDrain {
            target_idx: 0,
            admin_url: base_url.clone(),
            backend_id: "pair-b".to_owned(),
            drain: true,
            clear_prefix: true,
        }
    );
    let drained = post_backend_drain(
        &client,
        &format!("{base_url}/"),
        "pair-b",
        true,
        true,
        Some("tui-secret-token-0123456789"),
        Duration::from_secs(2),
    )
    .await
    .expect("drain+clear should succeed with bearer token");
    assert_eq!(drained.id, "pair-b");
    assert!(drained.draining);
    assert!(drained.prefix_cleared);
    app.apply_toggle_result(0, "pair-b", true, Ok(drained));
    assert_eq!(app.notice.as_ref().unwrap().kind, NoticeKind::Success);
    assert!(
        app.notice
            .as_ref()
            .unwrap()
            .text
            .contains("prefix LRU cleared")
    );
    let frame_drained = render_once_frame(&app, 120, 28);
    assert!(frame_drained.contains("pair-b → OFF"));

    // Pressing `d` again on drained `pair-b` opens Enable confirmation; `y` emits undrain (turn ON).
    assert_eq!(
        app.handle_key_action(key_press(KeyCode::Char('d'))),
        TopAction::None
    );
    let on_modal = render_once_frame(&app, 120, 28);
    assert!(on_modal.contains("Confirm Enable Node"));
    assert!(on_modal.contains("Turn pair-b ON (undrain)?"));
    let act_on = app.handle_key_action(key_press(KeyCode::Char('y')));
    assert_eq!(
        act_on,
        TopAction::ToggleBackendDrain {
            target_idx: 0,
            admin_url: base_url.clone(),
            backend_id: "pair-b".to_owned(),
            drain: false,
            clear_prefix: false,
        }
    );

    // Draining the last remaining active backend (`pair-a`) emits a Warning toast.
    let drained_last = post_backend_drain(
        &client,
        &base_url,
        "pair-a",
        true,
        true,
        Some("tui-secret-token-0123456789"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    app.apply_toggle_result(0, "pair-a", true, Ok(drained_last));
    assert_eq!(app.notice.as_ref().unwrap().kind, NoticeKind::Warning);
    assert!(
        app.notice
            .as_ref()
            .unwrap()
            .text
            .contains("0 active backends left")
    );

    // Undrain `pair-b` back ON and verify live `/status` reflects `draining == false`.
    let undrained = post_backend_drain(
        &client,
        &base_url,
        "pair-b",
        false,
        false,
        Some("tui-secret-token-0123456789"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert!(!undrained.draining);
    app.apply_toggle_result(0, "pair-b", false, Ok(undrained));
    assert!(app.notice.as_ref().unwrap().text.contains("ON (active)"));
    let snap_after = fetch_status(&client, &base_url, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(snap_after.backends[0].draining);
    assert!(!snap_after.backends[1].draining);

    // Multi-cluster notice prefixes target label when toggling another cluster, warns on unhealthy undrain,
    // and handles empty/removed backends cleanly.
    let mut multi = TopApp::new_multi(
        vec![
            TargetSpec {
                label: "funnel".to_owned(),
                url: base_url.clone(),
                admin_url: None,
            },
            TargetSpec {
                label: "spark".to_owned(),
                url: "http://192.0.2.20:8050".to_owned(),
                admin_url: None,
            },
        ],
        250,
        true,
    );
    multi.apply_snapshot_for(0, snap);
    multi.select_target(1);
    multi.apply_toggle_result(
        0,
        "pair-a",
        false,
        Ok(iris::tui::BackendToggleResult {
            id: "pair-a".to_owned(),
            draining: false,
            health: Some(HealthState::Unhealthy),
            inflight_requests: 0,
            healthy_backends: Some(1),
            draining_backends: Some(0),
            prefix_cleared: false,
        }),
    );
    assert_eq!(multi.notice.as_ref().unwrap().kind, NoticeKind::Warning);
    assert!(multi.notice.as_ref().unwrap().text.contains("[funnel]"));
    assert!(multi.notice.as_ref().unwrap().text.contains("unhealthy"));

    multi.apply_snapshot_for(1, StatusSnapshot::default());
    assert_eq!(
        multi.handle_key_action(key_press(KeyCode::Char('d'))),
        TopAction::None
    );
    assert_eq!(multi.notice.as_ref().unwrap().kind, NoticeKind::Warning);

    let _ = shut_tx.send(());
    let _ = srv.await;
}

#[test]
fn top_theme_prefs_path_roundtrip_atomic_overwrite_and_corrupt_fallback() {
    use iris::tui::{
        TopTheme, load_saved_theme_from_path, resolve_top_prefs_path_from_env, save_theme_to_path,
    };
    use std::ffi::OsString;

    // Pure env path resolution on the current OS family.
    #[cfg(windows)]
    {
        let p = resolve_top_prefs_path_from_env(
            Some(OsString::from(r"C:\Users\demo\AppData\Roaming")),
            Some(OsString::from(r"C:\Users\demo")),
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            p,
            std::path::PathBuf::from(r"C:\Users\demo\AppData\Roaming\iris\top.json")
        );
        let fallback = resolve_top_prefs_path_from_env(
            Some(OsString::from("")),
            Some(OsString::from(r"C:\Users\demo")),
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            fallback,
            std::path::PathBuf::from(r"C:\Users\demo\.config\iris\top.json")
        );
        assert!(resolve_top_prefs_path_from_env(None, None, None, None).is_none());
    }
    #[cfg(not(windows))]
    {
        let p = resolve_top_prefs_path_from_env(
            None,
            None,
            Some(OsString::from("/tmp/xdg-cfg")),
            Some(OsString::from("/home/demo")),
        )
        .unwrap();
        assert_eq!(p, std::path::PathBuf::from("/tmp/xdg-cfg/iris/top.json"));
        // Relative XDG_CONFIG_HOME is ignored per XDG spec in favor of HOME.
        let rel = resolve_top_prefs_path_from_env(
            None,
            None,
            Some(OsString::from("relative/cfg")),
            Some(OsString::from("/home/demo")),
        )
        .unwrap();
        assert_eq!(
            rel,
            std::path::PathBuf::from("/home/demo/.config/iris/top.json")
        );
        assert!(resolve_top_prefs_path_from_env(None, None, None, None).is_none());
    }

    let dir = std::env::temp_dir().join(format!("iris-top-prefs-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let prefs_file = dir.join("nested").join("top.json");

    // Missing file returns None cleanly.
    assert_eq!(load_saved_theme_from_path(&prefs_file), None);

    // Save + load + atomic overwrite leaves zero stray `.tmp` files.
    save_theme_to_path(&prefs_file, TopTheme::Nord).expect("initial save should succeed");
    assert_eq!(
        load_saved_theme_from_path(&prefs_file),
        Some(TopTheme::Nord)
    );
    save_theme_to_path(&prefs_file, TopTheme::Amber).expect("atomic overwrite should succeed");
    assert_eq!(
        load_saved_theme_from_path(&prefs_file),
        Some(TopTheme::Amber)
    );

    let leftover_tmp = std::fs::read_dir(prefs_file.parent().unwrap())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
    assert!(!leftover_tmp, "no leftover .tmp files should remain");

    // Corrupt JSON, unknown theme, and oversized file all gracefully return None.
    std::fs::write(&prefs_file, "{not valid json").unwrap();
    assert_eq!(load_saved_theme_from_path(&prefs_file), None);

    std::fs::write(&prefs_file, r#"{"theme":"ultraviolet"}"#).unwrap();
    assert_eq!(load_saved_theme_from_path(&prefs_file), None);

    std::fs::write(&prefs_file, vec![b' '; 70 * 1024]).unwrap();
    assert_eq!(load_saved_theme_from_path(&prefs_file), None);

    // Failure cleanup: attempting to save over a directory returns Err and leaves zero `.tmp` files.
    let dir_target = dir.join("is-a-dir");
    std::fs::create_dir_all(&dir_target).unwrap();
    assert!(save_theme_to_path(&dir_target, TopTheme::Nord).is_err());
    let stray_tmp = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
    assert!(
        !stray_tmp,
        "failed save_theme_to_path must clean up temp file"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn activity_graphs_toggle_120s_window_prefs_and_braille_rendering() {
    use iris::tui::{
        ActivityStyle, GRAPH_WINDOW_SECS, TopPrefs, TopTheme, load_saved_activity_style_from_path,
        load_saved_theme_from_path, save_prefs_to_path, save_theme_to_path,
    };
    use std::time::Instant;

    assert_eq!(ActivityStyle::default(), ActivityStyle::Bars);
    assert_eq!(ActivityStyle::Bars.toggle(), ActivityStyle::Graphs);
    assert_eq!(ActivityStyle::Graphs.toggle(), ActivityStyle::Bars);
    assert_eq!(
        ActivityStyle::parse_name("FLARE").unwrap(),
        ActivityStyle::Graphs
    );
    assert_eq!(
        ActivityStyle::parse_name("sparklines").unwrap(),
        ActivityStyle::Bars
    );
    assert!(ActivityStyle::parse_name("pie").is_err());

    // Prefs persistence: `save_prefs_to_path` persists both theme and activity_style, and
    // `save_theme_to_path` preserves any existing valid `activity_style`.
    let dir = std::env::temp_dir().join(format!("iris-activity-prefs-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let prefs_file = dir.join("top.json");
    assert_eq!(load_saved_activity_style_from_path(&prefs_file), None);

    save_prefs_to_path(
        &prefs_file,
        &TopPrefs {
            theme: Some("nord".to_owned()),
            activity_style: Some("graphs".to_owned()),
        },
    )
    .expect("save_prefs_to_path should succeed");
    assert_eq!(
        load_saved_theme_from_path(&prefs_file),
        Some(TopTheme::Nord)
    );
    assert_eq!(
        load_saved_activity_style_from_path(&prefs_file),
        Some(ActivityStyle::Graphs)
    );

    save_theme_to_path(&prefs_file, TopTheme::Amber).expect("save_theme_to_path should succeed");
    assert_eq!(
        load_saved_theme_from_path(&prefs_file),
        Some(TopTheme::Amber)
    );
    assert_eq!(
        load_saved_activity_style_from_path(&prefs_file),
        Some(ActivityStyle::Graphs)
    );
    let _ = std::fs::remove_dir_all(&dir);

    // 120s rolling window pruning, monotonic time clamping, and `[g]` hotkey toggling.
    let mut app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    let t0 = Instant::now();
    let mut snap = sample_idle_4_backend_snapshot();
    for step in 0..=15 {
        snap.total_decode_tok_per_sec = Some(50.0 + (step as f64) * 15.0);
        snap.total_prefill_tok_per_sec = Some(400.0 + (step as f64) * 100.0);
        snap.total_inflight_prefill_tokens = step * 512;
        app.apply_snapshot_at(t0 + Duration::from_secs(step * 10), snap.clone());
    }
    // 150s span prunes points older than 120s while retaining the rolling window.
    assert!(
        app.history.graph_points.len() <= 13,
        "expected <= 13 points in 120s window at 10s cadence, got {}",
        app.history.graph_points.len()
    );
    let first_t = app.history.graph_points.front().unwrap().0;
    let last_t = app.history.graph_points.back().unwrap().0;
    assert!(last_t - first_t <= GRAPH_WINDOW_SECS + 1e-6);

    // Default `Bars` mode renders `[g] graphs` hint in Live Activity title.
    let bars_frame = render_once_frame(&app, 140, 38);
    assert!(bars_frame.contains("[g] graphs"));

    // Ctrl+G and Alt+G must NOT toggle activity style.
    for mods in [KeyModifiers::CONTROL, KeyModifiers::ALT] {
        let ev = KeyEvent::new_with_kind(KeyCode::Char('g'), mods, KeyEventKind::Press);
        assert!(!app.handle_key(ev));
        assert_eq!(app.activity_style, ActivityStyle::Bars);
    }

    // Pressing `g` switches to HyperFlare-style Braille `Graphs`.
    assert!(!app.handle_key(key_press(KeyCode::Char('g'))));
    assert_eq!(app.activity_style, ActivityStyle::Graphs);

    // Full 2x2 grid at 140x38 and 120x35 renders all 4 charts with Braille glyphs & axes.
    for (w, h) in [(140u16, 38u16), (120u16, 35u16)] {
        let frame = render_once_frame(&app, w, h);
        assert!(!frame.contains('\x1b'));
        assert!(frame.contains("Live Activity (120s) · [g] bars"));
        assert!(frame.contains("PREFILL"));
        assert!(frame.contains("GENERATION") || frame.contains("GEN "));
        assert!(frame.contains("ACTIVE"));
        assert!(frame.contains("PREFILL Q") || frame.contains("PF Q"));
        assert!(frame.contains("-120s"));
        assert!(frame.contains("now"));
        assert!(frame.contains("max"));
        assert!(
            frame
                .chars()
                .any(|c| ('\u{2800}'..='\u{28FF}').contains(&c)),
            "expected Braille plot glyphs at {w}x{h}"
        );
    }

    // Wide-but-short 120x24 renders 1x2 side-by-side PREFILL + GENERATION charts + footer.
    let wide_short = render_once_frame(&app, 120, 24);
    assert!(wide_short.contains("PREFILL"));
    assert!(wide_short.contains("GENERATION") || wide_short.contains("GEN "));
    assert!(
        wide_short
            .chars()
            .any(|c| ('\u{2800}'..='\u{28FF}').contains(&c))
    );

    // Compact 80x24 renders hero GEN Braille chart without clipping `[g]grph` or `[t]slate`.
    app.compact_mode = true;
    app.sort_mode = SortMode::Weight;
    let narrow = render_once_frame(&app, 80, 24);
    assert!(narrow.contains("[g]grph"));
    assert!(narrow.contains("[t]slate"));
    assert!(narrow.contains("GENERATION ") || narrow.contains("GEN "));
    assert!(
        narrow
            .chars()
            .any(|c| ('\u{2800}'..='\u{28FF}').contains(&c))
    );

    // Single-sample (`--once`) and all 5 themes render cleanly in Graphs mode.
    let mut single = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, false);
    single.activity_style = ActivityStyle::Graphs;
    single.once_mode = true;
    single.apply_snapshot(snap);
    for theme in [
        TopTheme::Slate,
        TopTheme::Nord,
        TopTheme::Amber,
        TopTheme::Mono,
        TopTheme::Prism,
    ] {
        single.theme = theme;
        let colored = render_once_frame(&single, 130, 36);
        assert!(colored.contains("-120s"));
        assert!(
            colored
                .chars()
                .any(|c| ('\u{2800}'..='\u{28FF}').contains(&c)),
            "single sample should render Braille scatter dot for {theme:?}"
        );
    }

    // Shift+G toggles back to Bars cleanly, and `r` + `y` confirms resetting `graph_points`.
    let shift_g =
        KeyEvent::new_with_kind(KeyCode::Char('G'), KeyModifiers::SHIFT, KeyEventKind::Press);
    assert!(!app.handle_key(shift_g));
    assert_eq!(app.activity_style, ActivityStyle::Bars);
    assert!(!app.handle_key(key_press(KeyCode::Char('r'))));
    assert!(app.pending_confirm.is_some());
    assert!(app.history.graph_points.len() > 1);
    assert!(!app.handle_key(key_press(KeyCode::Char('y'))));
    assert!(app.pending_confirm.is_none());
    assert_eq!(app.history.graph_points.len(), 1);
}

#[test]
fn confirm_modal_last_active_warning_stale_cancel_ctrl_c_and_wide_mix_no_clip() {
    use iris::tui::{NoticeKind, PendingConfirm};

    // 1. Connecting state ignores `r`, while `q` opens a visible Quit confirmation modal
    //    (rendered above the connecting view, at 20x8, and even <20x8; suppressed in `--once`;
    //    survives connecting -> connected snapshot; `Esc`/`n` cancels; `y`/`Enter`/`Ctrl+C` exits).
    let mut connecting = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    assert!(!connecting.handle_key(key_press(KeyCode::Char('r'))));
    assert!(connecting.pending_confirm.is_none());
    assert!(!connecting.handle_key(key_press(KeyCode::Esc)));
    assert!(!connecting.handle_key(key_press(KeyCode::Char('q'))));
    assert_eq!(connecting.pending_confirm, Some(PendingConfirm::Quit));
    let conn_quit_frame = render_once_frame(&connecting, 80, 24);
    assert!(conn_quit_frame.contains("Confirm Quit"));
    let tiny_quit_frame = render_once_frame(&connecting, 20, 8);
    assert!(tiny_quit_frame.contains("Confirm Quit"));
    assert!(tiny_quit_frame.contains("Quit iris top?"));
    assert!(tiny_quit_frame.contains("OK") && tiny_quit_frame.contains("No"));
    let micro_quit_frame = render_once_frame(&connecting, 24, 5);
    assert!(micro_quit_frame.contains("Quit iris top? [y/n]"));
    connecting.once_mode = true;
    let conn_once_frame = render_once_frame(&connecting, 80, 24);
    assert!(!conn_once_frame.contains("Confirm Quit"));
    connecting.once_mode = false;
    // Ctrl+C still exits immediately while Quit confirm modal is open on connecting screen.
    let ctrl_c_conn = KeyEvent {
        code: KeyCode::Char('c'),
        modifiers: KeyModifiers::CONTROL,
        kind: KeyEventKind::Press,
        state: KeyEventState::NONE,
    };
    assert!(connecting.handle_key(ctrl_c_conn));
    // Incoming snapshot (connecting -> connected) must NOT cancel PendingConfirm::Quit.
    connecting.apply_snapshot(sample_idle_4_backend_snapshot());
    assert_eq!(connecting.pending_confirm, Some(PendingConfirm::Quit));
    assert!(!connecting.handle_key(key_press(KeyCode::Char('n'))));
    assert!(connecting.pending_confirm.is_none());
    assert!(!connecting.handle_key(key_press(KeyCode::Char('q'))));
    assert!(connecting.handle_key(key_press(KeyCode::Enter)));

    // 2. Last-active drain warning renders cleanly at both 120x32 and 80x24, Ctrl+C still exits,
    // and an external snapshot changing backend state auto-cancels stale confirmation.
    let mut snap = sample_idle_4_backend_snapshot();
    snap.backends[0].prefix_hits_total = 134;
    snap.backends[0].least_loaded_total = 30;
    snap.backends[0].soft_pd_steers_total = 7;
    snap.backends[1].draining = true;
    snap.backends[2].draining = true;
    snap.backends[3].draining = true;
    snap.healthy_backends = 1;
    snap.draining_backends = 3;

    let mut app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    app.apply_snapshot(snap.clone());

    // Verify 3-digit `Mix (H/L/S)` (`H:134 L:30 S:7`) does NOT clip in wide mode (120 cols).
    let wide_frame = render_once_frame(&app, 120, 32);
    assert!(
        wide_frame.contains("H:134 L:30 S:7"),
        "wide Mix column must not clip 3-digit counts:\n{wide_frame}"
    );

    // Pressing `d` on the sole active backend flags `is_last_active = true` and warns in modal.
    assert!(!app.handle_key(key_press(KeyCode::Char('d'))));
    assert!(matches!(
        app.pending_confirm,
        Some(PendingConfirm::ToggleBackendDrain {
            is_last_active: true,
            ..
        })
    ));
    for (w, h) in [(120u16, 32u16), (80u16, 24u16)] {
        let f = render_once_frame(&app, w, h);
        assert!(
            f.contains("0 active backends"),
            "missing warning at {w}x{h}"
        );
        assert!(f.contains("[y / Enter]"), "missing confirm key at {w}x{h}");
        assert!(f.contains("[n / Esc]"), "missing cancel key at {w}x{h}");
    }

    // Ctrl+C still quits immediately even while confirmation modal is open.
    let ctrl_c = KeyEvent::new_with_kind(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
        KeyEventKind::Press,
    );
    assert!(app.handle_key(ctrl_c));

    // Stale-snapshot auto-cancellation: if backend is already drained externally while modal is
    // open, applying the fresh snapshot cancels the pending confirmation with an info notice.
    let mut external_drained = snap.clone();
    external_drained.backends[0].draining = true;
    app.apply_snapshot(external_drained);
    assert!(app.pending_confirm.is_none());
    assert!(app.notice.as_ref().unwrap().text.contains("already OFF"));

    // Reset modal renders cleanly too, and `--once` suppresses modals.
    assert!(!app.handle_key(key_press(KeyCode::Char('r'))));
    let rst_frame = render_once_frame(&app, 120, 32);
    assert!(rst_frame.contains("Confirm Reset Stats"));
    app.once_mode = true;
    let once_frame = render_once_frame(&app, 120, 32);
    assert!(!once_frame.contains("Confirm Reset Stats"));
    app.once_mode = false;
    assert!(!app.handle_key(key_press(KeyCode::Esc)));

    // 3. `D` on an already-draining backend shows accurate "Confirm Clear Prefix" copy and
    // survives fresh snapshots without false auto-cancellation.
    let shift_d =
        KeyEvent::new_with_kind(KeyCode::Char('D'), KeyModifiers::SHIFT, KeyEventKind::Press);
    assert!(!app.handle_key(shift_d));
    let clear_only = render_once_frame(&app, 120, 32);
    assert!(clear_only.contains("Confirm Clear Prefix"));
    assert!(clear_only.contains("Clear prefix/pin LRU on fast-pair0?"));
    let mut still_draining = snap.clone();
    still_draining.backends[0].draining = true;
    app.apply_snapshot(still_draining);
    assert!(
        app.pending_confirm.is_some(),
        "D clear-prefix confirm must survive fresh snapshots on already-draining backend"
    );
    assert!(!app.handle_key(key_press(KeyCode::Char('n'))));

    // 4. Live `is_last_active` flips false -> true -> false via both `apply_toggle_result`
    // and `apply_snapshot`, and backend disappearance auto-cancels with Warning notice.
    let mut two_up = sample_idle_4_backend_snapshot();
    two_up.backends[2].draining = true;
    two_up.backends[3].draining = true;
    two_up.healthy_backends = 2;
    two_up.draining_backends = 2;
    let mut multi = TopApp::new_multi(
        vec![
            TargetSpec {
                label: "funnel".to_owned(),
                url: "http://192.0.2.10:8055".to_owned(),
                admin_url: None,
            },
            TargetSpec {
                label: "spark".to_owned(),
                url: "http://192.0.2.20:8050".to_owned(),
                admin_url: None,
            },
        ],
        250,
        true,
    );
    multi.apply_snapshot_for(0, two_up.clone());
    assert!(!multi.handle_key(key_press(KeyCode::Char('d'))));
    assert!(matches!(
        multi.pending_confirm,
        Some(PendingConfirm::ToggleBackendDrain {
            is_last_active: false,
            ..
        })
    ));
    // Multi-cluster modal renders `[funnel]` scope prefix cleanly across sizes/themes.
    let multi_frame = render_once_frame(&multi, 120, 32);
    assert!(multi_frame.contains("[funnel] fast-pair0"));
    for (w, h) in [(20u16, 8u16), (28u16, 8u16), (40u16, 12u16)] {
        let f = render_once_frame(&multi, w, h);
        assert!(f.contains("OK"), "confirm button missing at {w}x{h}:\n{f}");
        assert!(f.contains("No"), "cancel button missing at {w}x{h}:\n{f}");
    }
    for theme in [
        iris::tui::TopTheme::Slate,
        iris::tui::TopTheme::Nord,
        iris::tui::TopTheme::Amber,
        iris::tui::TopTheme::Mono,
        iris::tui::TopTheme::Prism,
    ] {
        multi.theme = theme;
        let f = render_once_frame(&multi, 100, 26);
        assert!(!f.contains('\x1b'));
        assert!(f.contains("[y / Enter]"));
    }

    // Peer `fast-pair1` finishes draining via `apply_toggle_result` -> open modal for `fast-pair0`
    // immediately flips `is_last_active` to `true` without waiting for next poll!
    multi.apply_toggle_result(
        0,
        "fast-pair1",
        false,
        Ok(iris::tui::BackendToggleResult {
            id: "fast-pair1".to_owned(),
            draining: true,
            health: Some(HealthState::Healthy),
            inflight_requests: 0,
            healthy_backends: Some(1),
            draining_backends: Some(3),
            prefix_cleared: false,
        }),
    );
    assert!(matches!(
        multi.pending_confirm,
        Some(PendingConfirm::ToggleBackendDrain {
            is_last_active: true,
            ..
        })
    ));

    // Peer recovers on next snapshot -> `is_last_active` flips back to `false`.
    multi.apply_snapshot_for(0, two_up.clone());
    assert!(matches!(
        multi.pending_confirm,
        Some(PendingConfirm::ToggleBackendDrain {
            is_last_active: false,
            ..
        })
    ));

    // Backend disappears from snapshot -> auto-cancels pending confirmation with Warning toast.
    let mut removed = two_up;
    removed.backends.retain(|b| b.id != "fast-pair0");
    multi.apply_snapshot_for(0, removed);
    assert!(multi.pending_confirm.is_none());
    assert_eq!(multi.notice.as_ref().unwrap().kind, NoticeKind::Warning);
    assert!(
        multi
            .notice
            .as_ref()
            .unwrap()
            .text
            .contains("no longer present")
    );

    // 5. Wide table widths across 112, 120, 124, and 140 cols fit both 3-digit `Mix` and `Alarms`.
    let mut heavy = sample_heavy_pressure_snapshot();
    heavy.backends[0].prefix_hits_total = 134;
    heavy.backends[0].least_loaded_total = 30;
    heavy.backends[0].soft_pd_steers_total = 7;
    let mut layout_app = TopApp::new("http://192.0.2.10:8055".to_owned(), 250, true);
    layout_app.apply_snapshot(heavy);
    for w in [112u16, 120u16, 124u16, 140u16] {
        let f = render_once_frame(&layout_app, w, 32);
        assert!(
            f.contains("H:134 L:30 S:7"),
            "3-digit Mix clipped at width {w}:\n{f}"
        );
        if w >= 120 {
            assert!(f.contains("e:3"), "Alarms e:3 clipped at width {w}:\n{f}");
        }
    }
}
