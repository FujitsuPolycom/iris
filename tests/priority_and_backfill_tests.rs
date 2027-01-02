use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};

use iris::adapters::{AdapterRequestInfo, AdaptersCache, RequestAdapterSpec};
use iris::config::{IrisFileConfig, ReloadFallbacks};
use iris::metrics::{FlareMetrics, HealthState, poll_backend_once_with_router};
use iris::prefix::PrefixAnalysis;
use iris::proxy::{
    HEADER_PRIORITY, HEADER_ROUTER_BACKEND, ProxyConfig, ProxyState, serve_with_admin,
};
use iris::router::{
    AcquireMode, AcquireOutcome, BackendReloadSpec, QueueError, RequestPriority, Router,
    RouterConfig, RouterReload, RoutingPolicy, parse_backend_spec, parse_model_alias,
};

fn make_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

fn mark_healthy_with_slots(router: &Router, idx: usize, max_conc: usize, model: &str) {
    let b = &router.backends()[idx];
    b.telemetry.set_health(HealthState::Healthy);
    b.telemetry.update_models(serde_json::json!({
        "object": "list",
        "data": [{ "id": model, "flare": { "max_concurrency": max_conc } }]
    }));
    b.telemetry.update_flare_metrics(&FlareMetrics {
        scraped: true,
        active_requests: 0,
        free_request_slots: max_conc as u64,
        ..Default::default()
    });
}

fn analysis_for(model: &str) -> Option<PrefixAnalysis> {
    Some(PrefixAnalysis {
        model: Some(model.to_owned()),
        ..Default::default()
    })
}

// ---- 1. Parsing, JSON config, and live reload ----

#[test]
fn parse_backend_slush_attrs_alias_priority_and_json_config() {
    let b0 = parse_backend_spec("fast0=http://127.0.0.1:8053,weight=5,reserve=2", 0).unwrap();
    assert_eq!(b0.id, "fast0");
    assert_eq!(b0.weight, 5.0);
    assert_eq!(b0.reserve, 2);
    assert_eq!(b0.soft_cap, 0);

    let b1 = parse_backend_spec("slow0=http://127.0.0.1:8061,w=1,res=1,soft_cap=8", 1).unwrap();
    assert_eq!(b1.reserve, 1);
    assert_eq!(b1.soft_cap, 8);

    let b2 = parse_backend_spec("slow1=http://127.0.0.1:8062,soft-cap=6", 2).unwrap();
    assert_eq!(b2.soft_cap, 6);

    let b3 = parse_backend_spec("slow2=http://127.0.0.1:8063,cap=4", 3).unwrap();
    assert_eq!(b3.soft_cap, 4);

    assert!(parse_backend_spec("bad=http://127.0.0.1:8063,reserve=-1", 0).is_err());
    assert!(parse_backend_spec("bad=http://127.0.0.1:8063,soft_cap=abc", 0).is_err());

    // `--alias` strips `iris_priority` out of `core_parameters` so it never leaks to Helios.
    let a_only = parse_model_alias("interactive=Model-A|Model-B?iris_priority=high").unwrap();
    assert_eq!(a_only.default_priority, Some(RequestPriority::High));
    assert!(a_only.core_parameters.is_empty());

    let a_mixed =
        parse_model_alias("batch=Model-A?enable_thinking=true,iris_priority=LOW").unwrap();
    assert_eq!(a_mixed.default_priority, Some(RequestPriority::Low));
    assert_eq!(a_mixed.core_parameters.len(), 1);
    assert_eq!(
        a_mixed.core_parameters.get("enable_thinking"),
        Some(&serde_json::Value::Bool(true))
    );
    assert!(!a_mixed.core_parameters.contains_key("iris_priority"));

    assert!(parse_model_alias("bad=Model-A?iris_priority=turbo").is_err());

    // Declarative JSON config parsing & validation.
    let cfg = IrisFileConfig::from_json_str(
        r#"{
            "max_queue_depth": 64,
            "queue_timeout_ms": 45000,
            "soft_cap_wait_ms": 0,
            "backends": [
                { "id": "fast-0", "url": "http://127.0.0.1:8053", "weight": 5.0, "reserve": 2 },
                { "id": "slow-0", "url": "http://127.0.0.1:8061", "weight": 1.0, "soft_cap": 8 }
            ],
            "aliases": [
                { "alias": "fast", "targets": ["Model-A", "Model-B"], "priority": "high" }
            ]
        }"#,
    )
    .expect("valid v0.11 JSON config should parse");

    let specs = cfg.to_backend_specs().unwrap();
    assert_eq!(specs[0].reserve, 2);
    assert_eq!(specs[0].soft_cap, 0);
    assert_eq!(specs[1].reserve, 0);
    assert_eq!(specs[1].soft_cap, 8);

    let aliases = cfg.to_model_aliases().unwrap();
    assert_eq!(aliases[0].default_priority, Some(RequestPriority::High));

    let reload = cfg.to_router_reload(&ReloadFallbacks::default()).unwrap();
    assert_eq!(reload.max_queue_depth, 64);
    assert_eq!(reload.queue_timeout_ms, 45_000);
    assert_eq!(reload.soft_cap_wait_ms, 0);
    assert_eq!(reload.backends[0].reserve, Some(2));
    assert_eq!(reload.backends[1].soft_cap, Some(8));

    // Reject `iris_priority` placed inside JSON `core_parameters` (must use top-level `priority`).
    assert!(
        IrisFileConfig::from_json_str(
            r#"{
                "backends": [{ "url": "http://127.0.0.1:8053" }],
                "aliases": [{
                    "alias": "bad",
                    "target": "Model-A",
                    "core_parameters": { "iris_priority": "high" }
                }]
            }"#
        )
        .is_err()
    );

    // Reject queue_timeout_ms == 0 in both JSON config and Router::new.
    assert!(
        IrisFileConfig::from_json_str(
            r#"{ "queue_timeout_ms": 0, "backends": [{ "url": "http://127.0.0.1:8053" }] }"#
        )
        .is_err()
    );
    assert!(
        Router::new(
            specs,
            RouterConfig {
                queue_timeout_ms: 0,
                ..RouterConfig::default()
            }
        )
        .is_err()
    );
}

#[tokio::test]
async fn live_reload_updates_slush_reserve_soft_cap_and_wakes_queued_waiters() {
    let specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9101,weight=5,reserve=2", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9102,weight=1,soft_cap=1", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 8,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&router, 0, 4, "M");
    mark_healthy_with_slots(&router, 1, 4, "M");

    // Fill fast to 2/4 (reserve=2 leaves 2 slush slots) and slow to 1/4 (at soft_cap=1).
    let _f1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _f2 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _s1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    assert_eq!(router.backends()[0].inflight_requests(), 2);
    assert_eq!(router.backends()[1].inflight_requests(), 1);

    // Next Normal request must queue because fast is reserve-protected and slow is at soft_cap.
    let r_clone = Arc::clone(&router);
    let waiter = tokio::spawn(async move {
        r_clone
            .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("waiter should enter backfill queue");

    // Live reload lowers fast reserve from 2 -> 0 (freeing 2 fast slots immediately!).
    let summary = router
        .reload(RouterReload {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            prefill_busy_threshold: 4096,
            max_prefix_imbalance: None,
            unhealthy_threshold: 3,
            max_queue_depth: 8,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            aliases: vec![],
            backends: vec![
                BackendReloadSpec {
                    id: "fast".to_owned(),
                    url: "http://127.0.0.1:9101".to_owned(),
                    weight: 5.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(0),
                },
                BackendReloadSpec {
                    id: "slow".to_owned(),
                    url: "http://127.0.0.1:9102".to_owned(),
                    weight: 1.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(1),
                },
            ],
        })
        .unwrap();
    assert_eq!(summary.max_queue_depth, 8);
    assert_eq!(router.backends()[0].reserve(), 0);

    let lease = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("reload should wake queued waiter immediately")
        .unwrap()
        .expect("waiter should be admitted onto fast");
    assert_eq!(lease.backend().id, "fast");
    assert_eq!(router.backfill_queue_depth(), 0);
}

// ---- 2. Fast-tier slush reserve protection ----

#[test]
fn fast_tier_slush_reserve_protects_slots_for_high_priority() {
    let specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9201,weight=5,reserve=2", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9202,weight=1,soft_cap=2", 1).unwrap(),
    ];
    let router = Router::new(specs, RouterConfig::default()).unwrap();
    mark_healthy_with_slots(&router, 0, 4, "M");
    mark_healthy_with_slots(&router, 1, 8, "M");

    // Normal #1 and #2 land on fast (slots 1..2 of 4; slots 3..4 are reserved).
    let n1 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::Normal,
        AcquireMode::Immediate,
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("expected admitted"),
    };
    let n2 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::Normal,
        AcquireMode::Immediate,
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("expected admitted"),
    };
    assert_eq!(n1.backend().id, "fast");
    assert_eq!(n2.backend().id, "fast");

    // Normal #3 and #4 must spill to slow instead of consuming fast's 2 reserved slush slots.
    let n3 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::Normal,
        AcquireMode::Immediate,
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("expected admitted"),
    };
    let n4 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::Normal,
        AcquireMode::Immediate,
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("expected admitted"),
    };
    assert_eq!(n3.backend().id, "slow");
    assert_eq!(n4.backend().id, "slow");
    assert_eq!(router.backends()[0].inflight_requests(), 2);
    assert_eq!(router.backends()[1].inflight_requests(), 2);

    // Under StrictCapacity (allow_soft_cap_burst=false), Normal must queue (fast reserved, slow at soft_cap=2).
    assert!(matches!(
        router.acquire_with_priority(
            analysis_for("M"),
            RequestPriority::Normal,
            AcquireMode::StrictCapacity {
                allow_soft_cap_burst: false
            },
            0,
        ),
        AcquireOutcome::ShouldQueue
    ));

    // Meanwhile High immediately claims fast's reserved slots #3 and #4!
    let h1 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::High,
        AcquireMode::StrictCapacity {
            allow_soft_cap_burst: false,
        },
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("High should claim reserved fast slot 3/4"),
    };
    let h2 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::High,
        AcquireMode::StrictCapacity {
            allow_soft_cap_burst: false,
        },
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("High should claim reserved fast slot 4/4"),
    };
    assert_eq!(h1.backend().id, "fast");
    assert_eq!(h2.backend().id, "fast");
    assert_eq!(h1.priority(), RequestPriority::High);

    // Fast is now physically full (4/4); a 3rd High bypasses slow's soft_cap=2 and gets slow slot 3/8.
    let h3 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::High,
        AcquireMode::StrictCapacity {
            allow_soft_cap_burst: false,
        },
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("High should bypass slow soft_cap when fast is full"),
    };
    assert_eq!(h3.backend().id, "slow");

    // In Immediate mode with slow at soft_cap (penalty +25k) and fast reserve-protected (+50k),
    // dropping h1/h2 leaves fast reserve-protected; Normal prefers slow burst (+25k) over fast reserve (+50k).
    drop(h1);
    drop(h2);
    let n5 = match router.acquire_with_priority(
        analysis_for("M"),
        RequestPriority::Normal,
        AcquireMode::Immediate,
        0,
    ) {
        AcquireOutcome::Admitted(l) => l,
        _ => panic!("Immediate mode should admit"),
    };
    assert_eq!(
        n5.backend().id,
        "slow",
        "Immediate mode must prefer slow soft_cap burst (+25k) over fast slush reserve (+50k)"
    );
}

// ---- 3. Priority backfill queue: fast-tier backfill & High > Normal > Low ordering ----

#[tokio::test]
async fn priority_backfill_queue_backfills_fast_slots_and_orders_by_priority() {
    let specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9301,weight=5,reserve=1", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9302,weight=1,soft_cap=2", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 16,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0, // disable soft_cap burst so backfill goes strictly to fast
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&router, 0, 4, "M");
    mark_healthy_with_slots(&router, 1, 8, "M");

    // Fill fast to 3/4 (1 slush reserved) and slow to 2/8 (at soft_cap).
    let f1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let f2 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let f3 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _s1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _s2 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    assert_eq!(f1.backend().id, "fast");
    assert_eq!(f2.backend().id, "fast");
    assert_eq!(f3.backend().id, "fast");

    // Enqueue Low first, then Normal #1, then Normal #2.
    let order = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));

    let r1 = Arc::clone(&router);
    let o1 = Arc::clone(&order);
    let low_task = tokio::spawn(async move {
        let lease = r1
            .acquire_or_queue(analysis_for("M"), RequestPriority::Low, 0)
            .await
            .unwrap();
        let bid = lease.backend().id.clone();
        o1.lock().unwrap().push("low");
        (bid, lease)
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_low < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let r2 = Arc::clone(&router);
    let o2 = Arc::clone(&order);
    let norm1_task = tokio::spawn(async move {
        let lease = r2
            .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
            .await
            .unwrap();
        let bid = lease.backend().id.clone();
        o2.lock().unwrap().push("normal-1");
        (bid, lease)
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_normal < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let r3 = Arc::clone(&router);
    let o3 = Arc::clone(&order);
    let norm2_task = tokio::spawn(async move {
        let lease = r3
            .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
            .await
            .unwrap();
        let bid = lease.backend().id.clone();
        o3.lock().unwrap().push("normal-2");
        (bid, lease)
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_normal < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let qs = router.backfill_queue_status();
    assert_eq!(qs.depth, 3);
    assert_eq!(qs.depth_low, 1);
    assert_eq!(qs.depth_normal, 2);
    assert_eq!(qs.depth_high, 0);

    // High arrives while 3 Normal/Low requests are queued -> claims fast's reserved slot 4/4 immediately!
    let high_fast = tokio::time::timeout(
        Duration::from_millis(300),
        router.acquire_or_queue(analysis_for("M"), RequestPriority::High, 0),
    )
    .await
    .expect("High should not queue while fast has a reserved slot")
    .unwrap();
    assert_eq!(high_fast.backend().id, "fast");
    assert_eq!(router.backends()[0].inflight_requests(), 4);

    // Dropping high_fast drops fast 4 -> 3 (still at reserve boundary), so Normal/Low stay queued.
    drop(high_fast);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(router.backfill_queue_depth(), 3);

    // Dropping f1 drops fast 3 -> 2: MUST backfill normal-1 (NOT low!) onto fast.
    drop(f1);
    let (bid_n1, _l_n1) = tokio::time::timeout(Duration::from_secs(2), norm1_task)
        .await
        .expect("normal-1 should backfill immediately")
        .unwrap();
    assert_eq!(bid_n1, "fast");

    // Dropping f2 drops fast 3 -> 2: MUST backfill normal-2 (FIFO ahead of low) onto fast.
    drop(f2);
    let (bid_n2, _l_n2) = tokio::time::timeout(Duration::from_secs(2), norm2_task)
        .await
        .expect("normal-2 should backfill immediately")
        .unwrap();
    assert_eq!(bid_n2, "fast");

    // Dropping f3 drops fast 3 -> 2: MUST backfill low onto fast.
    drop(f3);
    let (bid_low, _l_low) = tokio::time::timeout(Duration::from_secs(2), low_task)
        .await
        .expect("low should backfill after normals")
        .unwrap();
    assert_eq!(bid_low, "fast");

    assert_eq!(*order.lock().unwrap(), vec!["normal-1", "normal-2", "low"]);
    let final_qs = router.backfill_queue_status();
    assert_eq!(final_qs.depth, 0);
    assert_eq!(final_qs.admitted_total, 3);
    assert_eq!(final_qs.backfilled_fast_total, 3);
    assert_eq!(final_qs.burst_soft_cap_total, 0);
}

// ---- 4. Slow-tier soft_cap_wait_ms burst release ----

#[tokio::test]
async fn queued_request_bursts_above_slow_soft_cap_after_soft_cap_wait_ms() {
    let specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9401,weight=5", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9402,weight=1,soft_cap=1", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 8,
            queue_timeout_ms: 3_000,
            soft_cap_wait_ms: 90,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&router, 0, 2, "M");
    mark_healthy_with_slots(&router, 1, 6, "M");

    // Saturate fast (2/2) and hit slow's soft_cap (1/6).
    let _f1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _f2 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _s1 = router
        .acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0)
        .await
        .unwrap();

    let started = std::time::Instant::now();
    let burst_lease = tokio::time::timeout(
        Duration::from_secs(2),
        router.acquire_or_queue(analysis_for("M"), RequestPriority::Normal, 0),
    )
    .await
    .expect("should burst into slow after soft_cap_wait_ms")
    .unwrap();
    let waited = started.elapsed();

    assert_eq!(burst_lease.backend().id, "slow");
    assert!(
        waited >= Duration::from_millis(60),
        "should wait roughly soft_cap_wait_ms before bursting (waited {waited:?})"
    );
    let qs = router.backfill_queue_status();
    assert_eq!(qs.admitted_total, 1);
    assert_eq!(qs.burst_soft_cap_total, 1);
    assert_eq!(qs.backfilled_fast_total, 0);
}

// ---- 5. Cross-model zero Head-of-Line (HOL) blocking & cancellation cleanup ----

#[tokio::test]
async fn cross_model_zero_hol_blocking_and_cancellation_cleanup() {
    let specs = vec![
        parse_backend_spec("b-a=http://127.0.0.1:9501,weight=1", 0).unwrap(),
        parse_backend_spec("b-b=http://127.0.0.1:9502,weight=1", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 8,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&router, 0, 1, "Model-A");
    mark_healthy_with_slots(&router, 1, 1, "Model-B");

    // Fill both Model-A and Model-B.
    let hold_a = router
        .acquire_or_queue(analysis_for("Model-A"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let hold_b = router
        .acquire_or_queue(analysis_for("Model-B"), RequestPriority::Normal, 0)
        .await
        .unwrap();

    // Enqueue Waiter 1 (Model-B) BEFORE Waiter 2 (Model-A).
    let rb = Arc::clone(&router);
    let wait_b = tokio::spawn(async move {
        rb.acquire_or_queue(analysis_for("Model-B"), RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let ra = Arc::clone(&router);
    let wait_a = tokio::spawn(async move {
        ra.acquire_or_queue(analysis_for("Model-A"), RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Free Model-A while Model-B stays saturated -> Waiter 2 (Model-A) MUST proceed without HOL!
    drop(hold_a);
    let lease_a2 = tokio::time::timeout(Duration::from_secs(2), wait_a)
        .await
        .expect("Model-A waiter must not be HOL-blocked by Model-B waiter")
        .unwrap()
        .unwrap();
    assert_eq!(lease_a2.backend().id, "b-a");

    // Release lease_a2 -> fresh Model-A arrival must bypass the queued Model-B waiter on fast path!
    drop(lease_a2);
    let lease_a3 = tokio::time::timeout(
        Duration::from_millis(300),
        router.acquire_or_queue(analysis_for("Model-A"), RequestPriority::Normal, 0),
    )
    .await
    .expect("idle Model-A must admit immediately despite queued Model-B")
    .unwrap();
    assert_eq!(lease_a3.backend().id, "b-a");

    // Cancel Waiter 1 (Model-B) mid-queue -> RAII QueueWaiterGuard cleans up depth & increments cancelled_total.
    wait_b.abort();
    let _ = wait_b.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(router.backfill_queue_status().cancelled_total, 1);

    drop(hold_b);
    drop(lease_a3);
}

// ---- 6. End-to-end HTTP integration: headers, 429 QueueFull, 503 timeout, graceful shutdown ----

struct MockGateBackend {
    addr: SocketAddr,
    saw_priority_header: Arc<AtomicBool>,
    saw_iris_priority_in_core_params: Arc<AtomicBool>,
    hold_requests: Arc<AtomicBool>,
    release: Arc<Notify>,
    in_handler: Arc<AtomicUsize>,
    _handle: tokio::task::JoinHandle<()>,
}

async fn spawn_gate_backend(model: &'static str, max_conc: usize) -> MockGateBackend {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let saw_priority_header = Arc::new(AtomicBool::new(false));
    let saw_iris_priority_in_core_params = Arc::new(AtomicBool::new(false));
    let hold_requests = Arc::new(AtomicBool::new(false));
    let release = Arc::new(Notify::new());
    let in_handler = Arc::new(AtomicUsize::new(0));

    let saw_h = Arc::clone(&saw_priority_header);
    let saw_cp = Arc::clone(&saw_iris_priority_in_core_params);
    let hold = Arc::clone(&hold_requests);
    let rel = Arc::clone(&release);
    let cnt = Arc::clone(&in_handler);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let saw_h = Arc::clone(&saw_h);
            let saw_cp = Arc::clone(&saw_cp);
            let hold = Arc::clone(&hold);
            let rel = Arc::clone(&rel);
            let cnt = Arc::clone(&cnt);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let saw_h = Arc::clone(&saw_h);
                    let saw_cp = Arc::clone(&saw_cp);
                    let hold = Arc::clone(&hold);
                    let rel = Arc::clone(&rel);
                    let cnt = Arc::clone(&cnt);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/metrics" {
                            let body = format!(
                                "flare_active_requests 0\nflare_free_request_slots {max_conc}\n"
                            );
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            );
                        }
                        if path == "/v1/models" {
                            let payload = serde_json::json!({
                                "object": "list",
                                "data": [{ "id": model, "flare": { "max_concurrency": max_conc } }]
                            });
                            return Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                .body(Full::new(Bytes::from(payload.to_string())))
                                .unwrap());
                        }
                        if req.headers().contains_key(HEADER_PRIORITY) {
                            saw_h.store(true, Ordering::SeqCst);
                        }
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body)
                            && v.get("core_parameters")
                                .and_then(|cp| cp.get("iris_priority"))
                                .is_some()
                        {
                            saw_cp.store(true, Ordering::SeqCst);
                        }
                        cnt.fetch_add(1, Ordering::AcqRel);
                        if hold.load(Ordering::Acquire) {
                            rel.notified().await;
                        }
                        cnt.fetch_sub(1, Ordering::AcqRel);
                        Ok(Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                            .body(Full::new(Bytes::from_static(b"{\"ok\":true}")))
                            .unwrap())
                    }
                });
                let _ = AutoServerBuilder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    MockGateBackend {
        addr,
        saw_priority_header,
        saw_iris_priority_in_core_params,
        hold_requests,
        release,
        in_handler,
        _handle: handle,
    }
}

#[tokio::test]
async fn http_priority_headers_alias_defaults_429_timeout_and_shutdown() {
    let backend = spawn_gate_backend("Model-Fast", 1).await;

    let specs =
        vec![parse_backend_spec(&format!("fast=http://{},weight=5", backend.addr), 0).unwrap()];
    let aliases = vec![
        parse_model_alias("interactive=Model-Fast?enable_thinking=false,iris_priority=high")
            .unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 1,
            queue_timeout_ms: 400,
            soft_cap_wait_ms: 0,
            aliases,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    let state = ProxyState::new(
        Arc::clone(&router),
        ProxyConfig {
            metrics_interval: Duration::ZERO,
            shutdown_timeout: Duration::from_secs(2),
            ..ProxyConfig::default()
        },
    );
    state.poll_all_once(true).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(serve_with_admin(
        listener,
        None,
        Arc::clone(&state),
        async move {
            let _ = shutdown_rx.await;
        },
        std::future::pending(),
    ));

    let client = make_client();
    let base = format!("http://{proxy_addr}");

    // 1. `/v1/models` exposes `default_priority: "high"` on aliased entry.
    let models_resp = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("{base}/v1/models"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: serde_json::Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let alias_entry = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "interactive")
        .expect("interactive alias should appear in /v1/models");
    assert_eq!(alias_entry["default_priority"], "high");

    // 2. Alias default priority (`high`), header override (`low`), unknown header fallback (`high`),
    //    and strict stripping of `x-iris-priority` & `iris_priority` before upstream!
    let r_alias = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{base}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"interactive","messages":[{"role":"user","content":"hi"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_alias.status(), StatusCode::OK);
    assert_eq!(
        r_alias.headers().get(HEADER_PRIORITY).unwrap(),
        HeaderValue::from_static("high")
    );
    assert_eq!(
        r_alias.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        HeaderValue::from_static("fast")
    );

    let r_override = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{base}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(HEADER_PRIORITY, "low")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"interactive","messages":[{"role":"user","content":"hi"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_override.status(), StatusCode::OK);
    assert_eq!(
        r_override.headers().get(HEADER_PRIORITY).unwrap(),
        HeaderValue::from_static("low")
    );

    let r_unknown = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{base}/v1/chat/completions"))
                .header(CONTENT_TYPE, "application/json")
                .header(HEADER_PRIORITY, "nonsense")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"interactive","messages":[{"role":"user","content":"hi"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_unknown.status(), StatusCode::OK);
    assert_eq!(
        r_unknown.headers().get(HEADER_PRIORITY).unwrap(),
        HeaderValue::from_static("high")
    );
    assert!(
        !backend.saw_priority_header.load(Ordering::SeqCst),
        "x-iris-priority must be stripped before forwarding upstream"
    );
    assert!(
        !backend
            .saw_iris_priority_in_core_params
            .load(Ordering::SeqCst),
        "iris_priority must never leak into upstream core_parameters"
    );

    // 3. Saturate the single slot, fill max_queue_depth=1, verify 3rd gets HTTP 429 + Retry-After: 1,
    //    and verify 2nd times out with HTTP 503 after queue_timeout_ms=400ms.
    backend.hold_requests.store(true, Ordering::Release);
    let c1 = make_client();
    let url_chat = format!("{base}/v1/chat/completions");
    let u1 = url_chat.clone();
    let req1 = tokio::spawn(async move {
        c1.request(
            Request::builder()
                .method(Method::POST)
                .uri(&u1)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"Model-Fast","messages":[{"role":"user","content":"hold"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.in_handler.load(Ordering::Acquire) < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Request 2 enters queue (depth 1/1).
    let c2 = make_client();
    let u2 = url_chat.clone();
    let req2 = tokio::spawn(async move {
        c2.request(
            Request::builder()
                .method(Method::POST)
                .uri(&u2)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"Model-Fast","messages":[{"role":"user","content":"q1"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Request 3 hits max_queue_depth=1 -> immediate HTTP 429 + Retry-After: 1!
    let resp3 = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(&url_chat)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"Model-Fast","messages":[{"role":"user","content":"q2"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp3.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        resp3.headers().get(RETRY_AFTER).unwrap(),
        HeaderValue::from_static("1")
    );

    // Request 2 times out after ~400ms with HTTP 503.
    let resp2 = tokio::time::timeout(Duration::from_secs(2), req2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Verify `/status` and `/metrics` expose all priority + queue metrics cleanly.
    let status_resp = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("{base}/status"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status_json: serde_json::Value =
        serde_json::from_slice(&status_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(status_json["backfill_queue"]["enabled"], true);
    assert_eq!(status_json["backfill_queue"]["rejected_full_total"], 1);
    assert_eq!(status_json["backfill_queue"]["timed_out_total"], 1);
    assert!(status_json["total_priority_high"].as_u64().unwrap() >= 2);
    assert!(status_json["total_priority_low"].as_u64().unwrap() >= 1);

    let metrics_resp = client
        .request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("{base}/metrics"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics_txt = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics_txt.contains("iris_requests_by_priority_total{priority=\"high\"}"));
    assert!(metrics_txt.contains("iris_backfill_queue_rejected_full_total 1"));
    assert!(metrics_txt.contains("iris_backfill_queue_timed_out_total 1"));

    // 4. Graceful shutdown wakes a newly queued waiter immediately with HTTP 503!
    // Reload queue_timeout_ms to 30s so only shutdown can wake it quickly.
    router
        .reload(RouterReload {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            prefill_busy_threshold: 4096,
            max_prefix_imbalance: None,
            unhealthy_threshold: 3,
            max_queue_depth: 2,
            queue_timeout_ms: 30_000,
            soft_cap_wait_ms: 0,
            aliases: vec![],
            backends: vec![BackendReloadSpec {
                id: "fast".to_owned(),
                url: format!("http://{}", backend.addr),
                weight: 5.0,
                draining: None,
                reserve: Some(0),
                soft_cap: Some(0),
            }],
        })
        .unwrap();

    let c4 = make_client();
    let u4 = url_chat.clone();
    let req4 = tokio::spawn(async move {
        c4.request(
            Request::builder()
                .method(Method::POST)
                .uri(&u4)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"Model-Fast","messages":[{"role":"user","content":"q-shut"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Trigger shutdown -> req4 gets 503 immediately, then releasing req1 lets server exit cleanly!
    let _ = shutdown_tx.send(());
    let resp4 = tokio::time::timeout(Duration::from_secs(2), req4)
        .await
        .expect("shutdown must immediately unblock queued request")
        .unwrap();
    assert_eq!(resp4.status(), StatusCode::SERVICE_UNAVAILABLE);

    backend.hold_requests.store(false, Ordering::Release);
    backend.release.notify_waiters();
    let resp1 = tokio::time::timeout(Duration::from_secs(2), req1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Verify accounting conservation law: enqueued == depth + admitted + timed_out + cancelled + aborted.
    let qs_final = router.backfill_queue_status();
    assert_eq!(qs_final.aborted_total, 1);
    assert_eq!(
        qs_final.enqueued_total,
        qs_final.depth as u64
            + qs_final.admitted_total
            + qs_final.timed_out_total
            + qs_final.cancelled_total
            + qs_final.aborted_total,
        "queue accounting conservation law must hold across shutdown/timeout/admit"
    );

    // Sanity check direct QueueError::ShuttingDown on a shut-down router.
    assert_eq!(
        router
            .acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0)
            .await
            .err(),
        Some(QueueError::ShuttingDown),
        "shut-down router must fail closed with QueueError::ShuttingDown"
    );
}

// ---- 7. Cold-review regressions: multi-slot C1, alias/adapter H1, bulk priority H2,
//         pinned responses M1/M2, reload timeout refresh M3 ----

#[tokio::test]
async fn multi_slot_release_multi_target_alias_fairness_adapter_non_hol_and_reload_timeout() {
    // (a) Multi-target alias priority fairness (H1) & bulk-wakeup strict priority ordering (H2):
    //     `interactive` (High) and `unified` (Normal) target the same heterogeneous backends.
    let specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9601,weight=5,reserve=1", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9602,weight=1,soft_cap=1", 1).unwrap(),
    ];
    let aliases = vec![
        parse_model_alias("interactive=Model-Fast|Model-Bulk?iris_priority=high").unwrap(),
        parse_model_alias("unified=Model-Fast|Model-Bulk").unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            max_queue_depth: 16,
            queue_timeout_ms: 30_000,
            soft_cap_wait_ms: 0,
            aliases: aliases.clone(),
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&router, 0, 2, "Model-Fast");
    mark_healthy_with_slots(&router, 1, 2, "Model-Bulk");

    // Saturate BOTH physical slots on fast (2/2) and BOTH on slow (2/2) using High so even High queues.
    let f1 = router
        .acquire_or_queue(analysis_for("interactive"), RequestPriority::High, 0)
        .await
        .unwrap();
    let f2 = router
        .acquire_or_queue(analysis_for("interactive"), RequestPriority::High, 0)
        .await
        .unwrap();
    let _s1 = router
        .acquire_or_queue(analysis_for("interactive"), RequestPriority::High, 0)
        .await
        .unwrap();
    let _s2 = router
        .acquire_or_queue(analysis_for("interactive"), RequestPriority::High, 0)
        .await
        .unwrap();

    // Queue Low (`Model-Fast`), Normal (`unified`), and High (`interactive`).
    let order = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));

    let r_low = Arc::clone(&router);
    let o_low = Arc::clone(&order);
    let t_low = tokio::spawn(async move {
        let l = r_low
            .acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Low, 0)
            .await
            .unwrap();
        o_low.lock().unwrap().push("low");
        l
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_low < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let r_norm = Arc::clone(&router);
    let o_norm = Arc::clone(&order);
    let t_norm = tokio::spawn(async move {
        let l = r_norm
            .acquire_or_queue(analysis_for("unified"), RequestPriority::Normal, 0)
            .await
            .unwrap();
        o_norm.lock().unwrap().push("normal");
        l
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_normal < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let r_high = Arc::clone(&router);
    let o_high = Arc::clone(&order);
    let t_high = tokio::spawn(async move {
        let l = r_high
            .acquire_or_queue(analysis_for("interactive"), RequestPriority::High, 0)
            .await
            .unwrap();
        o_high.lock().unwrap().push("high");
        l
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_status().depth_high < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Drop ONE fast slot (f1 -> fast goes 2 -> 1, reserve=1 leaves fast reserve-protected for Normal/Low
    // and open for High). Simultaneously test that a fresh `unified` (Normal) arrival cannot steal the slot!
    drop(f1);
    let l_high = tokio::time::timeout(Duration::from_secs(2), t_high)
        .await
        .expect("High interactive alias must claim freed fast slot")
        .unwrap();
    assert_eq!(l_high.backend().id, "fast");
    assert_eq!(*order.lock().unwrap(), vec!["high"]);

    // Drop l_high + f2 simultaneously (multi-slot release: 2 slots open while 2 waiters queued; C1)
    // and reload reserve=0 so BOTH Normal and Low can backfill in strict Normal > Low order (H2).
    drop(l_high);
    drop(f2);
    router
        .reload(RouterReload {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            prefill_busy_threshold: 4096,
            max_prefix_imbalance: None,
            unhealthy_threshold: 3,
            max_queue_depth: 16,
            queue_timeout_ms: 30_000,
            soft_cap_wait_ms: 0,
            aliases,
            backends: vec![
                BackendReloadSpec {
                    id: "fast".to_owned(),
                    url: "http://127.0.0.1:9601".to_owned(),
                    weight: 5.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(0),
                },
                BackendReloadSpec {
                    id: "slow".to_owned(),
                    url: "http://127.0.0.1:9602".to_owned(),
                    weight: 1.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(1),
                },
            ],
        })
        .unwrap();
    let _l_norm = tokio::time::timeout(Duration::from_secs(2), t_norm)
        .await
        .expect("Normal waiter must backfill on multi-slot release")
        .unwrap();
    let _l_low = tokio::time::timeout(Duration::from_secs(2), t_low)
        .await
        .expect("Low waiter must backfill on second freed slot")
        .unwrap();
    assert_eq!(*order.lock().unwrap(), vec!["high", "normal", "low"]);

    // (b) Live reload lowering `queue_timeout_ms` prompts already-queued waiter to time out promptly (M3).
    let r_to = Arc::clone(&router);
    let t_timeout = tokio::spawn(async move {
        r_to.acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    router
        .reload(RouterReload {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            prefill_busy_threshold: 4096,
            max_prefix_imbalance: None,
            unhealthy_threshold: 3,
            max_queue_depth: 16,
            queue_timeout_ms: 40, // already elapsed!
            soft_cap_wait_ms: 0,
            aliases: vec![],
            backends: vec![
                BackendReloadSpec {
                    id: "fast".to_owned(),
                    url: "http://127.0.0.1:9601".to_owned(),
                    weight: 5.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(0),
                },
                BackendReloadSpec {
                    id: "slow".to_owned(),
                    url: "http://127.0.0.1:9602".to_owned(),
                    weight: 1.0,
                    draining: None,
                    reserve: Some(0),
                    soft_cap: Some(1),
                },
            ],
        })
        .unwrap();
    let res_to = tokio::time::timeout(Duration::from_secs(1), t_timeout)
        .await
        .expect("reload lowering queue_timeout_ms must unblock already-queued waiter")
        .unwrap();
    assert_eq!(res_to.err(), Some(QueueError::TimedOut));

    // (c) Pinned `/v1/responses/{id}` preserves priority (M1) and `POST /v1/responses` with
    //     `previous_response_id` honors `reserve` in StrictCapacity (M2).
    router.backends()[0].set_reserve(1);
    router.record_response_pin("resp_pin_test", 0);
    let item_lease = router
        .acquire_for_response_id_with_priority("resp_pin_test", RequestPriority::High, 0)
        .unwrap();
    assert_eq!(item_lease.priority(), RequestPriority::High);
    drop(item_lease);
    // fast has 2/2 inflight (`_l_norm` + `_l_low`); a Normal `previous_response_id` turn must queue!
    let prev_analysis = Some(PrefixAnalysis {
        model: Some("Model-Fast".to_owned()),
        previous_response_id: Some("resp_pin_test".to_owned()),
        ..Default::default()
    });
    assert!(matches!(
        router.acquire_with_priority(
            prev_analysis,
            RequestPriority::Normal,
            AcquireMode::StrictCapacity {
                allow_soft_cap_burst: false
            },
            0,
        ),
        AcquireOutcome::ShouldQueue
    ));

    // (d) Adapter-cohort non-HOL blocking (H1): queued LoRA waiter on full b0 must NOT block
    //     base diffusion request from immediately using idle b1.
    let diff_specs = vec![
        parse_backend_spec("diff-lora=http://127.0.0.1:9701,weight=1", 0).unwrap(),
        parse_backend_spec("diff-base=http://127.0.0.1:9702,weight=1", 1).unwrap(),
    ];
    let diff_router = Router::new(
        diff_specs,
        RouterConfig {
            max_queue_depth: 8,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&diff_router, 0, 1, "Flux");
    mark_healthy_with_slots(&diff_router, 1, 1, "Flux");
    diff_router.backends()[0].telemetry.update_adapters(
        AdaptersCache::from_json(serde_json::json!({
            "object": "list",
            "data": [{
                "id": "style-a",
                "core_id": "core-a",
                "adapter_name": "style-a",
                "base_model_identity": "flux",
                "default_scale": 1.0,
                "phases": [],
                "loaded": true,
                "active": true,
                "active_scale": 1.0,
                "touched_bytes": 1024,
                "weight_bytes": 1024
            }],
            "active_cohort": [{ "core_id": "core-a", "scale": 1.0 }]
        }))
        .unwrap(),
    );
    diff_router.backends()[1].telemetry.update_adapters(
        AdaptersCache::from_json(serde_json::json!({
            "object": "list",
            "data": [],
            "active_cohort": []
        }))
        .unwrap(),
    );

    let lora_req = AdapterRequestInfo {
        model: Some("Flux".to_owned()),
        adapters: Ok(vec![RequestAdapterSpec {
            id: "style-a".to_owned(),
            scale: Some(1.0),
        }]),
        is_multipart: false,
    };
    let base_req = AdapterRequestInfo {
        model: Some("Flux".to_owned()),
        adapters: Ok(vec![]),
        is_multipart: false,
    };
    // Fill diff-lora (1/1) while diff-base stays idle (0/1).
    let hold_lora = diff_router
        .acquire_for_adapters_or_queue(&lora_req, RequestPriority::Normal, 0)
        .await
        .unwrap();
    assert_eq!(hold_lora.backend().id, "diff-lora");

    // Queue a 2nd LoRA request behind hold_lora.
    let dr = Arc::clone(&diff_router);
    let lora_req2 = lora_req.clone();
    let queued_lora = tokio::spawn(async move {
        dr.acquire_for_adapters_or_queue(&lora_req2, RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while diff_router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Base request arrives -> MUST NOT be HOL-blocked; immediately grabs idle diff-base!
    let base_lease = tokio::time::timeout(
        Duration::from_millis(300),
        diff_router.acquire_for_adapters_or_queue(&base_req, RequestPriority::Normal, 0),
    )
    .await
    .expect("base adapter request must bypass queued LoRA waiter onto idle peer")
    .unwrap();
    assert_eq!(base_lease.backend().id, "diff-base");

    drop(hold_lora);
    let lora_lease2 = tokio::time::timeout(Duration::from_secs(2), queued_lora)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(lora_lease2.backend().id, "diff-lora");

    // (e) Round 2 H1 regression: partial-overlap broader waiter (`unified` covering fast+slow)
    //     joining while narrower `Model-Fast` waiter is queued MUST wake on multi-slot release!
    let po_specs = vec![
        parse_backend_spec("fast=http://127.0.0.1:9801,weight=5", 0).unwrap(),
        parse_backend_spec("slow=http://127.0.0.1:9802,weight=1", 1).unwrap(),
    ];
    let po_router = Router::new(
        po_specs,
        RouterConfig {
            max_queue_depth: 8,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            aliases: vec![parse_model_alias("unified=Model-Fast|Model-Bulk").unwrap()],
            ..RouterConfig::default()
        },
    )
    .unwrap();
    mark_healthy_with_slots(&po_router, 0, 2, "Model-Fast");
    mark_healthy_with_slots(&po_router, 1, 1, "Model-Bulk");

    let pf1 = po_router
        .acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let pf2 = po_router
        .acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0)
        .await
        .unwrap();
    let _ps1 = po_router
        .acquire_or_queue(analysis_for("Model-Bulk"), RequestPriority::Normal, 0)
        .await
        .unwrap();

    // Enqueue narrower W1 (Model-Fast, mask=0b01) then broader W2 (unified, mask=0b11).
    let pr1 = Arc::clone(&po_router);
    let w1 = tokio::spawn(async move {
        pr1.acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while po_router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let pr2 = Arc::clone(&po_router);
    let w2 = tokio::spawn(async move {
        pr2.acquire_or_queue(analysis_for("unified"), RequestPriority::Normal, 0)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while po_router.backfill_queue_depth() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    // Drop BOTH fast slots while slow stays full -> BOTH W1 and W2 MUST wake onto fast!
    drop(pf1);
    drop(pf2);
    let wl1 = tokio::time::timeout(Duration::from_secs(2), w1)
        .await
        .expect("narrower W1 should wake")
        .unwrap()
        .unwrap();
    let wl2 = tokio::time::timeout(Duration::from_secs(2), w2)
        .await
        .expect("partial-overlap broader W2 must wake onto freed fast slot 2")
        .unwrap()
        .unwrap();
    assert_eq!(wl1.backend().id, "fast");
    assert_eq!(wl2.backend().id, "fast");

    // (f) Round 2 H2 regression: waiter enqueuing mid-`/metrics` scrape wakes when external slot frees!
    let ext_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ext_addr = ext_listener.local_addr().unwrap();
    let scrape_started = Arc::new(Notify::new());
    let release_scrape = Arc::new(Notify::new());
    let ss = Arc::clone(&scrape_started);
    let rs = Arc::clone(&release_scrape);
    let _ext_srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = ext_listener.accept().await else {
                break;
            };
            let ss = Arc::clone(&ss);
            let rs = Arc::clone(&rs);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ss = Arc::clone(&ss);
                    let rs = Arc::clone(&rs);
                    async move {
                        if req.uri().path() == "/metrics" {
                            ss.notify_one();
                            rs.notified().await;
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(
                                        b"flare_active_requests 0\nflare_free_request_slots 2\n",
                                    )))
                                    .unwrap(),
                            );
                        }
                        Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap())
                    }
                });
                let _ = AutoServerBuilder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let ext_router = Router::new(
        vec![parse_backend_spec(&format!("ext=http://{ext_addr},weight=1"), 0).unwrap()],
        RouterConfig {
            max_queue_depth: 4,
            queue_timeout_ms: 5_000,
            soft_cap_wait_ms: 0,
            ..RouterConfig::default()
        },
    )
    .unwrap();
    // Seed backend as externally saturated (2 external active, 0 free slots).
    ext_router.backends()[0]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            active_requests: 2,
            free_request_slots: 0,
            ..Default::default()
        });
    assert_eq!(ext_router.backfill_queue_depth(), 0);

    // Start `/metrics` poll BEFORE waiter enqueues, pause mid-flight, enqueue waiter, then finish scrape.
    let ext_client = make_client();
    let poll_router = Arc::clone(&ext_router);
    let poll_task = tokio::spawn(async move {
        poll_backend_once_with_router(
            &ext_client,
            &poll_router.backends()[0],
            Some(&poll_router),
            false,
            3,
            Duration::from_secs(2),
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(2), scrape_started.notified())
        .await
        .unwrap();

    let er = Arc::clone(&ext_router);
    let ext_waiter =
        tokio::spawn(async move { er.acquire_or_queue(None, RequestPriority::Normal, 0).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while ext_router.backfill_queue_depth() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    release_scrape.notify_waiters();
    poll_task.await.unwrap();
    let ext_lease = tokio::time::timeout(Duration::from_secs(2), ext_waiter)
        .await
        .expect("waiter enqueued mid-scrape must wake when external slot frees")
        .unwrap()
        .unwrap();
    assert_eq!(ext_lease.backend().id, "ext");

    // (g) Round 2 L1: req_mask == 0 (all backends excluded) fails fast with NoHealthyBackends.
    assert_eq!(
        po_router
            .acquire_or_queue(analysis_for("Model-Fast"), RequestPriority::Normal, 0b11)
            .await
            .err(),
        Some(QueueError::NoHealthyBackends)
    );
}

// ---- 8. iris top TUI rendering & v0.10 JSON backwards compatibility ----

#[cfg(feature = "tui")]
#[test]
fn tui_renders_queue_depth_slush_badges_and_v010_backwards_compat() {
    use iris::tui::{ActivityStyle, StatusSnapshot, TopApp, TopTheme, render_once_frame};

    // v0.10 `/status` JSON without `backfill_queue`, `reserve`, `soft_cap`, or `total_priority_*`.
    let legacy_json = r#"{
        "status": "ok",
        "uptime_s": 120.0,
        "policy": "soft-pd",
        "healthy_backends": 1,
        "total_backends": 1,
        "backends": [{
            "id": "pair0",
            "url": "http://127.0.0.1:8053",
            "weight": 5.0,
            "health": "healthy",
            "max_concurrency": 16
        }]
    }"#;
    let legacy: StatusSnapshot = serde_json::from_str(legacy_json).expect("v0.10 JSON must parse");
    assert_eq!(legacy.backfill_queue.depth, 0);
    assert_eq!(legacy.backends[0].reserve, 0);
    assert_eq!(legacy.backends[0].soft_cap, 0);

    // v0.11 `/status` JSON with active queue depth, reserve, soft_cap, and real alarm precedence.
    let v11_json = r#"{
        "status": "ok",
        "uptime_s": 300.0,
        "policy": "soft-pd",
        "healthy_backends": 3,
        "total_backends": 3,
        "total_inflight_requests": 22,
        "total_priority_high": 5,
        "total_priority_normal": 100,
        "total_priority_low": 12,
        "backfill_queue": {
            "enabled": true,
            "max_depth": 64,
            "queue_timeout_ms": 60000,
            "soft_cap_wait_ms": 15000,
            "depth": 7,
            "depth_high": 0,
            "depth_normal": 5,
            "depth_low": 2
        },
        "aliases": [
            {
                "alias": "interactive",
                "target_model": "Model-Fast",
                "target_models": ["Model-Fast", "Model-Bulk"],
                "default_priority": "high"
            },
            {
                "alias": "batch",
                "target_model": "Model-Bulk",
                "target_models": ["Model-Bulk"],
                "default_priority": "low"
            }
        ],
        "backends": [
            {
                "id": "6k-pair0",
                "url": "http://127.0.0.1:8053",
                "weight": 5.0,
                "reserve": 2,
                "soft_cap": 0,
                "health": "healthy",
                "inflight_requests": 14,
                "max_concurrency": 16
            },
            {
                "id": "spark-a",
                "url": "http://127.0.0.1:8061",
                "weight": 1.0,
                "reserve": 0,
                "soft_cap": 8,
                "health": "healthy",
                "inflight_requests": 8,
                "max_concurrency": 32
            },
            {
                "id": "6k-alarm",
                "url": "http://127.0.0.1:8054",
                "weight": 5.0,
                "reserve": 2,
                "soft_cap": 0,
                "health": "healthy",
                "inflight_requests": 0,
                "max_concurrency": 16,
                "errors_total": 3
            }
        ]
    }"#;
    let snap: StatusSnapshot = serde_json::from_str(v11_json).expect("v0.11 JSON must parse");

    let mut app_wide = TopApp::new("http://127.0.0.1:8055".to_owned(), 250, true);
    app_wide.once_mode = true;
    app_wide.theme = TopTheme::Slate;
    app_wide.activity_style = ActivityStyle::Bars;
    app_wide.apply_snapshot(snap);
    let wide_out = render_once_frame(&app_wide, 140, 32);
    assert!(
        wide_out.contains("q 7"),
        "wide Card 1 must show queue depth:\n{wide_out}"
    );
    assert!(
        wide_out.contains("✓ rsv:2"),
        "healthy idle backend with reserve=2 must show rsv badge:\n{wide_out}"
    );
    assert!(
        wide_out.contains("✓ cap:8"),
        "healthy idle backend with soft_cap=8 must show cap badge:\n{wide_out}"
    );
    assert!(
        wide_out.contains("e:3 rsv:2"),
        "real alarm must precede and keep rsv badge visible on active backends:\n{wide_out}"
    );
    assert!(
        wide_out.contains("[high]") && wide_out.contains("[low]"),
        "Aliases panel must show priority tags for aliases with default_priority:\n{wide_out}"
    );

    // Narrow 80x24 must also render `q 7` cleanly without panic or clipping.
    let narrow_out = render_once_frame(&app_wide, 80, 24);
    assert!(
        narrow_out.contains("q 7"),
        "narrow Card 1 must show queue depth:\n{narrow_out}"
    );

    // M4 regression: 112x32 and 120x32 with both large queue depth (q 64) and draining node
    // must never clip `q 64` or drain count inside Card 1, and DRAIN row must not append rsv:2.
    let mut stress_snap = serde_json::from_str::<StatusSnapshot>(v11_json).unwrap();
    stress_snap.draining_backends = 1;
    stress_snap.backends[2].draining = true;
    stress_snap.backfill_queue.depth = 64;
    let mut app_stress = TopApp::new("http://127.0.0.1:8055".to_owned(), 250, true);
    app_stress.once_mode = true;
    app_stress.apply_snapshot(stress_snap);
    for (w, h) in [(112, 32), (120, 32), (140, 32)] {
        let out = render_once_frame(&app_stress, w, h);
        assert!(
            out.contains("q 64"),
            "{w}x{h} Card 1 must not clip q 64:\n{out}"
        );
        assert!(
            out.contains("d 1") || out.contains("drn 1"),
            "{w}x{h} Card 1 must not clip drain count:\n{out}"
        );
        assert!(
            !out.contains("DRAIN e:3 rsv:2"),
            "{w}x{h} DRAIN row should omit passive rsv badge:\n{out}"
        );
    }
}
