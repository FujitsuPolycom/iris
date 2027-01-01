use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderValue};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use iris::adapters::{
    AdapterDescriptor, AdapterRequestInfo, AdaptersCache, CanonicalCohort, RequestAdapterSpec,
    extract_adapter_request_info, parse_request_adapters_value,
};
use iris::metrics::{
    FlareMetrics, SeleneScopeInfo, aggregate_prometheus_metrics, parse_flare_metrics,
    parse_selene_scope_info,
};
use iris::prefix::extract_request_prefix;
use iris::proxy::{
    HEADER_ROUTER_BACKEND, HEADER_ROUTER_REASON, ProxyConfig, ProxyState, serve_with_admin,
};
use iris::router::{
    RouteReason, Router, RouterConfig, RoutingPolicy, parse_backend_spec, parse_model_alias,
};

// ---- 1. Disaggregated PD metrics, Selene scope_id, and histogram le-bucket sorting ----

#[test]
fn selene_scope_info_and_pd_prometheus_metrics_parse_and_aggregate_cleanly() {
    let info_ready = serde_json::json!({
        "data": [{
            "model_name": "DeepSeek-V4.1",
            "flare": {
                "selene": {
                    "attached": true,
                    "ready": true,
                    "scope_id": "aaaa1111bbbb2222cccc3333dddd4444aaaa1111bbbb2222cccc3333dddd4444",
                    "offload_identity": "1111222233334444555566667777888811112222333344445555666677778888",
                    "compression": "off"
                }
            }
        }]
    });
    let parsed = parse_selene_scope_info(&info_ready).expect("should parse selene");
    assert_eq!(
        parsed.ready_scope_id(),
        Some("aaaa1111bbbb2222cccc3333dddd4444aaaa1111bbbb2222cccc3333dddd4444")
    );

    let info_warming = serde_json::json!({
        "data": [{
            "flare": {
                "selene": {
                    "attached": true,
                    "ready": false,
                    "scope_id": "aaaa1111",
                    "compression": "off"
                }
            }
        }]
    });
    assert_eq!(
        parse_selene_scope_info(&info_warming)
            .unwrap()
            .ready_scope_id(),
        None
    );

    let info_older = serde_json::json!({ "data": [{ "model_name": "legacy" }] });
    assert_eq!(parse_selene_scope_info(&info_older), None);

    let prom_b0 = "\
# HELP flare_handoff_restore_total Disaggregated prefix handoff restore outcomes.\n\
# TYPE flare_handoff_restore_total counter\n\
flare_handoff_restore_total{outcome=\"hit\"} 22\n\
flare_handoff_restore_total{outcome=\"gpu_resident\"} 5\n\
flare_handoff_restore_total{outcome=\"fallback\"} 2\n\
flare_handoff_restore_total{outcome=\"strict_failed\"} 1\n\
# TYPE flare_handoff_fallback_total counter\n\
flare_handoff_fallback_total{reason=\"rpc_failed\"} 1\n\
flare_handoff_fallback_total{reason=\"claim_failed\"} 1\n\
flare_handoff_fallback_total{reason=\"scope_mismatch\"} 0\n\
flare_handoff_fallback_total{reason=\"unsupported_media\"} 3\n\
# TYPE flare_handoff_rpc_seconds histogram\n\
flare_handoff_rpc_seconds_bucket{le=\"0.01\"} 10\n\
flare_handoff_rpc_seconds_bucket{le=\"0.1\"} 20\n\
flare_handoff_rpc_seconds_bucket{le=\"+Inf\"} 22\n\
flare_handoff_rpc_seconds_sum 0.44\n\
flare_handoff_rpc_seconds_count 22\n";

    let m = parse_flare_metrics(prom_b0);
    assert!(m.scraped);
    assert_eq!(m.handoff_restore_hit_total, 22);
    assert_eq!(m.handoff_restore_gpu_resident_total, 5);
    assert_eq!(m.handoff_restore_fallback_total, 2);
    assert_eq!(m.handoff_restore_strict_failed_total, 1);
    assert_eq!(m.handoff_fallback_rpc_failed_total, 1);
    assert_eq!(m.handoff_fallback_claim_failed_total, 1);
    assert_eq!(m.handoff_fallback_scope_mismatch_total, 0);
    assert_eq!(m.handoff_fallback_unsupported_media_total, 3);
    assert!((m.handoff_rpc_seconds_sum - 0.44).abs() < 1e-6);
    assert_eq!(m.handoff_rpc_seconds_count, 22);

    // Mixed-version histogram aggregation MUST drop partial-coverage finite `le="0.05"`
    // so aggregated cumulative buckets stay strictly monotonic for `histogram_quantile()`,
    // while keeping shared buckets and `+Inf` in numeric order.
    let prom_b1 = "\
# TYPE flare_handoff_rpc_seconds histogram\n\
flare_handoff_rpc_seconds_bucket{le=\"0.01\"} 4\n\
flare_handoff_rpc_seconds_bucket{le=\"0.05\"} 7\n\
flare_handoff_rpc_seconds_bucket{le=\"0.1\"} 8\n\
flare_handoff_rpc_seconds_bucket{le=\"+Inf\"} 8\n\
flare_handoff_rpc_seconds_sum 0.16\n\
flare_handoff_rpc_seconds_count 8\n";
    let agg = aggregate_prometheus_metrics(&[("b0", prom_b0), ("b1", prom_b1)]);
    assert!(
        !agg.contains("le=\"0.05\""),
        "partial-coverage finite le=\"0.05\" bucket must be dropped to preserve monotonicity:\n{agg}"
    );
    let pos_001 = agg
        .find("flare_handoff_rpc_seconds_bucket{le=\"0.01\"} 14")
        .expect("0.01 bucket missing");
    let pos_01 = agg
        .find("flare_handoff_rpc_seconds_bucket{le=\"0.1\"} 28")
        .expect("0.1 bucket missing");
    let pos_inf = agg
        .find("flare_handoff_rpc_seconds_bucket{le=\"+Inf\"} 30")
        .expect("+Inf bucket missing");
    assert!(pos_001 < pos_01 && pos_01 < pos_inf);
    assert!(agg.contains("flare_handoff_rpc_seconds_count 30\n"));

    // Multi-label histograms group buckets by non-`le` labels without interleaving.
    let multi_lbl_a = "\
# TYPE flare_demo_seconds histogram\n\
flare_demo_seconds_bucket{model=\"b\",le=\"0.5\"} 3\n\
flare_demo_seconds_bucket{model=\"b\",le=\"+Inf\"} 3\n\
flare_demo_seconds_bucket{model=\"a\",le=\"0.5\"} 1\n\
flare_demo_seconds_bucket{model=\"a\",le=\"+Inf\"} 2\n";
    let multi_lbl_b = "\
# TYPE flare_demo_seconds histogram\n\
flare_demo_seconds_bucket{model=\"a\",le=\"0.5\"} 2\n\
flare_demo_seconds_bucket{model=\"a\",le=\"+Inf\"} 4\n\
flare_demo_seconds_bucket{model=\"b\",le=\"0.5\"} 1\n\
flare_demo_seconds_bucket{model=\"b\",le=\"+Inf\"} 1\n";
    let agg_ml = aggregate_prometheus_metrics(&[("b0", multi_lbl_a), ("b1", multi_lbl_b)]);
    let a_05 = agg_ml
        .find("flare_demo_seconds_bucket{model=\"a\",le=\"0.5\"} 3")
        .unwrap();
    let a_inf = agg_ml
        .find("flare_demo_seconds_bucket{model=\"a\",le=\"+Inf\"} 6")
        .unwrap();
    let b_05 = agg_ml
        .find("flare_demo_seconds_bucket{model=\"b\",le=\"0.5\"} 4")
        .unwrap();
    let b_inf = agg_ml
        .find("flare_demo_seconds_bucket{model=\"b\",le=\"+Inf\"} 4")
        .unwrap();
    assert!(a_05 < a_inf && a_inf < b_05 && b_05 < b_inf);
}

// ---- 2. Auto-Selene scope_id pool spillover & Disaggregated PD Soft-PD/handoff health ----

#[test]
fn auto_selene_scope_grouping_spills_within_matching_pool_only() {
    let specs = vec![
        parse_backend_spec("sm120-a=http://192.0.2.1:8000,weight=1", 0).unwrap(),
        parse_backend_spec("sm120-b=http://192.0.2.2:8000,weight=1", 1).unwrap(),
        parse_backend_spec("spark-a=http://192.0.2.3:8000,weight=1", 2).unwrap(),
    ];
    // Notice `--shared-selene` is FALSE — auto-discovery comes solely from matching `scope_id`!
    let router = Router::new(
        specs,
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: false,
            max_prefix_imbalance: None,
            ..Default::default()
        },
    )
    .unwrap();

    let scope_a = SeleneScopeInfo {
        attached: true,
        ready: true,
        scope_id: Some("scope_sm120_shared".to_owned()),
        offload_identity: None,
        compression: Some("off".to_owned()),
    };
    let scope_b = SeleneScopeInfo {
        attached: true,
        ready: true,
        scope_id: Some("scope_spark_isolated".to_owned()),
        offload_identity: None,
        compression: Some("off".to_owned()),
    };
    router.backends()[0]
        .telemetry
        .update_selene_scope(Some(scope_a.clone()));
    router.backends()[1]
        .telemetry
        .update_selene_scope(Some(scope_a));
    router.backends()[2]
        .telemetry
        .update_selene_scope(Some(scope_b));

    let sys = "Shared prefix block across Selene pool. ".repeat(40);
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": sys}, {"role": "user", "content": "Go"}]
        }))
        .unwrap(),
    );

    // Warm prefix on sm120-a (idx 0) while BOTH same-scope sm120-b (idx 1) AND isolated
    // spark-a (idx 2) are completely idle!
    let warm = router
        .acquire(Some(req.clone()), (1 << 1) | (1 << 2))
        .unwrap();
    assert_eq!(warm.backend_idx(), 0);
    warm.mark_first_byte();

    // Scenario B: Concurrent request with same prefix while sm120-a is busy MUST spill INSIDE
    // Pool A onto same-scope sm120-b (NEVER onto idle cold spark-a)!
    let spilled = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(
        spilled.backend_idx(),
        1,
        "matching ready scope_id must keep spillover inside the matching Selene pool ahead of idle cold spark-a"
    );

    // Scenario A: Now BOTH sm120-a (active=1) and sm120-b (active=1) are equally busy inside
    // Pool A while unrelated spark-a is idle (active=0). Pool A's pool-local imbalance is 0
    // and global imbalance is 1 (< default local max_prefix_imbalance 2), so traffic MUST stay
    // inside Pool A (sm120-a) instead of prematurely spilling onto cold spark-a!
    let stay_in_pool = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(
        stay_in_pool.backend_idx(),
        0,
        "Pool A must NOT prematurely spill onto unrelated cold spark-a when pool-local imbalance is 0"
    );
    stay_in_pool.mark_completed();
    drop(stay_in_pool);
    spilled.mark_completed();
    drop(spilled);
    warm.mark_completed();
    drop(warm);

    // Scenario C (saturation overflow): saturate sm120-a (`max_concurrency = 1`) while idle
    // sm120-b has higher `routed_total` than idle cold spark-a (`routed_total == 0`).
    // Secondary Selene-restore credit MUST still steer saturation overflow onto sm120-b!
    router.backends()[0].telemetry.set_max_concurrency(1);
    let sat_warm = router
        .acquire(Some(req.clone()), (1 << 1) | (1 << 2))
        .unwrap();
    assert_eq!(sat_warm.backend_idx(), 0);
    let sat_spill = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(
        sat_spill.backend_idx(),
        1,
        "saturation overflow from sm120-a must keep secondary Selene-restore affinity onto sm120-b ahead of cold spark-a"
    );
    sat_spill.mark_completed();
    drop(sat_spill);
    sat_warm.mark_completed();
    drop(sat_warm);
    router.backends()[0].telemetry.set_max_concurrency(0);

    // Now warm prefix on isolated spark-a (sole holder of scope_b): without a same-scope peer,
    // C=2 sticks to spark-a (default local max_prefix_imbalance = 2).
    let req2 = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": "Isolated spark prefix ".repeat(40)}, {"role": "user", "content": "Q"}]
        }))
        .unwrap(),
    );
    let warm_sp = router
        .acquire(Some(req2.clone()), (1 << 0) | (1 << 1))
        .unwrap();
    assert_eq!(warm_sp.backend_idx(), 2);
    warm_sp.mark_first_byte();

    let sticky_sp = router.acquire(Some(req2), 0).unwrap();
    assert_eq!(
        sticky_sp.backend_idx(),
        2,
        "isolated scope_id with no matching peer must retain local stickiness"
    );
    sticky_sp.mark_completed();
    warm_sp.mark_completed();
}

#[test]
fn disaggregated_decode_relaxes_soft_pd_when_healthy_and_penalizes_fallbacks_or_strict_failures() {
    let specs = vec![
        parse_backend_spec("decode-0=http://192.0.2.1:8000", 0).unwrap(),
        parse_backend_spec("decode-1=http://192.0.2.2:8000", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            prefill_busy_threshold: 1_024,
            ..Default::default()
        },
    )
    .unwrap();

    let t0 = Instant::now();
    // First-scrape startup with pre-existing historical fallback/strict_failed counters MUST NOT
    // trigger false-positive recent alarms.
    let historical_pd = FlareMetrics {
        scraped: true,
        free_request_slots: 16,
        handoff_restore_hit_total: 100,
        handoff_restore_fallback_total: 5,
        handoff_restore_strict_failed_total: 3,
        handoff_fallback_unsupported_media_total: 2,
        handoff_rpc_seconds_sum: 1.5,
        handoff_rpc_seconds_count: 100,
        uptime_seconds: 100.0,
        uptime_observed: true,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&historical_pd, 0, t0);
    router.backends()[1]
        .telemetry
        .update_flare_metrics_with_outcome_at(&historical_pd, 0, t0);
    let snap0 = router.backends()[0].telemetry.snapshot();
    assert!(snap0.disaggregated_decode);
    assert_eq!(snap0.recent_handoff_fallbacks, 0);
    assert_eq!(snap0.recent_handoff_strict_failures, 0);
    assert!((snap0.handoff_rpc_avg_ms - 15.0).abs() < 0.5);

    // Normal VLM `unsupported_media` fallback increments MUST NOT trigger infra fallback alarms.
    let mut vlm_pd = historical_pd.clone();
    vlm_pd.handoff_restore_fallback_total += 4;
    vlm_pd.handoff_fallback_unsupported_media_total += 4;
    vlm_pd.uptime_seconds = 101.0;
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&vlm_pd, 0, t0 + Duration::from_secs(1));
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .recent_handoff_fallbacks,
        0,
        "VLM unsupported_media fallbacks must not penalize healthy PD decode nodes"
    );

    // Warm a short prefix onto decode-0.
    let short_req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": "Short system ".repeat(30)}, {"role": "user", "content": "hi"}]
        }))
        .unwrap(),
    );
    let warm = router.acquire(Some(short_req.clone()), 1 << 1).unwrap();
    warm.mark_first_byte();
    warm.mark_completed();
    drop(warm);

    // Dispatch a huge 8K-token prompt onto decode-0 (still awaiting remote PrefillHandoff).
    let huge_req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "X".repeat(32_000)
        }))
        .unwrap(),
    );
    let big_lease = router.acquire(Some(huge_req), 1 << 1).unwrap();
    assert!(router.backends()[0].inflight_prefill_tokens() >= 4_096);

    // Because decode-0 is a healthy Disaggregated Decode node (remote prefill, 0 infra fallbacks),
    // the short prefix-matched request STILL sticks to decode-0 for local `has_ready_prefix`!
    let sticky_short = router.acquire(Some(short_req.clone()), 0).unwrap();
    assert_eq!(sticky_short.backend_idx(), 0);
    assert_eq!(sticky_short.reason(), RouteReason::PrefixHit);
    sticky_short.mark_completed();
    drop(sticky_short);

    // Strict handoff failure ALONE (with 0 fallback increments) must re-engage Soft-PD, steer to
    // decode-1, AND hold across quiet scrapes without flapping back after 1 tick.
    let mut strict_err_pd = vlm_pd.clone();
    strict_err_pd.handoff_restore_strict_failed_total += 1;
    strict_err_pd.uptime_seconds = 102.0;
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&strict_err_pd, 0, t0 + Duration::from_secs(2));
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .recent_handoff_strict_failures,
        1
    );

    // One quiet scrape later (delta == 0), hold window keeps the penalty active (zero flapping).
    let mut quiet_pd = strict_err_pd.clone();
    quiet_pd.uptime_seconds = 103.0;
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&quiet_pd, 0, t0 + Duration::from_secs(3));
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .recent_handoff_strict_failures,
        1,
        "strict failure hold window must prevent 500ms flapping on the next quiet scrape"
    );

    let steered = router.acquire(Some(short_req), 0).unwrap();
    assert_eq!(
        steered.backend_idx(),
        1,
        "strict_failed on decode-0 must re-engage Soft-PD and steer to healthy decode-1"
    );
    steered.mark_completed();
    big_lease.mark_completed();
    drop(steered);
    drop(big_lease);

    // After 12 quiet ticks, the hold window expires cleanly back to 0.
    for step in 4..=16 {
        let mut q = quiet_pd.clone();
        q.uptime_seconds = 100.0 + step as f64;
        router.backends()[0]
            .telemetry
            .update_flare_metrics_with_outcome_at(&q, 0, t0 + Duration::from_secs(step));
    }
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .recent_handoff_strict_failures,
        0
    );

    // Restart clears disaggregated_decode state cleanly (and generic fallback clears it too).
    let restarted_m = FlareMetrics {
        scraped: true,
        free_request_slots: 16,
        uptime_seconds: 1.0,
        uptime_observed: true,
        ..Default::default()
    };
    let out = router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&restarted_m, 0, t0 + Duration::from_secs(20));
    assert!(out.restarted);
    assert!(
        !router.backends()[0]
            .telemetry
            .snapshot()
            .disaggregated_decode
    );

    // Generic OpenAI probe clears disaggregated_decode and selene_scope.
    router.backends()[1]
        .telemetry
        .update_selene_scope(Some(SeleneScopeInfo {
            attached: true,
            ready: true,
            scope_id: Some("scope_x".to_owned()),
            offload_identity: None,
            compression: None,
        }));
    router.backends()[1].telemetry.mark_generic_healthy();
    assert!(
        !router.backends()[1]
            .telemetry
            .snapshot()
            .disaggregated_decode
    );
    assert!(router.backends()[1].telemetry.selene_scope().is_none());
}

// ---- 3. Hot-Load Adapter canonicalization, JSON & multipart parsing ----

#[test]
fn adapter_canonicalization_validation_and_multipart_extraction_match_helios() {
    // Request parsing validation.
    assert_eq!(
        parse_request_adapters_value(&serde_json::Value::Null),
        Some(vec![])
    );
    assert_eq!(
        parse_request_adapters_value(&serde_json::json!([])),
        Some(vec![])
    );
    let ok = parse_request_adapters_value(&serde_json::json!([
        {"id": "  style-a  ", "scale": 0.75},
        {"id": "detail", "scale": null},
        {"id": "neg", "scale": -0.5}
    ]))
    .unwrap();
    assert_eq!(ok.len(), 3);
    assert_eq!(ok[0].id, "style-a");
    assert_eq!(ok[0].scale, Some(0.75));
    assert_eq!(ok[1].scale, None);
    assert_eq!(ok[2].scale, Some(-0.5));

    // Reject unknown keys, empty IDs, FP32 overflow, and subnormal-to-zero underflow.
    assert_eq!(
        parse_request_adapters_value(&serde_json::json!([{"id": "a", "extra": 1}])),
        None
    );
    assert_eq!(
        parse_request_adapters_value(&serde_json::json!([{"id": "   "}])),
        None
    );
    assert_eq!(
        parse_request_adapters_value(&serde_json::json!([{"id": "a", "scale": 1e308}])),
        None
    );
    assert_eq!(
        parse_request_adapters_value(&serde_json::json!([{"id": "a", "scale": 1e-50}])),
        None
    );

    // Helios cohort resolution rules: case-sensitive id/adapter_name/core_id, default scale,
    // duplicate core_id rejected even when scale==0.0, +0.0/-0.0 dropped, sorted by core_id.
    let cache = AdaptersCache {
        supported: true,
        raw_payload: None,
        descriptors: vec![
            AdapterDescriptor {
                id: "style-a".to_owned(),
                adapter_name: "watercolor".to_owned(),
                core_id: "bbbb".to_owned(),
                base_model_identity: "flux".to_owned(),
                default_scale: 0.8,
                phases: vec!["patch_commit".to_owned()],
                touched_bytes: 0,
                weight_bytes: 0,
                loaded: true,
                active: false,
                active_scale: None,
            },
            AdapterDescriptor {
                id: "detail".to_owned(),
                adapter_name: "sharp".to_owned(),
                core_id: "aaaa".to_owned(),
                base_model_identity: "flux".to_owned(),
                default_scale: 0.0, // Helios normalizes 0.0 default_scale -> 1.0
                phases: vec!["patch_commit".to_owned()],
                touched_bytes: 0,
                weight_bytes: 0,
                loaded: false,
                active: false,
                active_scale: None,
            },
        ],
        active_cohort_raw: vec![],
        active_cohort: CanonicalCohort::base(),
    };

    // Order-independent resolution by alias / adapter_name / core_id produces identical CanonicalCohort!
    let c1 = cache
        .resolve_cohort(&[
            RequestAdapterSpec {
                id: "style-a".to_owned(),
                scale: None,
            },
            RequestAdapterSpec {
                id: "aaaa".to_owned(),
                scale: None,
            },
        ])
        .unwrap();
    let c2 = cache
        .resolve_cohort(&[
            RequestAdapterSpec {
                id: "sharp".to_owned(),
                scale: Some(1.0),
            },
            RequestAdapterSpec {
                id: "watercolor".to_owned(),
                scale: Some(0.8),
            },
        ])
        .unwrap();
    assert_eq!(c1, c2);
    assert_eq!(c1.entries()[0].0, "aaaa");
    assert_eq!(c1.entries()[1].0, "bbbb");

    // Duplicate core_id rejected even when one has scale 0.0.
    assert_eq!(
        cache.resolve_cohort(&[
            RequestAdapterSpec {
                id: "style-a".to_owned(),
                scale: Some(0.5),
            },
            RequestAdapterSpec {
                id: "watercolor".to_owned(),
                scale: Some(0.0),
            },
        ]),
        None
    );

    // Zero scales (-0.0 / +0.0) drop cleanly to Base cohort.
    assert_eq!(
        cache.resolve_cohort(&[RequestAdapterSpec {
            id: "style-a".to_owned(),
            scale: Some(-0.0),
        }]),
        Some(CanonicalCohort::base())
    );

    // Multipart extraction with raw non-UTF-8 PNG bytes & `\n` headers containing `\r\n\r\n` inside PNG!
    let mut mp = Vec::new();
    mp.extend_from_slice(b"--bndry123\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\nContent-Type: image/png\n\n");
    mp.extend_from_slice(b"\x89PNG\r\n\x1a\n\xff\xfe\r\n\r\nBINARYDATA");
    mp.extend_from_slice(
        b"\n--bndry123\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nFlux-Dev\r\n",
    );
    mp.extend_from_slice(b"--bndry123\r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n[{\"id\":\"style-a\",\"scale\":0.7}]\r\n");
    mp.extend_from_slice(
        b"--bndry123\r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n   \r\n",
    );
    mp.extend_from_slice(b"--bndry123--\r\n");

    // `/v1/images/edits` ignores trailing whitespace-only `adapters` part and preserves prior valid part!
    let edits_info = extract_adapter_request_info(
        "/v1/images/edits",
        Some("multipart/form-data; boundary=\"bndry123\""),
        false,
        &mp,
    )
    .unwrap();
    assert_eq!(edits_info.model.as_deref(), Some("Flux-Dev"));
    let specs = edits_info.adapters.unwrap();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].id, "style-a");

    // `/v1/videos` treats trailing whitespace-only `adapters` part as parse error (`Err(())`).
    let vid_info = extract_adapter_request_info(
        "/v1/videos",
        Some("multipart/form-data; boundary=bndry123"),
        false,
        &mp,
    )
    .unwrap();
    assert!(vid_info.adapters.is_err());

    // Non-adapter path and compressed payloads return None cleanly.
    assert_eq!(
        extract_adapter_request_info(
            "/v1/chat/completions",
            Some("application/json"),
            false,
            b"{}"
        ),
        None
    );
    assert_eq!(
        extract_adapter_request_info(
            "/v1/images/generations",
            Some("application/json"),
            true,
            b"{}"
        ),
        None
    );
}

// ---- 4. End-to-End Integration Test: Disaggregated PD + Hot-Load Adapters + TUI Badges ----

struct MockPdAdapterBackend {
    addr: SocketAddr,
    shutdown: Arc<Notify>,
    requests_seen: Arc<AtomicU64>,
}

impl MockPdAdapterBackend {
    async fn start(
        name: &str,
        selene_scope: Option<&str>,
        handoff_hits: u64,
        adapters_payload: serde_json::Value,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(Notify::new());
        let requests_seen = Arc::new(AtomicU64::new(0));

        let name = name.to_owned();
        let scope = selene_scope.map(str::to_owned);
        let shut_c = Arc::clone(&shutdown);
        let reqs_c = Arc::clone(&requests_seen);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shut_c.notified() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let io = TokioIo::new(stream);
                        let name = name.clone();
                        let scope = scope.clone();
                        let adapters_payload = adapters_payload.clone();
                        let reqs = Arc::clone(&reqs_c);
                        let shut = Arc::clone(&shut_c);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let name = name.clone();
                                let scope = scope.clone();
                                let adapters_payload = adapters_payload.clone();
                                let reqs = Arc::clone(&reqs);
                                async move {
                                    let path = req.uri().path().to_owned();
                                    let body_bytes = req
                                        .into_body()
                                        .collect()
                                        .await
                                        .map(|c| c.to_bytes())
                                        .unwrap_or_default();
                                    let resp = match path.as_str() {
                                        "/metrics" => {
                                            let prom = format!(
                                                "# TYPE flare_active_requests gauge\nflare_active_requests 0\n\
                                                 # TYPE flare_free_request_slots gauge\nflare_free_request_slots 16\n\
                                                 # TYPE flare_uptime_seconds gauge\nflare_uptime_seconds 200\n\
                                                 # TYPE flare_handoff_restore_total counter\n\
                                                 flare_handoff_restore_total{{outcome=\"hit\"}} {handoff_hits}\n\
                                                 flare_handoff_restore_total{{outcome=\"fallback\"}} 0\n\
                                                 flare_handoff_restore_total{{outcome=\"strict_failed\"}} 0\n\
                                                 # TYPE flare_handoff_rpc_seconds histogram\n\
                                                 flare_handoff_rpc_seconds_bucket{{le=\"+Inf\"}} {handoff_hits}\n\
                                                 flare_handoff_rpc_seconds_sum {:.3}\n\
                                                 flare_handoff_rpc_seconds_count {handoff_hits}\n",
                                                handoff_hits as f64 * 0.015
                                            );
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("text/plain"))
                                                .body(Full::new(Bytes::from(prom)))
                                                .unwrap()
                                        }
                                        "/v1/models" => {
                                            let body = serde_json::json!({
                                                "object": "list",
                                                "data": [{ "id": "Flux-Core", "object": "model" }]
                                            });
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                                .unwrap()
                                        }
                                        "/v1/model/info" => {
                                            let body = if let Some(ref sid) = scope {
                                                serde_json::json!({
                                                    "data": [{
                                                        "model_name": "Flux-Core",
                                                        "flare": {
                                                            "selene": {
                                                                "attached": true,
                                                                "ready": true,
                                                                "scope_id": sid,
                                                                "compression": "off"
                                                            }
                                                        }
                                                    }]
                                                })
                                            } else {
                                                serde_json::json!({ "data": [{ "model_name": "Flux-Core" }] })
                                            };
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                                .unwrap()
                                        }
                                        "/v1/adapters" => Response::builder()
                                            .status(StatusCode::OK)
                                            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                            .body(Full::new(Bytes::from(
                                                serde_json::to_vec(&adapters_payload).unwrap(),
                                            )))
                                            .unwrap(),
                                        "/v1/images/generations" | "/v1/images/edits" | "/v1/videos" => {
                                            reqs.fetch_add(1, Ordering::AcqRel);
                                            if body_bytes.windows(14).any(|w| w == b"does-not-exist")
                                                || body_bytes.windows(13).any(|w| w == b"force-bad-req")
                                            {
                                                Response::builder()
                                                    .status(StatusCode::BAD_REQUEST)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .body(Full::new(Bytes::from_static(
                                                        b"{\"error\":{\"message\":\"invalid diffusion request\"}}",
                                                    )))
                                                    .unwrap()
                                            } else {
                                                let parsed_model = serde_json::from_slice::<serde_json::Value>(&body_bytes)
                                                    .ok()
                                                    .and_then(|v| v.get("model").and_then(|m| m.as_str()).map(str::to_owned));
                                                let body = serde_json::json!({
                                                    "backend": name,
                                                    "model": parsed_model,
                                                    "ok": true
                                                });
                                                Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                                                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                                    .unwrap()
                                            }
                                        }
                                        _ => Response::builder()
                                            .status(StatusCode::NOT_FOUND)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    };
                                    Ok::<_, Infallible>(resp)
                                }
                            });
                            let builder = AutoServerBuilder::new(TokioExecutor::new());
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
            shutdown,
            requests_seen,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn stop(&self) {
        self.shutdown.notify_waiters();
    }
}

#[tokio::test]
async fn integration_pd_discovery_and_adapter_cohort_sticky_routing_end_to_end() {
    let adapters_a = serde_json::json!({
        "object": "list",
        "data": [{
            "id": "style-a",
            "adapter_name": "watercolor",
            "core_id": "aaaa000000000000000000000000000000000000000000000000000000000001",
            "base_model_identity": "Flux-Core",
            "default_scale": 0.8,
            "phases": ["patch_commit"],
            "loaded": true,
            "active": true,
            "active_scale": 0.8
        }],
        "active_cohort": [{
            "id": "style-a",
            "adapter_name": "watercolor",
            "core_id": "aaaa000000000000000000000000000000000000000000000000000000000001",
            "scale": 0.8
        }]
    });
    let adapters_b = serde_json::json!({
        "object": "list",
        "data": [
            {
                "id": "style-a",
                "adapter_name": "watercolor",
                "core_id": "aaaa000000000000000000000000000000000000000000000000000000000001",
                "base_model_identity": "Flux-Core",
                "default_scale": 0.8,
                "phases": ["patch_commit"],
                "loaded": false,
                "active": false,
                "active_scale": null
            },
            {
                "id": "style-b",
                "adapter_name": "cinematic",
                "core_id": "bbbb000000000000000000000000000000000000000000000000000000000002",
                "base_model_identity": "Flux-Core",
                "default_scale": 1.0,
                "phases": ["patch_commit"],
                "loaded": true,
                "active": false,
                "active_scale": null
            }
        ],
        "active_cohort": []
    });

    let scope_hex = "9999000000000000000000000000000000000000000000000000000000000009";
    let b0 = MockPdAdapterBackend::start("diff-a", Some(scope_hex), 12, adapters_a).await;
    let b1 = MockPdAdapterBackend::start("diff-b", Some(scope_hex), 0, adapters_b).await;

    let specs = vec![
        parse_backend_spec(&format!("diff-a={}", b0.url()), 0).unwrap(),
        parse_backend_spec(&format!("diff-b={}", b1.url()), 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            aliases: vec![parse_model_alias("flux-short=Flux-Core").unwrap()],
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
    let shut_c = Arc::clone(&shutdown);
    let state_c = Arc::clone(&state);
    tokio::spawn(async move {
        let _ = serve_with_admin(
            listener,
            None,
            state_c,
            async move { shut_c.notified().await },
            std::future::pending(),
        )
        .await;
    });

    let mut conn = HttpConnector::new();
    conn.set_nodelay(true);
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(conn);

    // 1. Verify merged `GET /v1/adapters` lists both adapters with per-backend membership & active cohorts.
    let a_resp = client
        .get(format!("http://{addr}/v1/adapters").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(a_resp.status(), StatusCode::OK);
    let a_json: serde_json::Value =
        serde_json::from_slice(&a_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(a_json["object"], "list");
    assert_eq!(a_json["data"].as_array().unwrap().len(), 2);
    assert_eq!(a_json["data"][0]["id"], "style-a");
    assert_eq!(
        a_json["data"][0]["backends"],
        serde_json::json!(["diff-a", "diff-b"])
    );
    assert_eq!(a_json["data"][1]["id"], "style-b");
    assert_eq!(a_json["data"][1]["backends"], serde_json::json!(["diff-b"]));
    assert_eq!(a_json["active_cohort"].as_array().unwrap().len(), 1);
    assert_eq!(
        a_json["active_cohorts_by_backend"]["diff-a"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        a_json["active_cohorts_by_backend"]["diff-b"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // 2. Request for `style-a` (via `adapter_name` "watercolor" + default scale) MUST stick to
    // `diff-a` (`x-iris-reason: adapter-cohort`)!
    let r_style_a = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/images/generations"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"Flux-Core","prompt":"forest","adapters":[{"id":"watercolor"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_style_a.status(), StatusCode::OK);
    assert_eq!(
        r_style_a.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "diff-a"
    );
    assert_eq!(
        r_style_a.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "adapter-cohort"
    );
    let _ = r_style_a.into_body().collect().await.unwrap();

    // 3. Base request (no `adapters` key) MUST stick to `diff-b` (`active_cohort == []`) instead
    // of causing a full-drain weight reload on `diff-a`!
    let r_base = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/images/generations"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"Flux-Core","prompt":"plain landscape"}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_base.status(), StatusCode::OK);
    assert_eq!(
        r_base.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "diff-b"
    );
    assert_eq!(
        r_base.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "adapter-cohort"
    );
    let _ = r_base.into_body().collect().await.unwrap();

    // 4. Multipart `/v1/images/edits` with raw PNG bytes requesting `style-b` (only on `diff-b`):
    // First call routes to `diff-b` via capability filter and sets optimistic cohort; immediate
    // second call hits `adapter-cohort` on `diff-b` before any new scrape!
    let mut mp = Vec::new();
    mp.extend_from_slice(b"--mpb\r\nContent-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\n\r\n\x89PNG\xff\xfe\r\n");
    mp.extend_from_slice(b"--mpb\r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n[{\"id\":\"style-b\"}]\r\n--mpb--\r\n");
    for attempt in 0..2 {
        let r_b = client
            .request(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("http://{addr}/v1/images/edits"))
                    .header(CONTENT_TYPE, "multipart/form-data; boundary=mpb")
                    .body(Full::new(Bytes::from(mp.clone())))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r_b.status(), StatusCode::OK);
        assert_eq!(r_b.headers().get(HEADER_ROUTER_BACKEND).unwrap(), "diff-b");
        if attempt == 1 {
            assert_eq!(
                r_b.headers().get(HEADER_ROUTER_REASON).unwrap(),
                "adapter-cohort"
            );
        }
        let _ = r_b.into_body().collect().await.unwrap();
    }

    // 5. Unknown adapter still forwards to upstream so Helios returns canonical HTTP 400 (not 503).
    let r_bad = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/images/generations"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"Flux-Core","prompt":"x","adapters":[{"id":"does-not-exist"}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_bad.status(), StatusCode::BAD_REQUEST);
    let _ = r_bad.into_body().collect().await.unwrap();

    // 5b. JSON `--alias` + adapter routing rewrites `"flux-short"` -> `"Flux-Core"` in a single
    // pass AND hits `diff-a` (`adapter-cohort`) for `style-a`.
    let r_alias = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/images/generations"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"flux-short","prompt":"a cat","adapters":[{"id":"style-a","scale":0.8}]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_alias.status(), StatusCode::OK);
    assert_eq!(
        r_alias.headers().get(HEADER_ROUTER_BACKEND).unwrap(),
        "diff-a"
    );
    assert_eq!(
        r_alias.headers().get(HEADER_ROUTER_REASON).unwrap(),
        "adapter-cohort"
    );
    let alias_json: serde_json::Value =
        serde_json::from_slice(&r_alias.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(alias_json["model"], "Flux-Core");

    // 5c. Non-2xx upstream response (HTTP 400) rolls back optimistic cohort so `diff-a` stays on
    // `[style-a]` instead of getting poisoned to Base!
    let r_fail = client
        .request(
            Request::builder()
                .method(Method::POST)
                .uri(format!("http://{addr}/v1/images/generations"))
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(
                    r#"{"model":"Flux-Core","prompt":"force-bad-req","adapters":[]}"#,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_fail.status(), StatusCode::BAD_REQUEST);
    let _ = r_fail.into_body().collect().await.unwrap();
    assert!(
        !state.router.backends()[0]
            .effective_active_cohort()
            .is_base()
            && !state.router.backends()[1]
                .effective_active_cohort()
                .is_base(),
        "HTTP 400 must roll back optimistic Base cohort on whichever backend handled it"
    );

    // 6. Verify `/status` and `/metrics` expose PD & adapter telemetry cleanly.
    let st_resp = client
        .get(format!("http://{addr}/status").parse().unwrap())
        .await
        .unwrap();
    let st_json: serde_json::Value =
        serde_json::from_slice(&st_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(st_json["backends"][0]["disaggregated_decode"], true);
    assert_eq!(st_json["backends"][0]["selene_scope_ready"], true);
    assert_eq!(st_json["backends"][0]["handoff_rpc_avg_ms"], 15.0);
    assert_eq!(st_json["backends"][0]["active_adapters_count"], 1);
    assert_eq!(st_json["backends"][1]["disaggregated_decode"], false);
    assert_eq!(st_json["backends"][1]["adapters_count"], 2);
    assert!(st_json["total_adapter_cohort_hits"].as_u64().unwrap() >= 3);

    let prom_resp = client
        .get(format!("http://{addr}/metrics").parse().unwrap())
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
    assert!(prom_text.contains("iris_backend_disaggregated_decode{backend=\"diff-a\"} 1\n"));
    assert!(prom_text.contains("iris_backend_disaggregated_decode{backend=\"diff-b\"} 0\n"));
    assert!(prom_text.contains("iris_backend_handoff_rpc_avg_seconds{backend=\"diff-a\"} 0.015"));
    assert!(prom_text.contains("iris_adapter_cohort_hits_total{backend=\"diff-a\"} 2\n"));
    assert!(prom_text.contains("iris_adapter_cohort_hits_total{backend=\"diff-b\"} 2\n"));
    assert!(b0.requests_seen.load(Ordering::Acquire) >= 1);
    assert!(b1.requests_seen.load(Ordering::Acquire) >= 3);

    #[cfg(feature = "tui")]
    {
        let mut snap: iris::tui::StatusSnapshot = serde_json::from_value(st_json).unwrap();
        let mut app = iris::tui::TopApp::new(format!("http://{addr}"), 250, true);
        app.apply_snapshot(snap.clone());
        let frame_ok = iris::tui::render_once_frame(&app, 124, 28);
        assert!(frame_ok.contains("✓ PD 15.0ms"));

        // Corrupt non-finite handoff_rpc_avg_ms degrades gracefully to `✓ PD`.
        let mut inf_snap = snap.clone();
        inf_snap.backends[0].handoff_rpc_avg_ms = f64::INFINITY;
        app.apply_snapshot(inf_snap);
        let frame_inf = iris::tui::render_once_frame(&app, 124, 28);
        assert!(frame_inf.contains("✓ PD"));
        assert!(!frame_inf.contains("✓ PD —"));

        // Verify fallback and strict-failure PD alarm badges render in BOTH wide (124x28)
        // and compact (80x24) layouts, across all 5 themes and `--no-color`.
        snap.backends[0].recent_handoff_fallbacks = 1;
        app.apply_snapshot(snap.clone());
        let frame_fb = iris::tui::render_once_frame(&app, 124, 28);
        assert!(frame_fb.contains("pd:fb"));
        let compact_fb = iris::tui::render_once_frame(&app, 80, 24);
        assert!(compact_fb.contains("pfb"));

        snap.backends[0].recent_handoff_strict_failures = 2;
        app.apply_snapshot(snap);
        let frame_err = iris::tui::render_once_frame(&app, 124, 28);
        assert!(frame_err.contains("pd:err"));
        let compact_err = iris::tui::render_once_frame(&app, 80, 24);
        assert!(compact_err.contains("pd!"));

        for theme in [
            iris::tui::TopTheme::Slate,
            iris::tui::TopTheme::Nord,
            iris::tui::TopTheme::Amber,
            iris::tui::TopTheme::Mono,
            iris::tui::TopTheme::Prism,
        ] {
            app.theme = theme;
            let plain = iris::tui::render_once_frame(&app, 124, 28);
            assert!(!plain.contains('\x1b'));
            assert!(plain.contains("pd:err"));
        }

        // Backwards compatibility: v0.9 `/status` JSON without v0.10 PD/adapter keys parses cleanly.
        let v09_json = r#"{
            "status": "ok",
            "uptime_s": 42.0,
            "policy": "soft-pd",
            "healthy_backends": 1,
            "total_backends": 1,
            "backends": [{
                "id": "legacy-0",
                "url": "http://192.0.2.10:8000",
                "health": "healthy"
            }]
        }"#;
        let v09_snap: iris::tui::StatusSnapshot = serde_json::from_str(v09_json).unwrap();
        assert!(!v09_snap.backends[0].disaggregated_decode);
        assert_eq!(v09_snap.backends[0].adapters_count, 0);
    }

    shutdown.notify_waiters();
    b0.stop();
    b1.stop();
}

#[test]
fn cold_review_regressions_multipart_hardening_heterogeneous_diffusion_and_cohort_rollback() {
    // 1. Multipart RFC 2046 trailing LWSP, mid-binary `--boundary` collision, quoted `;` in
    // Content-Type/Content-Disposition, and earlier malformed `adapters` part staying sticky Err.
    let mut mp = Vec::new();
    // Boundary has `;` inside quotes and trailing horizontal whitespace after `--b;1`.
    let ct = "multipart/form-data; boundary=\"b;1\"";
    mp.extend_from_slice(
        b"--b;1 \t\r\nContent-Disposition: form-data; filename=\"x; name=\\\"adapters\\\"\"; name=\"image\"\r\n\r\n\x89PNG\xff--b;1NOTABOUNDARY\r\n--b;1 \r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n[{\"id\":\"style-a\"}]\r\n--b;1--\r\n",
    );
    let parsed = extract_adapter_request_info("/v1/images/edits", Some(ct), false, &mp)
        .expect("hardened multipart must parse cleanly");
    assert!(parsed.is_multipart);
    assert_eq!(
        parsed.adapters.unwrap(),
        vec![RequestAdapterSpec {
            id: "style-a".to_owned(),
            scale: None,
        }]
    );

    // Earlier invalid `adapters` part must NOT be masked by a later valid `adapters` part.
    let bad_then_good = b"--bg\r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n{bad-json\r\n--bg\r\nContent-Disposition: form-data; name=\"adapters\"\r\n\r\n[{\"id\":\"style-a\"}]\r\n--bg--\r\n";
    let parsed_bad = extract_adapter_request_info(
        "/v1/images/edits",
        Some("multipart/form-data; boundary=bg"),
        false,
        bad_then_good,
    )
    .unwrap();
    assert!(parsed_bad.adapters.is_err());

    // 2. Heterogeneous diffusion fleet: pure-Base replica (`supported == true`, empty descriptors)
    // wins Base requests ahead of an adapter-patched replica; draining sole owner of `style-a`
    // returns `None` (HTTP 503) rather than routing to an uncapable peer for HTTP 400.
    let specs = vec![
        parse_backend_spec("diff-patched=http://192.0.2.1:8000", 0).unwrap(),
        parse_backend_spec("diff-pure-base=http://192.0.2.2:8000", 1).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            aliases: vec![parse_model_alias("flux-short=Flux-Core").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    router.backends()[0].telemetry.update_adapters(
        AdaptersCache::from_json(serde_json::json!({
            "object": "list",
            "data": [{
                "id": "style-a",
                "core_id": "core_a",
                "adapter_name": "style-a",
                "loaded": true,
                "active": true,
                "active_scale": 1.0
            }],
            "active_cohort": [{
                "id": "style-a",
                "core_id": "core_a",
                "adapter_name": "style-a",
                "scale": 1.0
            }]
        }))
        .unwrap(),
    );
    router.backends()[1].telemetry.update_adapters(
        AdaptersCache::from_json(serde_json::json!({
            "object": "list",
            "data": [],
            "active_cohort": []
        }))
        .unwrap(),
    );

    let base_req = AdapterRequestInfo {
        model: None,
        adapters: Ok(Vec::new()),
        is_multipart: false,
    };
    let lease_base = router.acquire_for_adapters(&base_req, 0).unwrap();
    assert_eq!(
        lease_base.backend_idx(),
        1,
        "pure-Base diffusion replica must absorb Base requests instead of thrashing adapter-patched peer"
    );
    assert_eq!(lease_base.reason(), RouteReason::AdapterCohort);
    lease_base.mark_completed();
    drop(lease_base);

    // Drain `diff-patched` (sole owner of `style-a`) -> requesting `style-a` returns None (503)!
    router
        .set_backend_draining("diff-patched", true, false)
        .unwrap();
    let style_a_req = AdapterRequestInfo {
        model: None,
        adapters: Ok(vec![RequestAdapterSpec {
            id: "style-a".to_owned(),
            scale: Some(1.0),
        }]),
        is_multipart: false,
    };
    assert!(
        router.acquire_for_adapters(&style_a_req, 0).is_none(),
        "known adapter whose sole owner is unavailable must fail closed with 503 (None)"
    );

    // Undrain `diff-patched`, verify optimistic cohort rollback on failed request AND stale-scrape guard.
    router
        .set_backend_draining("diff-patched", false, false)
        .unwrap();
    let seq_before = router.backends()[0].cohort_dispatch_seq();
    let mut lease_base_on_patched = router.acquire_for_adapters(&base_req, 1 << 1).unwrap();
    assert_eq!(lease_base_on_patched.backend_idx(), 0);
    assert!(router.backends()[0].effective_active_cohort().is_base());
    // Stale scrape from before dispatch must NOT clear the optimistic cohort.
    router.backends()[0].sync_scraped_cohort(seq_before);
    assert!(router.backends()[0].effective_active_cohort().is_base());
    // Rolling back on upstream HTTP 400 / TCP failure restores scraped `[core_a]` cohort!
    lease_base_on_patched.rollback_optimistic_cohort();
    assert!(
        !router.backends()[0].effective_active_cohort().is_base(),
        "rollback_optimistic_cohort must restore previous cohort on failed upstream dispatch"
    );
    lease_base_on_patched.mark_completed();
    drop(lease_base_on_patched);
}
