use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use iris::config::{IrisFileConfig, ReloadFallbacks, load_admin_token_file};
use iris::metrics::{
    AtomicTelemetry, FlareMetrics, HealthState, aggregate_json_metrics,
    aggregate_prometheus_metrics, parse_flare_metrics,
};
use iris::prefix::{
    BLOCK_BYTES, PrefixIndex, extract_request_prefix, extract_request_prefix_from_value,
};
use iris::proxy::{
    HEADER_REQUEST_ID, ProxyConfig, ProxyState, constant_time_eq, validate_admin_bind,
};
use iris::router::{
    BackendReloadSpec, BackendSpec, RouteReason, Router, RouterConfig, RouterReload, RoutingPolicy,
    parse_backend_spec, parse_model_alias, prepare_alias_request, rewrite_alias_request,
};

fn two_specs() -> Vec<BackendSpec> {
    vec![
        parse_backend_spec("pair-a=http://127.0.0.1:9001", 0).unwrap(),
        parse_backend_spec("pair-b=http://127.0.0.1:9002", 1).unwrap(),
    ]
}

// ---------------------------------------------------------------------------
// Prefix extraction & bounded LRU tests
// ---------------------------------------------------------------------------

#[test]
fn prefix_chat_multiturn_chaining_and_short_anchors() {
    // Long multi-turn (> 256B blocks)
    let sys = "S".repeat(600);
    let turn1 = serde_json::json!({
        "model": "test-model",
        "messages": [
            {"role": "system", "content": sys},
            {"role": "user", "content": "Turn one prompt with enough text to span a block."}
        ]
    });
    let turn2 = serde_json::json!({
        "model": "test-model",
        "messages": [
            {"role": "system", "content": sys},
            {"role": "user", "content": "Turn one prompt with enough text to span a block."},
            {"role": "assistant", "content": "Turn one assistant response."},
            {"role": "user", "content": "Turn two follow-up question."}
        ]
    });

    let a1 = extract_request_prefix(&serde_json::to_vec(&turn1).unwrap());
    let a2 = extract_request_prefix(&serde_json::to_vec(&turn2).unwrap());
    assert!(a1.blocks.len() >= 2);
    assert!(a2.blocks.len() >= a1.blocks.len());
    assert_eq!(a1.blocks[0], a2.blocks[0]);
    assert_eq!(a1.blocks[1], a2.blocks[1]);

    let idx = PrefixIndex::new(1024);
    idx.record(&a1, 0);
    let matches = idx.match_backends(&a2, 2);
    assert!(matches[0].matched_blocks >= 2);
    assert_eq!(matches[1].matched_blocks, 0);
    assert!(matches[0].estimated_uncached_tokens < matches[1].estimated_uncached_tokens);

    // Short multi-turn (< 256B total) sticks via message-boundary anchor.
    let short1 = serde_json::json!({
        "model": "test-model",
        "messages": [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "Code is 42."}
        ]
    });
    let short2 = serde_json::json!({
        "model": "test-model",
        "messages": [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "Code is 42."},
            {"role": "assistant", "content": "Noted."},
            {"role": "user", "content": "Repeat code?"}
        ]
    });
    let s1 = extract_request_prefix(&serde_json::to_vec(&short1).unwrap());
    let s2 = extract_request_prefix(&serde_json::to_vec(&short2).unwrap());
    assert!(s1.total_bytes < BLOCK_BYTES);
    idx.record(&s1, 1);
    let sm = idx.match_backends(&s2, 2);
    assert_eq!(sm[0].matched_blocks, 0);
    assert!(sm[1].matched_blocks >= 1);
}

#[test]
fn prefix_tools_reasoning_and_image_base64_compact_hashing() {
    let base64_img_a = format!("data:image/png;base64,{}", "A".repeat(256 * 1024));
    let base64_img_b = format!("data:image/png;base64,{}", "B".repeat(256 * 1024));

    let body_a = serde_json::json!({
        "model": "vision-model",
        "reasoning_effort": "high",
        "tools": [{"type": "function", "function": {"name": "search", "parameters": {"b": 2, "a": 1}}}],
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "Describe this image in detail."},
                {"type": "image_url", "image_url": {"url": base64_img_a}}
            ]
        }]
    });
    // Same semantics, reordered keys inside `tools` parameters!
    let body_a_reordered = serde_json::json!({
        "model": "vision-model",
        "reasoning": {"effort": "high"},
        "tools": [{"function": {"parameters": {"a": 1, "b": 2}, "name": "search"}, "type": "function"}],
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "Describe this image in detail."},
                {"type": "image_url", "image_url": {"url": base64_img_a}}
            ]
        }]
    });
    let body_b = serde_json::json!({
        "model": "vision-model",
        "reasoning_effort": "high",
        "tools": [{"type": "function", "function": {"name": "search", "parameters": {"a": 1, "b": 2}}}],
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "Describe this image in detail."},
                {"type": "image_url", "image_url": {"url": base64_img_b}}
            ]
        }]
    });

    let pa = extract_request_prefix(&serde_json::to_vec(&body_a).unwrap());
    let pa2 = extract_request_prefix(&serde_json::to_vec(&body_a_reordered).unwrap());
    let pb = extract_request_prefix(&serde_json::to_vec(&body_b).unwrap());

    // Canonical buffer stays tiny (< 256 bytes) — never copied the 256 KiB base64 payload!
    assert!(
        pa.total_bytes < 256,
        "canonical size was {}",
        pa.total_bytes
    );
    assert!(pa.estimated_tokens >= 256);
    assert_eq!(pa.anchors, pa2.anchors);
    assert_ne!(pa.anchors, pb.anchors);
}

#[test]
fn prefix_completions_and_responses_endpoints() {
    let comp = serde_json::json!({
        "model": "m1",
        "prompt": "X".repeat(600)
    });
    let pc = extract_request_prefix(&serde_json::to_vec(&comp).unwrap());
    assert_eq!(pc.model.as_deref(), Some("m1"));
    assert_eq!(pc.blocks.len(), 2);

    let resp = serde_json::json!({
        "model": "m2",
        "instructions": "You are a Rust compiler expert.",
        "input": [
            {"role": "user", "content": [{"type": "input_text", "text": "Y".repeat(520)}]}
        ]
    });
    let pr = extract_request_prefix(&serde_json::to_vec(&resp).unwrap());
    assert_eq!(pr.model.as_deref(), Some("m2"));
    assert!(pr.blocks.len() >= 2);
}

#[test]
fn prefix_lru_deterministic_eviction() {
    let idx = PrefixIndex::new(3);
    let make = |ch: char| {
        let body = serde_json::json!({
            "model": "m",
            "prompt": ch.to_string().repeat(BLOCK_BYTES)
        });
        extract_request_prefix(&serde_json::to_vec(&body).unwrap())
    };
    let a = make('A');
    let b = make('B');
    let c = make('C');
    let d = make('D');

    idx.record(&a, 0);
    idx.record(&b, 0);
    idx.record(&c, 0);
    assert_eq!(idx.len(), 3);

    // Promote `a` so `b` becomes least recently used.
    idx.record(&a, 0);
    // Insert `d` -> must evict `b`, keeping `a`, `c`, `d`.
    idx.record(&d, 1);
    assert_eq!(idx.len(), 3);

    assert_eq!(idx.match_backends(&a, 2)[0].matched_blocks, 1);
    assert_eq!(idx.match_backends(&b, 2)[0].matched_blocks, 0);
    assert_eq!(idx.match_backends(&c, 2)[0].matched_blocks, 1);
    assert_eq!(idx.match_backends(&d, 2)[1].matched_blocks, 1);
}

// ---------------------------------------------------------------------------
// Zero-regex Flare 0.8.0 Prometheus parser tests
// ---------------------------------------------------------------------------

#[test]
fn parse_real_flare_080_metrics_fixture() {
    let fixture = r#"
# HELP flare_active_requests Active decoding/prefilling requests.
# TYPE flare_active_requests gauge
flare_http_requests_total{api="chat"} 171
flare_generated_tokens_total 59409
flare_cache_lookups_total 171
flare_cache_hits_total 100
flare_cache_reused_tokens_total 5268397
flare_preemptions_total 3
flare_active_requests 4
flare_free_request_slots 28
flare_pending_requests 1
flare_swapped_requests 2
flare_parked_requests 1
flare_total_kv_tokens 1630208
flare_free_kv_tokens 367744
flare_cached_kv_tokens 402304
flare_reserved_kv_pages 64
flare_kv_cache_usage_ratio 0.425
flare_http_inflight_requests 5
flare_http_request_capacity 160
flare_generated_tokens_last_minute 12345 1700000000000
flare_sleeping 0
flare_host_cache_inbound_waiting 5
flare_host_cache_pool_refusal_drops_total{reason="pool_full"} 3
flare_host_cache_pool_refusal_drops_total{reason="bandwidth_cap"} 4
flare_ignored_metric{label="a } b"} NaN
"#;

    let m = parse_flare_metrics(fixture);
    assert!(m.scraped);
    assert_eq!(m.active_requests, 4);
    assert_eq!(m.pending_requests, 1);
    assert_eq!(m.parked_requests, 1);
    assert_eq!(m.swapped_requests, 2);
    assert_eq!(m.free_request_slots, 28);
    assert_eq!(m.http_inflight_requests, 5);
    assert_eq!(m.http_request_capacity, 160);
    assert!((m.kv_cache_usage_ratio - 0.425).abs() < 1e-9);
    assert_eq!(m.free_kv_tokens, 367744);
    assert_eq!(m.total_kv_tokens, 1630208);
    assert_eq!(m.cached_kv_tokens, 402304);
    assert_eq!(m.reserved_kv_pages, 64);
    assert!(!m.sleeping);
    assert_eq!(m.preemptions_total, 3);
    assert_eq!(m.generated_tokens_last_minute, 12345);
    assert_eq!(m.cache_hits_total, 100);
    assert_eq!(m.cache_lookups_total, 171);
    assert_eq!(m.cache_reused_tokens_total, 5268397);
    assert_eq!(m.host_cache_inbound_waiting, 5);
    assert_eq!(m.host_cache_pool_refusal_drops_total, 7);

    let tel = AtomicTelemetry::new();
    assert!(!tel.update_flare_metrics(&m)); // Healthy -> Healthy
    assert_eq!(tel.health(), HealthState::Healthy);
    assert_eq!(tel.snapshot().recent_host_cache_refusals, 7);
    assert_eq!(tel.snapshot().flare.host_cache_inbound_waiting, 5);

    // Subsequent scrape with identical cumulative refusal counter yields 0 delta.
    assert!(!tel.update_flare_metrics(&m));
    assert_eq!(tel.snapshot().recent_host_cache_refusals, 0);

    let mut sleeping_m = m.clone();
    sleeping_m.sleeping = true;
    assert!(tel.update_flare_metrics(&sleeping_m)); // Healthy -> Sleeping
    assert_eq!(tel.health(), HealthState::Sleeping);

    // Consecutive poll failure threshold
    assert!(!tel.record_poll_failure(3));
    assert!(!tel.record_poll_failure(3));
    assert!(tel.record_poll_failure(3));
    assert_eq!(tel.health(), HealthState::Unhealthy);

    // Generic fallback recovery
    assert!(tel.mark_generic_healthy());
    assert_eq!(tel.health(), HealthState::Healthy);
    assert!(!tel.snapshot().flare.scraped);
}

// ---------------------------------------------------------------------------
// Scheduler tests + Selene intake-pressure awareness + RAII drop guard
// ---------------------------------------------------------------------------

#[test]
fn scheduler_multiturn_prefix_stickiness() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let sys = "You are a specialized code reviewer. ".repeat(20);
    let t1 = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": sys}, {"role": "user", "content": "Hello"}]
        }))
        .unwrap(),
    );

    let lease1 = router.acquire(Some(t1), 0).unwrap();
    let home_idx = lease1.backend_idx();
    lease1.mark_first_byte();
    lease1.mark_completed();
    drop(lease1);

    let t2 = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": sys},
                {"role": "user", "content": "Hello"},
                {"role": "assistant", "content": "Hi there!"},
                {"role": "user", "content": "Follow-up turn"}
            ]
        }))
        .unwrap(),
    );
    let lease2 = router.acquire(Some(t2), 0).unwrap();
    assert_eq!(lease2.backend_idx(), home_idx);
    assert_eq!(lease2.reason(), RouteReason::PrefixHit);
    lease2.mark_completed();
}

#[test]
fn scheduler_soft_pd_steers_short_away_from_64k_prefill_and_returns_after_ttft() {
    let cfg = RouterConfig {
        policy: RoutingPolicy::SoftPd,
        shared_selene: false,
        prefill_busy_threshold: 4096,
        ..Default::default()
    };
    let router = Router::new(two_specs(), cfg).unwrap();

    // Warm a short session prefix onto backend 0 first.
    let sys = "Shared warm system prompt. ".repeat(30);
    let warm_t1 = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": sys}, {"role": "user", "content": "Init"}]
        }))
        .unwrap(),
    );
    let l0 = router.acquire(Some(warm_t1), 0).unwrap();
    assert_eq!(l0.backend_idx(), 0);
    l0.mark_first_byte();
    l0.mark_completed();
    drop(l0);

    // Dispatch a huge 64K-token prompt (~256 KiB) onto backend 0 (it hasn't hit TTFT yet!).
    let huge_prompt = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "Z".repeat(262_144)
        }))
        .unwrap(),
    );
    assert!(huge_prompt.estimated_tokens >= 65_000);
    // Exclude backend 1 so huge prompt lands on backend 0 (our sticky backend).
    let huge_lease = router.acquire(Some(huge_prompt), 1u64 << 1).unwrap();
    assert_eq!(huge_lease.backend_idx(), 0);
    assert!(router.backends()[0].inflight_prefill_tokens() >= 65_000);

    // Now a short interactive follow-up for the warm session arrives while backend 0 is mid-64K-prefill!
    let short_followup = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": sys},
                {"role": "user", "content": "Init"},
                {"role": "assistant", "content": "Ready."},
                {"role": "user", "content": "Quick question!"}
            ]
        }))
        .unwrap(),
    );
    let steered = router.acquire(Some(short_followup.clone()), 0).unwrap();
    assert_eq!(
        steered.backend_idx(),
        1,
        "Short request must steer off prefilling backend 0 onto idle backend 1"
    );
    assert_eq!(steered.reason(), RouteReason::SoftPd);
    steered.mark_completed();
    drop(steered);

    // Backend 0 produces its first SSE token (TTFT!) -> releases inflight_prefill_tokens!
    huge_lease.mark_first_byte();
    assert_eq!(router.backends()[0].inflight_prefill_tokens(), 0);

    // Now another follow-up arrives: backend 0 is no longer prefilling, so it returns to sticky backend 0!
    let returned = router.acquire(Some(short_followup), 0).unwrap();
    assert_eq!(returned.backend_idx(), 0);
    assert_eq!(returned.reason(), RouteReason::PrefixHit);
    returned.mark_completed();
    huge_lease.mark_completed();
}

#[test]
fn scheduler_sleeping_backend_avoidance_and_fallback() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    router.backends()[0]
        .telemetry
        .set_health(HealthState::Sleeping);
    router.backends()[1]
        .telemetry
        .set_health(HealthState::Healthy);

    // Always picks awake backend 1.
    for _ in 0..4 {
        let lease = router.acquire(None, 0).unwrap();
        assert_eq!(lease.backend_idx(), 1);
        assert_eq!(lease.reason(), RouteReason::LeastLoaded);
        lease.mark_completed();
    }

    // If ALL backends are sleeping, falls back cleanly instead of returning 503.
    router.backends()[1]
        .telemetry
        .set_health(HealthState::Sleeping);
    let lease = router.acquire(None, 0).unwrap();
    assert_eq!(lease.reason(), RouteReason::Fallback);
    lease.mark_completed();

    // Unhealthy backends are strictly excluded.
    router.backends()[0]
        .telemetry
        .set_health(HealthState::Unhealthy);
    router.backends()[1]
        .telemetry
        .set_health(HealthState::Unhealthy);
    assert!(router.acquire(None, 0).is_none());
}

#[test]
fn scheduler_avoids_kv_queue_slot_and_preemption_pressure() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();

    let clean = FlareMetrics {
        scraped: true,
        free_request_slots: 32,
        kv_cache_usage_ratio: 0.10,
        ..Default::default()
    };

    // Case 1: High KV + pending queue on backend 0 -> picks backend 1.
    let pressured = FlareMetrics {
        scraped: true,
        active_requests: 1,
        pending_requests: 3,
        free_request_slots: 31,
        kv_cache_usage_ratio: 0.92,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics(&pressured);
    router.backends()[1].telemetry.update_flare_metrics(&clean);
    let l1 = router.acquire(None, 0).unwrap();
    assert_eq!(l1.backend_idx(), 1);
    l1.mark_completed();
    drop(l1);

    // Case 2: Slot saturation (`free_request_slots == 0`) on backend 1 -> picks backend 0.
    let saturated = FlareMetrics {
        scraped: true,
        active_requests: 32,
        free_request_slots: 0,
        kv_cache_usage_ratio: 0.50,
        ..Default::default()
    };
    router.backends()[0].telemetry.update_flare_metrics(&clean);
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&saturated);
    let l2 = router.acquire(None, 0).unwrap();
    assert_eq!(l2.backend_idx(), 0);
    l2.mark_completed();
    drop(l2);

    // Case 3: Preemption pressure on backend 0 -> picks backend 1.
    let preempting = FlareMetrics {
        scraped: true,
        free_request_slots: 32,
        kv_cache_usage_ratio: 0.10,
        preemptions_total: 4,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics(&preempting);
    router.backends()[1].telemetry.update_flare_metrics(&clean);
    let l3 = router.acquire(None, 0).unwrap();
    assert_eq!(l3.backend_idx(), 1);
    l3.mark_completed();
}

#[test]
fn scheduler_avoids_selene_intake_backpressure() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();

    let clean = FlareMetrics {
        scraped: true,
        free_request_slots: 32,
        kv_cache_usage_ratio: 0.10,
        ..Default::default()
    };

    // Case 1: Backend 0 has Selene host-cache inbound waiting -> routes to freer backend 1.
    let waiting_b0 = FlareMetrics {
        host_cache_inbound_waiting: 4,
        ..clean.clone()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics(&waiting_b0);
    router.backends()[1].telemetry.update_flare_metrics(&clean);
    for _ in 0..3 {
        let l = router.acquire(None, 0).unwrap();
        assert_eq!(
            l.backend_idx(),
            1,
            "backend with Selene inbound_waiting must yield to freer peer"
        );
        l.mark_completed();
    }

    // Case 2: Backend 1 suffers recent Selene pool refusal drops -> routes to freer backend 0.
    let refusing_b1 = FlareMetrics {
        host_cache_pool_refusal_drops_total: 6,
        ..clean.clone()
    };
    router.backends()[0].telemetry.update_flare_metrics(&clean);
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&refusing_b1);
    assert_eq!(
        router.backends()[1]
            .telemetry
            .snapshot()
            .recent_host_cache_refusals,
        6
    );
    for _ in 0..3 {
        let l = router.acquire(None, 0).unwrap();
        assert_eq!(
            l.backend_idx(),
            0,
            "backend with recent Selene pool refusal drops must yield to freer peer"
        );
        l.mark_completed();
    }

    // Case 3: Refusal counter plateaus on next scrape -> delta drops to 0, penalty clears.
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&refusing_b1);
    assert_eq!(
        router.backends()[1]
            .telemetry
            .snapshot()
            .recent_host_cache_refusals,
        0
    );
    // Give backend 0 slight active load so backend 1 is clearly preferred again.
    let busy_b0 = FlareMetrics {
        active_requests: 1,
        ..clean
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics(&busy_b0);
    let recovered = router.acquire(None, 0).unwrap();
    assert_eq!(recovered.backend_idx(), 1);
    recovered.mark_completed();
}

// ---------------------------------------------------------------------------
// Model alias parsing & request rewriting tests
// ---------------------------------------------------------------------------

#[test]
fn model_alias_parsing_valid_and_invalid_inputs() {
    // Plain alias without parameters.
    let plain = parse_model_alias("fast=DeepSeek-V4.1-Flash").unwrap();
    assert_eq!(plain.alias, "fast");
    assert_eq!(plain.target_model, "DeepSeek-V4.1-Flash");
    assert!(plain.core_parameters.is_empty());

    // Alias with bool, int, negative float, positive float, and string parameters.
    let rich = parse_model_alias(
        "warmind=DeepSeek-V4.1-Flash?steering_scale=1.0,enable_thinking=true,draft=false,top_k=40,bias=-0.25,mode=balanced,nonfinite=NaN",
    )
    .unwrap();
    assert_eq!(rich.alias, "warmind");
    assert_eq!(rich.target_model, "DeepSeek-V4.1-Flash");
    assert_eq!(
        rich.core_parameters["steering_scale"],
        serde_json::json!(1.0)
    );
    assert_eq!(
        rich.core_parameters["enable_thinking"],
        serde_json::json!(true)
    );
    assert_eq!(rich.core_parameters["draft"], serde_json::json!(false));
    assert_eq!(rich.core_parameters["top_k"], serde_json::json!(40));
    assert_eq!(rich.core_parameters["bias"], serde_json::json!(-0.25));
    assert_eq!(rich.core_parameters["mode"], serde_json::json!("balanced"));
    assert_eq!(rich.core_parameters["nonfinite"], serde_json::json!("NaN"));

    // Invalid inputs cleanly rejected.
    for bad in [
        "",
        "no-equals",
        "=Target",
        "alias=",
        "alias=?k=1",
        "alias=Target?",
        "alias=Target?k=",
        "alias=Target?=1",
        "alias=Target?noequals",
        "alias=Target?k=1,",
        "alias?k=1",
    ] {
        assert!(
            parse_model_alias(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }

    // Duplicate alias names rejected by Router::new.
    let dup_cfg = RouterConfig {
        aliases: vec![
            parse_model_alias("short=Model-A").unwrap(),
            parse_model_alias("short=Model-B").unwrap(),
        ],
        ..Default::default()
    };
    assert!(Router::new(two_specs(), dup_cfg).is_err());
}

#[test]
fn model_alias_rewrite_injects_defaults_preserves_overrides_and_passes_through() {
    let aliases = vec![
        parse_model_alias("warmind=DeepSeek-V4.1-Flash?steering_scale=1.0,top_k=40,strict=true")
            .unwrap(),
        parse_model_alias("plain=Plain-Target").unwrap(),
    ];

    // Fast path when aliases empty or body empty.
    assert!(rewrite_alias_request(b"{\"model\":\"warmind\"}", &[]).is_none());
    assert!(rewrite_alias_request(b"", &aliases).is_none());

    // Non-matching model passes through unchanged (returns None).
    let other_body = serde_json::to_vec(&serde_json::json!({
        "model": "Unrelated-Model",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    assert!(rewrite_alias_request(&other_body, &aliases).is_none());

    // Plain alias rewrites model without creating an empty core_parameters object.
    let plain_body = serde_json::to_vec(&serde_json::json!({
        "model": "plain",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let plain_rewritten = rewrite_alias_request(&plain_body, &aliases).unwrap();
    let plain_val: serde_json::Value = serde_json::from_slice(&plain_rewritten).unwrap();
    assert_eq!(plain_val["model"], "Plain-Target");
    assert!(plain_val.get("core_parameters").is_none());

    // Alias with defaults injects core_parameters when absent.
    let inject_body = serde_json::to_vec(&serde_json::json!({
        "model": "warmind",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let injected = rewrite_alias_request(&inject_body, &aliases).unwrap();
    let injected_val: serde_json::Value = serde_json::from_slice(&injected).unwrap();
    assert_eq!(injected_val["model"], "DeepSeek-V4.1-Flash");
    assert_eq!(injected_val["core_parameters"]["steering_scale"], 1.0);
    assert_eq!(injected_val["core_parameters"]["top_k"], 40);
    assert_eq!(injected_val["core_parameters"]["strict"], true);

    // Caller-supplied core_parameters values always win; missing keys are filled in.
    let override_body = serde_json::to_vec(&serde_json::json!({
        "model": "warmind",
        "core_parameters": {
            "steering_scale": 0.25,
            "custom": "keep"
        },
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let overridden = rewrite_alias_request(&override_body, &aliases).unwrap();
    let overridden_val: serde_json::Value = serde_json::from_slice(&overridden).unwrap();
    assert_eq!(overridden_val["model"], "DeepSeek-V4.1-Flash");
    assert_eq!(overridden_val["core_parameters"]["steering_scale"], 0.25);
    assert_eq!(overridden_val["core_parameters"]["custom"], "keep");
    assert_eq!(overridden_val["core_parameters"]["top_k"], 40);
    assert_eq!(overridden_val["core_parameters"]["strict"], true);
}

#[test]
fn scheduler_exact_50_50_split_on_cold_concurrent_bursts() {
    for burst in [16usize, 32, 64] {
        let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
        let mut leases = Vec::with_capacity(burst);
        let mut counts = [0usize; 2];

        for i in 0..burst {
            let analysis = extract_request_prefix(
                &serde_json::to_vec(&serde_json::json!({
                    "model": "m",
                    "prompt": format!("Unique cold prompt #{i} with fresh context")
                }))
                .unwrap(),
            );
            let lease = router.acquire(Some(analysis), 0).unwrap();
            counts[lease.backend_idx()] += 1;
            leases.push(lease);
        }

        assert_eq!(counts[0], burst / 2, "burst={burst} left imbalance");
        assert_eq!(counts[1], burst / 2, "burst={burst} right imbalance");

        for l in leases {
            l.mark_completed();
        }
        assert_eq!(router.backends()[0].inflight_requests(), 0);
        assert_eq!(router.backends()[1].inflight_requests(), 0);
        assert_eq!(router.backends()[0].inflight_prefill_tokens(), 0);
        assert_eq!(router.backends()[1].inflight_prefill_tokens(), 0);
    }
}

#[test]
fn scheduler_shared_selene_spillover_vs_local_stickiness() {
    let sys = "Shared Selene prefix block ".repeat(40);
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [{"role": "system", "content": sys}, {"role": "user", "content": "Go"}]
        }))
        .unwrap(),
    );

    // Without --shared-selene: sticky backend 0 holds a busy request, second concurrent
    // request with same prefix still sticks to backend 0 to preserve local VRAM KV.
    let local_router = Router::new(
        two_specs(),
        RouterConfig {
            shared_selene: false,
            ..Default::default()
        },
    )
    .unwrap();
    let warm = local_router.acquire(Some(req.clone()), 0).unwrap();
    warm.mark_first_byte();
    assert_eq!(warm.backend_idx(), 0);
    let concurrent_local = local_router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(concurrent_local.backend_idx(), 0);
    concurrent_local.mark_completed();
    warm.mark_completed();
    drop(concurrent_local);
    drop(warm);

    // With --shared-selene: idle sequential follow-up sticks to backend 0,
    // while concurrent busy request spills cleanly onto idle backend 1!
    let selene_router = Router::new(
        two_specs(),
        RouterConfig {
            shared_selene: true,
            ..Default::default()
        },
    )
    .unwrap();
    let warm_s = selene_router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(warm_s.backend_idx(), 0);
    warm_s.mark_first_byte();

    // While backend 0 is busy (inflight=1 vs 0), second concurrent request spills to backend 1!
    let spilled = selene_router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(spilled.backend_idx(), 1);
    spilled.mark_completed();
    drop(spilled);

    // Once backend 0 finishes (idle 0 vs 0), sequential follow-up sticks back to backend 0!
    warm_s.mark_completed();
    drop(warm_s);
    let sticky_idle = selene_router.acquire(Some(req), 0).unwrap();
    assert_eq!(sticky_idle.backend_idx(), 0);
    assert_eq!(sticky_idle.reason(), RouteReason::PrefixHit);
    sticky_idle.mark_completed();
}

fn large_128k_shared_prefix_req() -> iris::prefix::PrefixAnalysis {
    // 512 KiB (~131K estimated tokens, >= 2000 canonical 256B blocks -> matched_blocks >= 256,
    // raw_credit == 30 + 50 + 256 * 0.25 = 144.0).
    let sys = "Large shared 128K system context block. ".repeat(13_108);
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": sys},
                {"role": "user", "content": "Answer concisely."}
            ]
        }))
        .unwrap(),
    );
    assert!(
        req.blocks.len() >= 256,
        "expected >= 256 blocks for 144.0 raw_credit, got {}",
        req.blocks.len()
    );
    assert!(
        req.estimated_tokens >= 128_000,
        "expected >= 128K estimated tokens, got {}",
        req.estimated_tokens
    );
    req
}

#[test]
fn scheduler_max_prefix_imbalance_large_128k_prefix_splits_50_50() {
    let req = large_128k_shared_prefix_req();

    let configs = [
        RouterConfig {
            shared_selene: false,
            max_prefix_imbalance: Some(1),
            ..Default::default()
        },
        RouterConfig {
            shared_selene: true,
            max_prefix_imbalance: None,
            ..Default::default()
        },
    ];

    for cfg in configs {
        assert_eq!(cfg.effective_max_prefix_imbalance(), 1);
        let router = Router::new(two_specs(), cfg).unwrap();
        assert_eq!(router.status_json()["max_prefix_imbalance"], 1);

        // Warm backend 0 with the 128K prefix.
        let warm = router.acquire(Some(req.clone()), 0).unwrap();
        assert_eq!(warm.backend_idx(), 0);
        warm.mark_first_byte();
        warm.mark_completed();
        drop(warm);

        // Verify backend 0 has >= 256 matched blocks and backend 1 is still cold.
        let m = router.prefix_index().match_backends(&req, 2);
        assert!(m[0].matched_blocks >= 256);
        assert_eq!(m[1].matched_blocks, 0);

        // Sequential C=1 stays 100% sticky on backend 0 with PrefixHit.
        for _ in 0..4 {
            let seq = router.acquire(Some(req.clone()), 0).unwrap();
            assert_eq!(seq.backend_idx(), 0);
            assert_eq!(seq.reason(), RouteReason::PrefixHit);
            seq.mark_first_byte();
            seq.mark_completed();
            drop(seq);
        }

        // Concurrent bursts C=2, 4, 8, 16 split exact 50/50 even before mark_first_byte()
        // commits the prefix to backend 1!
        for burst in [2usize, 4, 8, 16] {
            let mut leases = Vec::with_capacity(burst);
            let mut counts = [0usize; 2];
            for _ in 0..burst {
                let lease = router.acquire(Some(req.clone()), 0).unwrap();
                counts[lease.backend_idx()] += 1;
                leases.push(lease);
            }
            assert_eq!(
                counts,
                [burst / 2, burst / 2],
                "burst={burst} should split exact 50/50"
            );
            for l in leases {
                l.mark_completed();
            }
            assert_eq!(router.backends()[0].inflight_requests(), 0);
            assert_eq!(router.backends()[1].inflight_requests(), 0);
            assert_eq!(router.backends()[0].inflight_prefill_tokens(), 0);
            assert_eq!(router.backends()[1].inflight_prefill_tokens(), 0);
        }
    }
}

#[test]
fn scheduler_max_prefix_imbalance_default_local_bounds_lead_and_splits_warmed() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: None,
        ..Default::default()
    };
    assert_eq!(cfg.effective_max_prefix_imbalance(), 2);

    let router = Router::new(two_specs(), cfg).unwrap();
    assert_eq!(router.status_json()["max_prefix_imbalance"], 2);

    // Warm backend 0.
    let warm = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(warm.backend_idx(), 0);
    warm.mark_first_byte();
    warm.mark_completed();
    drop(warm);

    // C=2 sticks on backend 0 (1 vs 0 -> 2 vs 0), C=3 spills to backend 1 (2 vs 1).
    let l1 = router.acquire(Some(req.clone()), 0).unwrap();
    let l2 = router.acquire(Some(req.clone()), 0).unwrap();
    let l3 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l1.backend_idx(), 0);
    assert_eq!(l2.backend_idx(), 0);
    assert_eq!(l3.backend_idx(), 1);
    l1.mark_completed();
    l2.mark_completed();
    l3.mark_completed();
    drop(l1);
    drop(l2);
    drop(l3);

    // Cold C=16 (before backend 1 commits prefix): bounded lead <= 2 -> 9+7 (never 15+1!).
    {
        let mut leases = Vec::with_capacity(16);
        let mut counts = [0usize; 2];
        for _ in 0..16 {
            let lease = router.acquire(Some(req.clone()), 0).unwrap();
            counts[lease.backend_idx()] += 1;
            leases.push(lease);
        }
        assert_eq!(
            counts,
            [9, 7],
            "cold C=16 with max_imbalance=2 must cap lead at <=2"
        );
        for l in leases {
            l.mark_completed();
        }
    }

    // Once spilled request 3 warms backend 1 via mark_first_byte(), C=16 splits exact 8+8!
    {
        let mut leases = Vec::with_capacity(16);
        let mut counts = [0usize; 2];
        for i in 0..16 {
            let lease = router.acquire(Some(req.clone()), 0).unwrap();
            counts[lease.backend_idx()] += 1;
            if i == 2 {
                assert_eq!(lease.backend_idx(), 1);
                lease.mark_first_byte();
            }
            leases.push(lease);
        }
        assert_eq!(counts, [8, 8], "warmed C=16 must split exact 8+8");
        for l in leases {
            l.mark_completed();
        }
    }
}

#[test]
fn scheduler_max_prefix_imbalance_zero_preserves_unlimited_stickiness() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: Some(0),
        ..Default::default()
    };
    assert_eq!(cfg.effective_max_prefix_imbalance(), 0);

    let router = Router::new(two_specs(), cfg).unwrap();
    assert_eq!(router.status_json()["max_prefix_imbalance"], 0);

    // Warm backend 0.
    let warm = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(warm.backend_idx(), 0);
    warm.mark_first_byte();
    warm.mark_completed();
    drop(warm);

    // With max_prefix_imbalance=0, raw_credit=144.0 beats load_cost=10*active for active=0..=14
    // (15 requests pile onto backend 0 before 16th spills at 150.0 > 144.0).
    let mut leases = Vec::with_capacity(16);
    let mut counts = [0usize; 2];
    for _ in 0..16 {
        let lease = router.acquire(Some(req.clone()), 0).unwrap();
        counts[lease.backend_idx()] += 1;
        leases.push(lease);
    }
    assert_eq!(counts, [15, 1]);
    for l in leases {
        l.mark_completed();
    }
}

#[test]
fn raii_lease_drop_without_ttft_never_leaks_counters() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let analysis = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "A".repeat(4096)
        }))
        .unwrap(),
    );
    {
        let lease = router.acquire(Some(analysis), 0).unwrap();
        assert_eq!(router.backends()[0].inflight_requests(), 1);
        assert!(router.backends()[0].inflight_prefill_tokens() >= 1024);
        // Simulate abrupt disconnect / panic without calling mark_first_byte or mark_completed!
        drop(lease);
    }
    assert_eq!(router.backends()[0].inflight_requests(), 0);
    assert_eq!(router.backends()[0].inflight_prefill_tokens(), 0);
    assert_eq!(
        router.backends()[0]
            .aborts_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[test]
fn scheduler_stale_scrape_phantom_active_does_not_evict_c1_prefix_hit() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: Some(1),
        ..Default::default()
    };
    let router = Router::new(two_specs(), cfg).unwrap();

    // Req 1 warms backend 0.
    let lease1 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(lease1.backend_idx(), 0);
    lease1.mark_first_byte();

    // Simulate 500 ms background scrape while Req 1 is still active on backend 0.
    let comp_before = router.backends()[0].telemetry.completions_total();
    assert_eq!(comp_before, 0);
    let active_1 = FlareMetrics {
        scraped: true,
        active_requests: 1,
        free_request_slots: 31,
        http_inflight_requests: 1,
        http_request_capacity: 160,
        ..Default::default()
    };
    let idle_0 = FlareMetrics {
        scraped: true,
        active_requests: 0,
        free_request_slots: 32,
        http_inflight_requests: 0,
        http_request_capacity: 160,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_baseline(&active_1, comp_before);
    router.backends()[1]
        .telemetry
        .update_flare_metrics_with_baseline(&idle_0, 0);

    // Req 1 finishes and drops -> inflight=0, completions_total=1, scrape still stale (active=1).
    lease1.mark_completed();
    drop(lease1);
    assert_eq!(router.backends()[0].inflight_requests(), 0);
    assert_eq!(router.backends()[0].telemetry.completions_total(), 1);
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .flare
            .active_requests,
        1
    );

    // Req 2 arrives immediately before any new scrape -> MUST stay on warm backend 0!
    let lease2 = router.acquire(Some(req), 0).unwrap();
    assert_eq!(
        lease2.backend_idx(),
        0,
        "stale active_requests=1 must not evict C=1 prefix hit onto cold backend 1"
    );
    assert_eq!(lease2.reason(), RouteReason::PrefixHit);
    lease2.mark_completed();
}

#[test]
fn scheduler_inflight_scrape_race_after_completion_stays_sticky() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: Some(1),
        ..Default::default()
    };
    let router = Router::new(two_specs(), cfg).unwrap();

    // Start Req 1 on backend 0 and commit prefix.
    let lease1 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(lease1.backend_idx(), 0);
    lease1.mark_first_byte();

    // Background scrape begins BEFORE Req 1 finishes, capturing comp_before = 0.
    let comp_before = router.backends()[0].telemetry.completions_total();
    assert_eq!(comp_before, 0);

    // Req 1 completes BEFORE the scrape response arrives -> completions_total becomes 1.
    lease1.mark_completed();
    drop(lease1);
    assert_eq!(router.backends()[0].telemetry.completions_total(), 1);

    // Delayed scrape response (which saw active_requests=1) now lands with comp_before=0.
    let active_1 = FlareMetrics {
        scraped: true,
        active_requests: 1,
        free_request_slots: 31,
        http_inflight_requests: 1,
        http_request_capacity: 160,
        ..Default::default()
    };
    let idle_0 = FlareMetrics {
        scraped: true,
        active_requests: 0,
        free_request_slots: 32,
        http_inflight_requests: 0,
        http_request_capacity: 160,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_baseline(&active_1, comp_before);
    router.backends()[1]
        .telemetry
        .update_flare_metrics_with_baseline(&idle_0, 0);

    // Req 2 arrives immediately -> MUST still stick on warm backend 0!
    let lease2 = router.acquire(Some(req), 0).unwrap();
    assert_eq!(
        lease2.backend_idx(),
        0,
        "delayed in-flight scrape landing after completion must not evict warm backend 0"
    );
    assert_eq!(lease2.reason(), RouteReason::PrefixHit);
    lease2.mark_completed();
}

#[test]
fn scheduler_external_non_router_active_traffic_still_detected() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: Some(1),
        ..Default::default()
    };
    let router = Router::new(two_specs(), cfg).unwrap();

    // Warm backend 0 first, then complete.
    let warm = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(warm.backend_idx(), 0);
    warm.mark_first_byte();
    warm.mark_completed();
    drop(warm);

    // Fresh scrape after completion observes external non-router active_requests = 2 on backend 0
    // (completions_total == scrape_completions_baseline == 1).
    let external_busy = FlareMetrics {
        scraped: true,
        active_requests: 2,
        free_request_slots: 30,
        http_inflight_requests: 2,
        http_request_capacity: 160,
        ..Default::default()
    };
    let idle_0 = FlareMetrics {
        scraped: true,
        active_requests: 0,
        free_request_slots: 32,
        http_inflight_requests: 0,
        http_request_capacity: 160,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics(&external_busy);
    router.backends()[1].telemetry.update_flare_metrics(&idle_0);

    let snap0 = router.backends()[0].telemetry.snapshot();
    assert_eq!(snap0.completions_total, snap0.scrape_completions_baseline);

    // Effective active is 2 on backend 0 vs 0 on backend 1 -> imbalance 2 >= 1 -> spills to backend 1.
    let lease = router.acquire(Some(req), 0).unwrap();
    assert_eq!(
        lease.backend_idx(),
        1,
        "external non-router active traffic must still trigger spillover to idle backend 1"
    );
    lease.mark_completed();
}

#[test]
fn scheduler_stale_scrape_saturation_clears_on_router_completion() {
    let req = large_128k_shared_prefix_req();
    let cfg = RouterConfig {
        shared_selene: false,
        max_prefix_imbalance: Some(0),
        ..Default::default()
    };
    let router = Router::new(two_specs(), cfg).unwrap();
    router.backends()[0].telemetry.set_max_concurrency(16);
    router.backends()[1].telemetry.set_max_concurrency(32);

    // Hold 16 router leases on backend 0 (first commits 128K prefix).
    let mut b0_leases = Vec::with_capacity(16);
    for i in 0..16 {
        let lease = router.acquire(Some(req.clone()), 1u64 << 1).unwrap();
        assert_eq!(lease.backend_idx(), 0);
        if i == 0 {
            lease.mark_first_byte();
        }
        b0_leases.push(lease);
    }
    assert_eq!(router.backends()[0].inflight_requests(), 16);

    // Scrape backend 0 at full saturation (active=16, free_slots=0, http_inflight=80/80),
    // and backend 1 busy at 16 active but NOT saturated.
    let comp_before = router.backends()[0].telemetry.completions_total();
    let saturated_b0 = FlareMetrics {
        scraped: true,
        active_requests: 16,
        free_request_slots: 0,
        http_inflight_requests: 80,
        http_request_capacity: 80,
        ..Default::default()
    };
    let busy_unsat_b1 = FlareMetrics {
        scraped: true,
        active_requests: 16,
        free_request_slots: 16,
        http_inflight_requests: 16,
        http_request_capacity: 80,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_baseline(&saturated_b0, comp_before);
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&busy_unsat_b1);

    // While all 16 leases remain held, backend 0 IS saturated -> routes to backend 1.
    let while_full = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(while_full.backend_idx(), 1);
    while_full.mark_completed();
    drop(while_full);
    // Re-sync backend 1 scrape baseline so backend 1 still reflects active_requests=16.
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&busy_unsat_b1);

    // Drop 1 lease on backend 0 -> router_inflight=15, completions_total increments by 1.
    // Even before the next scrape arrives, phantom saturation must clear immediately!
    let finished = b0_leases.pop().unwrap();
    finished.mark_completed();
    drop(finished);
    assert_eq!(router.backends()[0].inflight_requests(), 15);

    let next = router.acquire(Some(req), 0).unwrap();
    assert_eq!(
        next.backend_idx(),
        0,
        "dropping 1 lease must clear stale scrape saturation immediately"
    );
    assert_eq!(next.reason(), RouteReason::PrefixHit);
    next.mark_completed();
    drop(next);

    for l in b0_leases {
        l.mark_completed();
    }
}

// ---------------------------------------------------------------------------
// Generic Prometheus & JSON `/metrics` aggregation tests
// ---------------------------------------------------------------------------

fn assert_no_duplicate_headers_and_contiguous_families(prom: &str) {
    let mut seen_type: HashSet<&str> = HashSet::new();
    let mut seen_help: HashSet<&str> = HashSet::new();
    let mut closed_families: HashSet<String> = HashSet::new();
    let mut current_family: Option<String> = None;

    for line in prom.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("# TYPE ") {
            let fam = rest.split_whitespace().next().unwrap();
            assert!(
                seen_type.insert(fam),
                "duplicate # TYPE header for family {fam}\n{prom}"
            );
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("# HELP ") {
            let fam = rest.split_whitespace().next().unwrap();
            assert!(
                seen_help.insert(fam),
                "duplicate # HELP header for family {fam}\n{prom}"
            );
            continue;
        }
        if trimmed.starts_with('#') {
            continue;
        }
        let metric_name = trimmed
            .split(|c: char| c == '{' || c.is_whitespace())
            .next()
            .unwrap();
        let fam = metric_name
            .strip_suffix("_bucket")
            .or_else(|| {
                let base = metric_name.strip_suffix("_sum")?;
                seen_type.contains(base).then_some(base)
            })
            .or_else(|| {
                let base = metric_name.strip_suffix("_count")?;
                seen_type.contains(base).then_some(base)
            })
            .unwrap_or(metric_name)
            .to_owned();

        if current_family.as_deref() != Some(fam.as_str()) {
            assert!(
                !closed_families.contains(&fam),
                "non-contiguous family {fam} reappeared after closing\n{prom}"
            );
            if let Some(prev) = current_family.replace(fam) {
                closed_families.insert(prev);
            }
        }
    }
}

#[test]
fn prometheus_aggregate_exact_i128_integer_precision() {
    let b0 = "\
# HELP flare_replay_gpu_nanoseconds_total GPU replay ns.\n\
# TYPE flare_replay_gpu_nanoseconds_total counter\n\
flare_replay_gpu_nanoseconds_total 1879272609505\n\
# TYPE flare_huge_exact_counter counter\n\
flare_huge_exact_counter 9007199254740993\n";

    let b1 = "\
# HELP flare_replay_gpu_nanoseconds_total GPU replay ns.\n\
# TYPE flare_replay_gpu_nanoseconds_total counter\n\
flare_replay_gpu_nanoseconds_total 2000000000000\n\
# TYPE flare_huge_exact_counter counter\n\
flare_huge_exact_counter 2\n";

    let out = aggregate_prometheus_metrics(&[("b0", b0), ("b1", b1)]);
    assert!(
        out.contains("flare_replay_gpu_nanoseconds_total 3879272609505\n"),
        "expected exact ns sum:\n{out}"
    );
    assert!(
        out.contains("flare_huge_exact_counter 9007199254740995\n"),
        "expected exact >2^53 integer sum without f64 rounding:\n{out}"
    );
    assert!(!out.contains("e+"));
    assert!(!out.contains("E+"));
    assert_no_duplicate_headers_and_contiguous_families(&out);
}

#[test]
fn prometheus_aggregate_contiguous_grouping_new_labels_and_histograms() {
    let b0 = "\
# HELP flare_http_requests_total HTTP requests.\n\
# TYPE flare_http_requests_total counter\n\
flare_http_requests_total{api=\"chat\"} 10\n\
# HELP flare_request_e2e_seconds Latency.\n\
# TYPE flare_request_e2e_seconds histogram\n\
flare_request_e2e_seconds_bucket{le=\"0.1\"} 4\n\
flare_request_e2e_seconds_bucket{le=\"+Inf\"} 10\n\
flare_request_e2e_seconds_sum 1.5\n\
flare_request_e2e_seconds_count 10\n";

    // Backend 1 introduces a brand-new label combo (`api="responses"`) and an extra bucket.
    let b1 = "\
# HELP flare_http_requests_total HTTP requests.\n\
# TYPE flare_http_requests_total counter\n\
flare_http_requests_total{api=\"chat\"} 15\n\
flare_http_requests_total{api=\"responses\"} 7\n\
# HELP flare_request_e2e_seconds Latency.\n\
# TYPE flare_request_e2e_seconds histogram\n\
flare_request_e2e_seconds_bucket{le=\"0.1\"} 6\n\
flare_request_e2e_seconds_bucket{le=\"+Inf\"} 20\n\
flare_request_e2e_seconds_sum 3.25\n\
flare_request_e2e_seconds_count 20\n";

    let out = aggregate_prometheus_metrics(&[("b0", b0), ("b1", b1)]);
    assert_no_duplicate_headers_and_contiguous_families(&out);
    assert!(out.contains("flare_http_requests_total{api=\"chat\"} 25\n"));
    assert!(out.contains("flare_http_requests_total{api=\"responses\"} 7\n"));
    assert!(out.contains("flare_request_e2e_seconds_bucket{le=\"0.1\"} 10\n"));
    assert!(out.contains("flare_request_e2e_seconds_bucket{le=\"+Inf\"} 30\n"));
    assert!(out.contains("flare_request_e2e_seconds_sum 4.75\n"));
    assert!(out.contains("flare_request_e2e_seconds_count 30\n"));
    assert!(out.contains("flare_proxy_healthy_backends 2\n"));
}

#[test]
fn prometheus_aggregate_kv_ratio_pages_and_token_fallback() {
    // Page-based exact ratio: ((100 + 50) + (300 + 50)) / (1000 + 1000) = 500 / 2000 = 0.25
    let b0_pages = "\
# TYPE flare_request_kv_pages gauge\n\
flare_request_kv_pages 100\n\
# TYPE flare_reserved_kv_pages gauge\n\
flare_reserved_kv_pages 50\n\
# TYPE flare_total_kv_pages gauge\n\
flare_total_kv_pages 1000\n\
# TYPE flare_kv_cache_usage_ratio gauge\n\
flare_kv_cache_usage_ratio 0.15\n";

    let b1_pages = "\
# TYPE flare_request_kv_pages gauge\n\
flare_request_kv_pages 300\n\
# TYPE flare_reserved_kv_pages gauge\n\
flare_reserved_kv_pages 50\n\
# TYPE flare_total_kv_pages gauge\n\
flare_total_kv_pages 1000\n\
# TYPE flare_kv_cache_usage_ratio gauge\n\
flare_kv_cache_usage_ratio 0.35\n";

    let out_pages = aggregate_prometheus_metrics(&[("b0", b0_pages), ("b1", b1_pages)]);
    assert!(
        out_pages.contains("flare_kv_cache_usage_ratio 0.25\n"),
        "expected page-computed ratio 0.25:\n{out_pages}"
    );

    // Token-weighted fallback when page metrics are absent:
    // (0.2 * 1000 + 0.6 * 3000) / 4000 = 2000 / 4000 = 0.5
    let b0_tok = "\
flare_total_kv_tokens 1000\n\
flare_kv_cache_usage_ratio 0.2\n";
    let b1_tok = "\
flare_total_kv_tokens 3000\n\
flare_kv_cache_usage_ratio 0.6\n";

    let out_tok = aggregate_prometheus_metrics(&[("b0", b0_tok), ("b1", b1_tok)]);
    assert!(
        out_tok.contains("flare_kv_cache_usage_ratio 0.5\n"),
        "expected token-weighted ratio 0.5:\n{out_tok}"
    );
}

#[test]
fn prometheus_aggregate_sleeping_max_gauges_weighted_median_and_strip_router_metrics() {
    let b0 = "\
# TYPE flare_sleeping gauge\n\
flare_sleeping 1\n\
# TYPE flare_uptime_seconds gauge\n\
flare_uptime_seconds 1200\n\
# TYPE flare_kv_page_tokens gauge\n\
flare_kv_page_tokens 128\n\
# TYPE flare_speculative_draft_tokens gauge\n\
flare_speculative_draft_tokens 5\n\
# TYPE flare_decode_weight_bytes gauge\n\
flare_decode_weight_bytes 4096\n\
# TYPE flare_first_response_window_seconds gauge\n\
flare_first_response_window_seconds 60\n\
# TYPE flare_first_response_capacity gauge\n\
flare_first_response_capacity 4096\n\
# TYPE flare_first_response_truncated gauge\n\
flare_first_response_truncated 0\n\
# TYPE flare_host_cache_background_batch_bytes gauge\n\
flare_host_cache_background_batch_bytes 4194304\n\
# TYPE flare_constrained_max_inflight gauge\n\
flare_constrained_max_inflight 8\n\
# TYPE flare_host_cache_pool_inbound_bytes_per_second gauge\n\
flare_host_cache_pool_inbound_bytes_per_second 5000000\n\
# TYPE flare_input_decoded_source_capacity gauge\n\
flare_input_decoded_source_capacity 49561600\n\
# TYPE flare_input_cache_staging_limit gauge\n\
flare_input_cache_staging_limit 28656912\n\
# TYPE flare_first_response_samples gauge\n\
flare_first_response_samples 10\n\
# TYPE flare_first_response_median_seconds gauge\n\
flare_first_response_median_seconds 0.2\n\
# HELP iris_requests_total Chained iris metric.\n\
# TYPE iris_requests_total counter\n\
iris_requests_total{backend=\"old\"} 777\n\
# HELP flare_router_requests_total Legacy router metric.\n\
# TYPE flare_router_requests_total counter\n\
flare_router_requests_total{backend=\"old\"} 999\n\
# TYPE flare_proxy_healthy_backends gauge\n\
flare_proxy_healthy_backends 99\n";

    let b1 = "\
# TYPE flare_sleeping gauge\n\
flare_sleeping 0\n\
# TYPE flare_uptime_seconds gauge\n\
flare_uptime_seconds 3600\n\
# TYPE flare_kv_page_tokens gauge\n\
flare_kv_page_tokens 128\n\
# TYPE flare_speculative_draft_tokens gauge\n\
flare_speculative_draft_tokens 5\n\
# TYPE flare_decode_weight_bytes gauge\n\
flare_decode_weight_bytes 8192\n\
# TYPE flare_first_response_window_seconds gauge\n\
flare_first_response_window_seconds 60\n\
# TYPE flare_first_response_capacity gauge\n\
flare_first_response_capacity 4096\n\
# TYPE flare_first_response_truncated gauge\n\
flare_first_response_truncated 1\n\
# TYPE flare_host_cache_background_batch_bytes gauge\n\
flare_host_cache_background_batch_bytes 8388608\n\
# TYPE flare_constrained_max_inflight gauge\n\
flare_constrained_max_inflight 12\n\
# TYPE flare_host_cache_pool_inbound_bytes_per_second gauge\n\
flare_host_cache_pool_inbound_bytes_per_second 9000000\n\
# TYPE flare_input_decoded_source_capacity gauge\n\
flare_input_decoded_source_capacity 49561600\n\
# TYPE flare_input_cache_staging_limit gauge\n\
flare_input_cache_staging_limit 28656912\n\
# TYPE flare_first_response_samples gauge\n\
flare_first_response_samples 30\n\
# TYPE flare_first_response_median_seconds gauge\n\
flare_first_response_median_seconds 0.6\n";

    let out = aggregate_prometheus_metrics(&[("b0", b0), ("b1", b1)]);
    assert_no_duplicate_headers_and_contiguous_families(&out);
    assert!(out.contains("flare_sleeping 0\n"));
    assert!(out.contains("flare_uptime_seconds 3600\n"));
    assert!(out.contains("flare_kv_page_tokens 128\n"));
    assert!(out.contains("flare_speculative_draft_tokens 5\n"));
    assert!(out.contains("flare_decode_weight_bytes 8192\n"));
    assert!(out.contains("flare_first_response_window_seconds 60\n"));
    assert!(out.contains("flare_first_response_capacity 4096\n"));
    assert!(out.contains("flare_first_response_truncated 1\n"));
    assert!(out.contains("flare_host_cache_background_batch_bytes 8388608\n"));
    assert!(out.contains("flare_constrained_max_inflight 12\n"));
    assert!(out.contains("flare_host_cache_pool_inbound_bytes_per_second 9000000\n"));
    assert!(out.contains("flare_input_decoded_source_capacity 49561600\n"));
    assert!(out.contains("flare_input_cache_staging_limit 28656912\n"));
    assert!(out.contains("flare_first_response_samples 40\n"));
    // (0.2*10 + 0.6*30) / 40 = 0.5
    assert!(out.contains("flare_first_response_median_seconds 0.5\n"));
    // Upstream router metrics (both iris_* and legacy flare_router_*) stripped; proxy count emitted accurately as 2.
    assert!(!out.contains("iris_requests_total"));
    assert!(!out.contains("flare_router_requests_total"));
    assert!(!out.contains("flare_proxy_healthy_backends 99"));
    assert!(out.contains("flare_proxy_healthy_backends 2\n"));

    // Both sleeping -> flare_sleeping 1
    let all_sleep =
        aggregate_prometheus_metrics(&[("b0", "flare_sleeping 1\n"), ("b1", "flare_sleeping 1\n")]);
    assert!(all_sleep.contains("flare_sleeping 1\n"));

    // Median positive mean fallback when samples == 0
    let fallback_med = aggregate_prometheus_metrics(&[
        (
            "b0",
            "flare_first_response_samples 0\nflare_first_response_median_seconds 0.25\n",
        ),
        (
            "b1",
            "flare_first_response_samples 0\nflare_first_response_median_seconds 0.75\n",
        ),
    ]);
    assert!(fallback_med.contains("flare_first_response_median_seconds 0.5\n"));

    let zero_med = aggregate_prometheus_metrics(&[
        (
            "b0",
            "flare_first_response_samples 0\nflare_first_response_median_seconds 0\n",
        ),
        (
            "b1",
            "flare_first_response_samples 0\nflare_first_response_median_seconds 0\n",
        ),
    ]);
    assert!(zero_med.contains("flare_first_response_median_seconds 0\n"));
}

#[test]
fn json_metrics_aggregate_exact_ints_weighted_median_sleep_and_constants() {
    let p0 = serde_json::json!({
        "prefill_tokens": 1000,
        "generated_tokens": 9007199254740993u64,
        "total_pages": 19712,
        "page_tokens": 128,
        "learned_drafter": true,
        "decode_weight_bytes": 1024,
        "input_decoded_source_capacity": 49561600,
        "input_cache_staging_limit": 28656912,
        "some_flag": false,
        "first_response": {
            "median_seconds": 0.2,
            "samples": 10,
            "window_seconds": 60,
            "capacity": 4096,
            "truncated": false
        },
        "sleep": {
            "is_sleeping": true,
            "level": 1
        }
    });
    let p1 = serde_json::json!({
        "prefill_tokens": 2500,
        "generated_tokens": 2u64,
        "total_pages": 19611,
        "page_tokens": 64,
        "learned_drafter": false,
        "decode_weight_bytes": 2048,
        "input_decoded_source_capacity": 100,
        "input_cache_staging_limit": 200,
        "some_flag": true,
        "first_response": {
            "median_seconds": 0.6,
            "samples": 30,
            "window_seconds": 120,
            "capacity": 4096,
            "truncated": true
        },
        "sleep": {
            "is_sleeping": false,
            "level": null
        }
    });

    let merged = aggregate_json_metrics(&[p0, p1]);
    assert_eq!(merged["prefill_tokens"], 3500);
    assert_eq!(merged["generated_tokens"], 9007199254740995u64);
    assert_eq!(merged["total_pages"], 39323);
    // Constant keys kept from first backend.
    assert_eq!(merged["page_tokens"], 128);
    assert_eq!(merged["learned_drafter"], true);
    assert_eq!(merged["decode_weight_bytes"], 1024);
    assert_eq!(merged["input_decoded_source_capacity"], 49561600);
    assert_eq!(merged["input_cache_staging_limit"], 28656912);
    // Non-constant bool OR'd.
    assert_eq!(merged["some_flag"], true);
    // first_response
    assert_eq!(merged["first_response"]["samples"], 40);
    assert!((merged["first_response"]["median_seconds"].as_f64().unwrap() - 0.5).abs() < 1e-9);
    assert_eq!(merged["first_response"]["window_seconds"], 60);
    assert_eq!(merged["first_response"]["capacity"], 8192);
    assert_eq!(merged["first_response"]["truncated"], true);
    // sleep AND + disagreeing level -> null
    assert_eq!(merged["sleep"]["is_sleeping"], false);
    assert!(merged["sleep"]["level"].is_null());
    assert_eq!(merged["proxy_healthy_backends"], 2);

    // Sleep agreement: both sleeping at level 2 -> true, level 2
    let s0 = serde_json::json!({
        "first_response": {
            "median_seconds": null,
            "samples": 0,
            "window_seconds": 60,
            "capacity": 4096,
            "truncated": false
        },
        "sleep": { "is_sleeping": true, "level": 2 }
    });
    let s1 = serde_json::json!({
        "first_response": {
            "median_seconds": null,
            "samples": 0,
            "window_seconds": 60,
            "capacity": 4096,
            "truncated": false
        },
        "sleep": { "is_sleeping": true, "level": 2 }
    });
    let merged_sleep = aggregate_json_metrics(&[s0, s1]);
    assert_eq!(merged_sleep["sleep"]["is_sleeping"], true);
    assert_eq!(merged_sleep["sleep"]["level"], 2);
    assert_eq!(merged_sleep["first_response"]["samples"], 0);
    assert_eq!(merged_sleep["first_response"]["median_seconds"], 0.0);
    assert_eq!(merged_sleep["proxy_healthy_backends"], 2);

    // Sleep level disagreement while both sleeping -> level: null
    let d0 = serde_json::json!({ "sleep": { "is_sleeping": true, "level": 1 } });
    let d1 = serde_json::json!({ "sleep": { "is_sleeping": true, "level": 2 } });
    let merged_disagree = aggregate_json_metrics(&[d0, d1]);
    assert_eq!(merged_disagree["sleep"]["is_sleeping"], true);
    assert!(merged_disagree["sleep"]["level"].is_null());
}

// ---------------------------------------------------------------------------
// v0.2.0: Weighted heterogeneous routing & multi-target/wildcard alias tests
// ---------------------------------------------------------------------------

#[test]
fn backend_spec_weight_parsing_valid_and_invalid() {
    // Defaults to weight 1.0 for both named and unnamed forms.
    let s0 = parse_backend_spec("http://127.0.0.1:8053", 0).unwrap();
    assert_eq!(s0.id, "backend-0");
    assert_eq!(s0.url, "http://127.0.0.1:8053");
    assert_eq!(s0.weight, 1.0);

    let s1 = parse_backend_spec("6k-pair0=http://127.0.0.1:8053/", 0).unwrap();
    assert_eq!(s1.id, "6k-pair0");
    assert_eq!(s1.url, "http://127.0.0.1:8053");
    assert_eq!(s1.weight, 1.0);

    // Explicit `weight=` and `w=` attributes (integers and floats).
    let s2 = parse_backend_spec("6k-pair0=http://127.0.0.1:8053,weight=5", 0).unwrap();
    assert_eq!(s2.id, "6k-pair0");
    assert_eq!(s2.url, "http://127.0.0.1:8053");
    assert_eq!(s2.weight, 5.0);

    let s3 = parse_backend_spec("http://127.0.0.1:8054/,w=2.5", 1).unwrap();
    assert_eq!(s3.id, "backend-1");
    assert_eq!(s3.url, "http://127.0.0.1:8054");
    assert_eq!(s3.weight, 2.5);

    // Invalid weights, missing `=`, empty values, trailing commas, and unknown attributes rejected.
    for bad in [
        "http://127.0.0.1:8053,weight=0",
        "http://127.0.0.1:8053,weight=-1",
        "http://127.0.0.1:8053,weight=NaN",
        "http://127.0.0.1:8053,weight=inf",
        "http://127.0.0.1:8053,weight=-inf",
        "http://127.0.0.1:8053,weight=abc",
        "http://127.0.0.1:8053,weight=",
        "http://127.0.0.1:8053,weight",
        "http://127.0.0.1:8053,foo=1",
        "http://127.0.0.1:8053,",
        "http://127.0.0.1:8053,weight=5,",
        "=http://127.0.0.1:8053,weight=5",
    ] {
        assert!(
            parse_backend_spec(bad, 0).is_err(),
            "expected '{bad}' to be rejected"
        );
    }
}

#[test]
fn scheduler_heterogeneous_4backend_weighted_split_and_prefix_stickiness() {
    let specs = vec![
        parse_backend_spec("6k0=http://127.0.0.1:9001,weight=5", 0).unwrap(),
        parse_backend_spec("6k1=http://127.0.0.1:9002,weight=5", 1).unwrap(),
        parse_backend_spec("spark-a=http://127.0.0.1:9003,weight=1", 2).unwrap(),
        parse_backend_spec("spark-b=http://127.0.0.1:9004,weight=1", 3).unwrap(),
    ];
    let cfg = RouterConfig {
        policy: RoutingPolicy::SoftPd,
        max_prefix_imbalance: Some(1),
        ..Default::default()
    };
    let router = Router::new(specs, cfg).unwrap();

    // Verify status_json exposes weights accurately.
    let status = router.status_json();
    assert_eq!(status["backends"][0]["weight"], 5.0);
    assert_eq!(status["backends"][1]["weight"], 5.0);
    assert_eq!(status["backends"][2]["weight"], 1.0);
    assert_eq!(status["backends"][3]["weight"], 1.0);

    // 1. Cold concurrent requests:
    //    C=1..10 stays 100% on 6k0/6k1 (5+5+0+0), zero requests sent to Sparks!
    //    C=11 spills to spark-a, C=12 spills to spark-b, C=24 splits exact 10+10+2+2 (5:5:1:1)!
    let mut leases = Vec::with_capacity(24);
    let mut counts = [0usize; 4];
    for i in 0..24 {
        let req = extract_request_prefix(
            &serde_json::to_vec(&serde_json::json!({
                "model": "m",
                "prompt": format!("Unique heterogeneous request #{i} with fresh context")
            }))
            .unwrap(),
        );
        let lease = router.acquire(Some(req), 0).unwrap();
        counts[lease.backend_idx()] += 1;
        leases.push(lease);

        let n = i + 1;
        if n <= 10 {
            assert_eq!(
                counts[2] + counts[3],
                0,
                "C={n} must send 0 requests to weight=1 Sparks (got {counts:?})"
            );
        }
        if n == 10 {
            assert_eq!(counts, [5, 5, 0, 0], "C=10 must split exact 5+5+0+0");
        } else if n == 11 {
            assert_eq!(counts, [5, 5, 1, 0], "C=11 must spill to spark-a (5+5+1+0)");
        } else if n == 12 {
            assert_eq!(counts, [5, 5, 1, 1], "C=12 must spill to spark-b (5+5+1+1)");
        } else if n == 24 {
            assert_eq!(
                counts,
                [10, 10, 2, 2],
                "C=24 must split exact 10+10+2+2 (5:5:1:1)"
            );
        }
    }
    for l in leases {
        l.mark_completed();
    }

    // 2. Shared-prefix stickiness on heterogeneous weights:
    //    Warm 6k0 -> sequential C=1 turns stay 100% sticky on 6k0;
    //    concurrent C=3 keeps prefix_credit on 6k0 even though Sparks have active=0!
    let shared_sys = "Shared heterogeneous prefix system prompt. ".repeat(40);
    let shared_req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": shared_sys},
                {"role": "user", "content": "Hello"}
            ]
        }))
        .unwrap(),
    );

    // Warm 6k0 explicitly (exclude others for deterministic initial home).
    let warm = router.acquire(Some(shared_req.clone()), 0b1110).unwrap();
    assert_eq!(warm.backend_idx(), 0);
    warm.mark_first_byte();
    warm.mark_completed();
    drop(warm);

    // Sequential C=1 turns stay sticky on 6k0.
    for _ in 0..4 {
        let seq = router.acquire(Some(shared_req.clone()), 0).unwrap();
        assert_eq!(seq.backend_idx(), 0);
        assert_eq!(seq.reason(), RouteReason::PrefixHit);
        seq.mark_first_byte();
        seq.mark_completed();
        drop(seq);
    }

    // Concurrent C=3: req 1 -> 6k0 (PrefixHit), req 2 -> 6k1 (weighted_imbalance=1 >= 1),
    // req 3 -> 6k0 (weighted_imbalance=0 < 1, keeps prefix_credit despite Sparks at active=0!).
    let l1 = router.acquire(Some(shared_req.clone()), 0).unwrap();
    assert_eq!(l1.backend_idx(), 0);
    assert_eq!(l1.reason(), RouteReason::PrefixHit);

    let l2 = router.acquire(Some(shared_req.clone()), 0).unwrap();
    assert_eq!(l2.backend_idx(), 1);

    let l3 = router.acquire(Some(shared_req), 0).unwrap();
    assert_eq!(
        l3.backend_idx(),
        0,
        "C=3 must keep prefix_credit on 6k0 even though Sparks have active=0"
    );
    assert_eq!(l3.reason(), RouteReason::PrefixHit);

    l1.mark_completed();
    l2.mark_completed();
    l3.mark_completed();
}

#[test]
fn model_alias_multi_target_and_wildcard_parsing_and_filtering() {
    // Multi-target with core_parameters.
    let multi =
        parse_model_alias("unified=Model-6K|Model-Spark?enable_thinking=true,top_k=32").unwrap();
    assert_eq!(multi.alias, "unified");
    assert_eq!(multi.target_model, "Model-6K");
    assert_eq!(multi.target_models, vec!["Model-6K", "Model-Spark"]);
    assert!(!multi.is_wildcard());
    assert!(multi.is_multi_target());
    assert_eq!(multi.core_parameters["enable_thinking"], true);
    assert_eq!(multi.core_parameters["top_k"], 32);

    assert_eq!(
        multi
            .resolve_backend_model(&["Model-6K".to_owned()])
            .as_deref(),
        Some("Model-6K")
    );
    assert_eq!(
        multi
            .resolve_backend_model(&["Model-Spark".to_owned()])
            .as_deref(),
        Some("Model-Spark")
    );
    assert_eq!(
        multi.resolve_backend_model(&["Other-Model".to_owned()]),
        None
    );
    assert!(multi.matches_backend_models(&["Model-Spark".to_owned()]));
    assert!(!multi.matches_backend_models(&[]));

    // Wildcard alias.
    let wild = parse_model_alias("any=*?steering_scale=0.5").unwrap();
    assert!(wild.is_wildcard());
    assert!(wild.is_multi_target());
    assert_eq!(
        wild.resolve_backend_model(&["First-Model".to_owned(), "Second".to_owned()])
            .as_deref(),
        Some("First-Model")
    );
    assert_eq!(wild.resolve_backend_model(&[]), None);
    assert!(!wild.matches_backend_models(&[]));
    assert!(wild.matches_backend_models(&["Any-Model".to_owned()]));

    // Invalid empty segments or wildcard mixed with explicit targets rejected.
    for bad in [
        "u=a||b",
        "u=|a",
        "u=a|",
        "u=a| |b",
        "u=*|a",
        "u=a|*",
        "u=a||b?k=1",
    ] {
        assert!(
            parse_model_alias(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }

    // Router::acquire Step 2 capability filtering for multi-target alias excludes unrelated backend.
    let specs = vec![
        parse_backend_spec("b-6k=http://127.0.0.1:9001,weight=5", 0).unwrap(),
        parse_backend_spec("b-spark=http://127.0.0.1:9002,weight=1", 1).unwrap(),
        parse_backend_spec("b-other=http://127.0.0.1:9003,weight=10", 2).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            aliases: vec![multi],
            ..Default::default()
        },
    )
    .unwrap();
    router.backends()[0]
        .telemetry
        .update_models(serde_json::json!({"data": [{"id": "Model-6K"}]}));
    router.backends()[1]
        .telemetry
        .update_models(serde_json::json!({"data": [{"id": "Model-Spark"}]}));
    router.backends()[2]
        .telemetry
        .update_models(serde_json::json!({"data": [{"id": "Unrelated-Model"}]}));

    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "unified",
            "prompt": "Route only to Model-6K or Model-Spark"
        }))
        .unwrap(),
    );
    // Even though b-other has weight=10, it does NOT serve unified -> picks b-6k.
    let l1 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l1.backend_idx(), 0);
    // Excluding b-6k picks b-spark.
    let l2 = router.acquire(Some(req.clone()), 1u64 << 0).unwrap();
    assert_eq!(l2.backend_idx(), 1);
    // Excluding both b-6k and b-spark returns None (never routes to b-other).
    assert!(
        router
            .acquire(Some(req), (1u64 << 0) | (1u64 << 1))
            .is_none()
    );
    l1.mark_completed();
    l2.mark_completed();
}

#[test]
fn scheduler_external_load_baseline_balances_concurrent_burst_across_peers() {
    let specs = vec![
        parse_backend_spec("6k0=http://127.0.0.1:9001,weight=5", 0).unwrap(),
        parse_backend_spec("6k1=http://127.0.0.1:9002,weight=5", 1).unwrap(),
        parse_backend_spec("spark-a=http://127.0.0.1:9003,weight=1", 2).unwrap(),
        parse_backend_spec("spark-b=http://127.0.0.1:9004,weight=1", 3).unwrap(),
    ];
    let router = Router::new(
        specs,
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            max_prefix_imbalance: Some(1),
            ..Default::default()
        },
    )
    .unwrap();

    // Both 6k pairs have 8 external active requests (with slight KV ratio difference on 6k0 vs 6k1);
    // Sparks are idle. A 12-way burst must NOT pile onto 6k1 — it must balance cleanly across
    // 6k0 & 6k1 while spilling overflow to spark-a & spark-b!
    router.backends()[0].telemetry.set_max_concurrency(16);
    router.backends()[1].telemetry.set_max_concurrency(16);
    router.backends()[2].telemetry.set_max_concurrency(32);
    router.backends()[3].telemetry.set_max_concurrency(32);

    router.backends()[0]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            active_requests: 8,
            free_request_slots: 8,
            kv_cache_usage_ratio: 0.032,
            ..Default::default()
        });
    router.backends()[1]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            active_requests: 8,
            free_request_slots: 8,
            kv_cache_usage_ratio: 0.022,
            ..Default::default()
        });
    let idle_spark = FlareMetrics {
        scraped: true,
        active_requests: 0,
        free_request_slots: 32,
        kv_cache_usage_ratio: 0.0,
        ..Default::default()
    };
    router.backends()[2]
        .telemetry
        .update_flare_metrics(&idle_spark);
    router.backends()[3]
        .telemetry
        .update_flare_metrics(&idle_spark);

    let mut leases = Vec::with_capacity(12);
    let mut counts = [0usize; 4];
    for i in 0..12 {
        let req = extract_request_prefix(
            &serde_json::to_vec(&serde_json::json!({
                "model": "m",
                "prompt": format!("External-load burst #{i}")
            }))
            .unwrap(),
        );
        let l = router.acquire(Some(req), 0).unwrap();
        counts[l.backend_idx()] += 1;
        leases.push(l);
    }
    assert_eq!(
        counts,
        [4, 4, 2, 2],
        "with 8+8 external load on 6k pairs, 12-way burst must split 4+4+2+2 (total 12:12:2:2)"
    );
    for l in leases {
        l.mark_completed();
    }
}

// ---------------------------------------------------------------------------
// v0.4.0: Drain/undrain, rolling TTFT ring, instant tok/s, JSON config reload, admin security
// ---------------------------------------------------------------------------

#[test]
fn drain_and_undrain_preserves_health_and_prefix_unless_cleared() {
    let s0 = parse_backend_spec("pair-a=http://127.0.0.1:9001,weight=5", 0).unwrap();
    let s1 = parse_backend_spec("pair-b=http://127.0.0.1:9002,weight=1,draining=true", 1).unwrap();
    assert!(!s0.draining);
    assert!(s1.draining);
    assert!(parse_backend_spec("bad/id=http://127.0.0.1:9003", 2).is_err());
    assert!(parse_backend_spec("pair-c=http://127.0.0.1:9003,draining=maybe", 2).is_err());

    let router = Router::new(vec![s0, s1], RouterConfig::default()).unwrap();
    assert_eq!(router.healthy_count(), 1);
    assert_eq!(router.draining_count(), 1);

    // Undrain pair-b so both are active, warm prefix on pair-a.
    let undrained = router.set_backend_draining("pair-b", false, false).unwrap();
    assert!(!undrained.draining);
    assert_eq!(undrained.healthy_backends, 2);

    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "D".repeat(600)
        }))
        .unwrap(),
    );
    let l0 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l0.backend_idx(), 0);
    l0.mark_first_byte();
    l0.mark_completed();
    drop(l0);

    // Drain pair-a: new traffic skips pair-a even with warm prefix; health scrapes do NOT undrain it!
    let drained = router.set_backend_draining("pair-a", true, false).unwrap();
    assert!(drained.draining);
    assert_eq!(drained.healthy_backends, 1);
    assert_eq!(drained.draining_backends, 1);

    router.backends()[0]
        .telemetry
        .update_flare_metrics(&FlareMetrics {
            scraped: true,
            active_requests: 0,
            free_request_slots: 16,
            ..Default::default()
        });
    assert!(router.backends()[0].is_draining());
    assert_eq!(
        router.backends()[0].telemetry.health(),
        HealthState::Healthy
    );

    let l1 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l1.backend_idx(), 1);
    l1.mark_first_byte();
    l1.mark_completed();
    drop(l1);

    // Draining both leaves zero routable backends (never falls back to draining nodes).
    router.set_backend_draining("pair-b", true, false).unwrap();
    assert_eq!(router.healthy_count(), 0);
    assert!(router.acquire(Some(req.clone()), 0).is_none());

    // Undrain pair-a without clearing prefix -> warm prefix still matches pair-a!
    router.set_backend_draining("pair-a", false, false).unwrap();
    let l2 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l2.backend_idx(), 0);
    assert_eq!(l2.reason(), RouteReason::PrefixHit);
    l2.mark_completed();
    drop(l2);

    // Drain with clear_prefix=true clears only pair-a's prefix bits while preserving pair-b's!
    let cleared = router.set_backend_draining("pair-a", true, true).unwrap();
    assert!(cleared.prefix_cleared);
    let matches = router.prefix_index().match_backends(&req, 2);
    assert_eq!(matches[0].matched_blocks, 0);
    assert!(matches[1].matched_blocks > 0);
    assert!(router.set_backend_draining("no-such", true, false).is_err());
}

#[test]
fn ttft_rolling_ring_quantiles_and_wraparound() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let empty = router.ttft_summary();
    assert_eq!(empty.count, 0);
    assert_eq!(empty.window_samples, 0);
    assert_eq!(empty.p50_ms, 0.0);

    // Insert 44 huge startup spikes (5000 ms) followed by 256 fast recent samples (10..=265 ms).
    // After wraparound, the rolling 256-sample window must reflect ONLY the recent 256 samples.
    for _ in 0..44 {
        router.observe_ttft(Duration::from_millis(5_000));
    }
    for ms in 10u64..=265u64 {
        router.observe_ttft(Duration::from_millis(ms));
    }

    let summary = router.ttft_summary();
    assert_eq!(summary.count, 300);
    assert_eq!(summary.window_samples, 256);
    assert!(
        (summary.p50_ms - 137.5).abs() < 0.2,
        "got p50={}",
        summary.p50_ms
    );
    assert!(
        (summary.p95_ms - 252.3).abs() < 0.3,
        "got p95={}",
        summary.p95_ms
    );
    assert!(
        (summary.avg_ms - 137.5).abs() < 0.2,
        "got avg={}",
        summary.avg_ms
    );

    let status = router.status_json();
    assert_eq!(status["ttft"]["count"], 300);
    assert_eq!(status["ttft"]["window_samples"], 256);
    assert!((status["ttft"]["p50_ms"].as_f64().unwrap() - summary.p50_ms).abs() < 1e-6);
}

#[test]
fn instant_token_rates_ewma_decay_and_counter_reset_safety() {
    let prom = "\
flare_active_requests 2
flare_generated_tokens_total 1000
flare_prefill_tokens_total 4000
flare_generated_tokens_last_minute 600
flare_first_response_median_seconds 0.145
flare_first_response_samples 12
";
    let m1 = parse_flare_metrics(prom);
    assert_eq!(m1.generated_tokens_total, 1000);
    assert_eq!(m1.prefill_tokens_total, 4000);
    assert!((m1.first_response_median_seconds - 0.145).abs() < 1e-6);
    assert_eq!(m1.first_response_samples, 12);

    let telem = AtomicTelemetry::new();
    let t0 = Instant::now();
    telem.update_flare_metrics_with_baseline_at(&m1, 0, t0);
    assert_eq!(telem.snapshot().decode_tok_per_sec, 0.0);

    // 0.5s later: +500 decode tokens (1000 tok/s) and +2000 prefill tokens (4000 tok/s).
    let mut m2 = m1.clone();
    m2.generated_tokens_total = 1500;
    m2.prefill_tokens_total = 6000;
    telem.update_flare_metrics_with_baseline_at(&m2, 0, t0 + Duration::from_millis(500));
    let s2 = telem.snapshot();
    assert!((s2.decode_tok_per_sec - 1000.0).abs() < 1.0);
    assert!((s2.prefill_tok_per_sec - 4000.0).abs() < 1.0);

    // Idle scrape 1s later decays smoothly.
    telem.update_flare_metrics_with_baseline_at(&m2, 0, t0 + Duration::from_millis(1500));
    let s3 = telem.snapshot();
    assert!(s3.decode_tok_per_sec < s2.decode_tok_per_sec);
    assert!(s3.decode_tok_per_sec > 200.0);

    // Backend restart counter reset (generated drops from 1500 -> 50): must reset to 0.0 cleanly!
    let mut m_reset = m2.clone();
    m_reset.generated_tokens_total = 50;
    m_reset.prefill_tokens_total = 100;
    telem.update_flare_metrics_with_baseline_at(&m_reset, 0, t0 + Duration::from_millis(2000));
    let s4 = telem.snapshot();
    assert_eq!(s4.decode_tok_per_sec, 0.0);
    assert_eq!(s4.prefill_tok_per_sec, 0.0);

    // Marking unhealthy clears live rates immediately.
    m_reset.generated_tokens_total = 550;
    telem.update_flare_metrics_with_baseline_at(&m_reset, 0, t0 + Duration::from_millis(2500));
    assert!(telem.snapshot().decode_tok_per_sec > 500.0);
    telem.mark_unhealthy_now();
    assert_eq!(telem.snapshot().decode_tok_per_sec, 0.0);
}

#[test]
fn json_config_validation_and_tier1_live_reload_preserves_lru_and_drain() {
    let valid_json = r#"{
        "listen": "127.0.0.1:8055",
        "admin_listen": "127.0.0.1:9055",
        "policy": "soft-pd",
        "shared_selene": true,
        "max_prefix_imbalance": 1,
        "prefill_busy_threshold": 8192,
        "backends": [
            { "id": "fast-0", "url": "http://127.0.0.1:9001/", "weight": 5.0 },
            { "id": "bulk-0", "url": "http://127.0.0.1:9002", "weight": 1.0 }
        ],
        "aliases": [
            {
                "alias": "unified",
                "targets": ["Model-Fast", "Model-Bulk"],
                "core_parameters": { "enable_thinking": true }
            },
            {
                "alias": "single",
                "target": "Model-Fast"
            }
        ]
    }"#;
    let parsed = IrisFileConfig::from_json_str(valid_json).expect("valid JSON config must parse");
    let specs = parsed.to_backend_specs().unwrap();
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].url, "http://127.0.0.1:9001");
    assert_eq!(specs[0].weight, 5.0);
    let aliases = parsed.to_model_aliases().unwrap();
    assert_eq!(aliases.len(), 2);
    assert_eq!(aliases[0].target_models, vec!["Model-Fast", "Model-Bulk"]);
    assert_eq!(aliases[1].target_model, "Model-Fast");

    // Reject unknown fields, both target+targets, and invalid weights.
    assert!(IrisFileConfig::from_json_str(r#"{"unknown_field": 1}"#).is_err());
    assert!(
        IrisFileConfig::from_json_str(
            r#"{"backends":[{"url":"http://127.0.0.1:9001"}],"aliases":[{"alias":"a","target":"X","targets":["Y"]}]}"#
        )
        .is_err()
    );
    assert!(
        IrisFileConfig::from_json_str(
            r#"{"backends":[{"id":"bad/id","url":"http://127.0.0.1:9001"}]}"#
        )
        .is_err()
    );

    // Build router, warm LRU, manually drain bulk-0, then live-reload weights + policy + aliases.
    let router = Router::new(
        specs,
        RouterConfig {
            policy: RoutingPolicy::SoftPd,
            shared_selene: true,
            prefill_busy_threshold: 8192,
            max_prefix_imbalance: Some(1),
            aliases,
            ..Default::default()
        },
    )
    .unwrap();
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "Model-Fast",
            "prompt": "R".repeat(600)
        }))
        .unwrap(),
    );
    let l = router.acquire(Some(req), 0).unwrap();
    l.mark_first_byte();
    l.mark_completed();
    drop(l);
    let lru_before = router.prefix_index().len();
    assert!(lru_before > 0);

    router.set_backend_draining("bulk-0", true, false).unwrap();

    // Reload omits `draining` on bulk-0 -> live manual drain MUST be preserved!
    let summary = router
        .reload(RouterReload {
            policy: RoutingPolicy::Prefix,
            shared_selene: false,
            prefill_busy_threshold: 2048,
            max_prefix_imbalance: Some(3),
            unhealthy_threshold: 4,
            max_queue_depth: 0,
            queue_timeout_ms: 60_000,
            soft_cap_wait_ms: 15_000,
            aliases: vec![parse_model_alias("v2=Model-V2").unwrap()],
            backends: vec![
                BackendReloadSpec {
                    id: "fast-0".to_owned(),
                    url: "http://127.0.0.1:9001".to_owned(),
                    weight: 2.0,
                    draining: None,
                    reserve: None,
                    soft_cap: None,
                },
                BackendReloadSpec {
                    id: "bulk-0".to_owned(),
                    url: "http://127.0.0.1:9002".to_owned(),
                    weight: 4.0,
                    draining: None,
                    reserve: None,
                    soft_cap: None,
                },
            ],
        })
        .expect("Tier-1 live reload must succeed");
    assert_eq!(summary.policy, RoutingPolicy::Prefix);
    assert_eq!(summary.aliases_count, 1);
    assert_eq!(router.backends()[0].weight(), 2.0);
    assert_eq!(router.backends()[1].weight(), 4.0);
    assert!(
        router.backends()[1].is_draining(),
        "omitted draining must preserve live drain state"
    );
    assert_eq!(
        router.prefix_index().len(),
        lru_before,
        "reload must preserve warm prefix LRU"
    );
    assert_eq!(router.config().aliases[0].alias, "v2");

    // Reject topology changes (adding backend or changing URL) without mutating live state.
    let bad_url = router.reload(RouterReload {
        policy: RoutingPolicy::LeastLoaded,
        shared_selene: false,
        prefill_busy_threshold: 1024,
        max_prefix_imbalance: None,
        unhealthy_threshold: 3,
        max_queue_depth: 0,
        queue_timeout_ms: 60_000,
        soft_cap_wait_ms: 15_000,
        aliases: vec![],
        backends: vec![
            BackendReloadSpec {
                id: "fast-0".to_owned(),
                url: "http://127.0.0.1:9999".to_owned(),
                weight: 1.0,
                draining: None,
                reserve: None,
                soft_cap: None,
            },
            BackendReloadSpec {
                id: "bulk-0".to_owned(),
                url: "http://127.0.0.1:9002".to_owned(),
                weight: 1.0,
                draining: None,
                reserve: None,
                soft_cap: None,
            },
        ],
    });
    assert!(bad_url.is_err());
    assert_eq!(router.config().policy, RoutingPolicy::Prefix);
    assert_eq!(router.backends()[0].weight(), 2.0);
}

#[test]
fn admin_security_constant_time_eq_and_bind_validation() {
    assert!(constant_time_eq(b"tok-1234", b"tok-1234"));
    assert!(constant_time_eq(b"", b""));
    assert!(!constant_time_eq(b"tok-1234", b"tok-1235"));
    assert!(!constant_time_eq(b"tok-1234", b"tok-12345"));
    assert!(!constant_time_eq(b"", b"a"));

    let lo4: SocketAddr = "127.0.0.1:9050".parse().unwrap();
    let lo6: SocketAddr = "[::1]:9050".parse().unwrap();
    let any4: SocketAddr = "0.0.0.0:9050".parse().unwrap();
    let any6: SocketAddr = "[::]:9050".parse().unwrap();
    let mapped_lo6: SocketAddr = "[::ffff:127.0.0.1]:9050".parse().unwrap();
    let lan4: SocketAddr = "192.0.2.10:9050".parse().unwrap();

    assert!(validate_admin_bind(lo4, false).is_ok());
    assert!(validate_admin_bind(lo6, false).is_ok());
    assert!(validate_admin_bind(any4, false).is_err());
    assert!(validate_admin_bind(any6, false).is_err());
    assert!(validate_admin_bind(mapped_lo6, false).is_err());
    assert!(validate_admin_bind(lan4, false).is_err());
    assert!(validate_admin_bind(any4, true).is_ok());
    assert!(validate_admin_bind(any6, true).is_ok());
    assert!(validate_admin_bind(lan4, true).is_ok());

    // ProxyConfig Debug formatting must redact admin_token!
    let pcfg = ProxyConfig {
        admin_token: Some("super-secret-value".to_owned()),
        ..Default::default()
    };
    let dbg_str = format!("{pcfg:?}");
    assert!(!dbg_str.contains("super-secret-value"));
    assert!(dbg_str.contains("[REDACTED]"));
}

#[test]
fn prefix_clear_backend_reclaims_slots_and_preserves_peer_entries() {
    let idx = PrefixIndex::new(3);
    let make = |ch: char| {
        extract_request_prefix(
            &serde_json::to_vec(&serde_json::json!({
                "model": "m",
                "prompt": ch.to_string().repeat(BLOCK_BYTES)
            }))
            .unwrap(),
        )
    };
    let b1 = make('B');
    let a1 = make('A');
    let a2 = make('C');
    let n1 = make('D');
    let n2 = make('E');

    // Fill capacity=3 with peer 1's older entry `b1` at tail and backend 0's newer `a1`, `a2` at head.
    idx.record(&b1, 1);
    idx.record(&a1, 0);
    idx.record(&a2, 0);
    assert_eq!(idx.len(), 3);

    // Clearing backend 0 must immediately reclaim both zero-mask nodes so `len()` shrinks to 1.
    idx.clear_backend(0);
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.match_backends(&a1, 2)[0].matched_blocks, 0);
    assert_eq!(idx.match_backends(&b1, 2)[1].matched_blocks, 1);

    // Inserting two new entries reuses freed slots and MUST NOT evict live peer entry `b1`!
    idx.record(&n1, 1);
    idx.record(&n2, 1);
    assert_eq!(idx.len(), 3);
    assert_eq!(idx.match_backends(&b1, 2)[1].matched_blocks, 1);
    assert_eq!(idx.match_backends(&n1, 2)[1].matched_blocks, 1);
    assert_eq!(idx.match_backends(&n2, 2)[1].matched_blocks, 1);
}

#[test]
fn config_validation_fallbacks_token_file_and_sub_millisecond_ttft() {
    // Reject invalid addresses, zero bounds, bad backend IDs, and hostless URLs.
    for bad in [
        r#"{"listen":"not-an-addr"}"#,
        r#"{"admin_listen":"bad:port"}"#,
        r#"{"max_body_bytes":0}"#,
        r#"{"connect_timeout_ms":0}"#,
        r#"{"prefix_lru_entries":0}"#,
        r#"{"unhealthy_threshold":0}"#,
        r#"{"backends":[{"id":"bad?id","url":"http://127.0.0.1:9001"}]}"#,
        r#"{"backends":[{"id":"bad id","url":"http://127.0.0.1:9001"}]}"#,
        r#"{"backends":[{"id":"ok","url":"http://"}]}"#,
    ] {
        assert!(
            IrisFileConfig::from_json_str(bad).is_err(),
            "expected config '{bad}' to be rejected"
        );
    }

    // Omitted Tier-1 fields in JSON preserve startup CLI fallbacks; explicit JSON fields win.
    let minimal = IrisFileConfig::from_json_str(
        r#"{"backends":[{"id":"b0","url":"http://127.0.0.1:9001","weight":2.0}]}"#,
    )
    .unwrap();
    let fallbacks = ReloadFallbacks {
        policy: Some(RoutingPolicy::Prefix),
        shared_selene: true,
        max_prefix_imbalance: Some(4),
        prefill_busy_threshold: Some(2048),
        unhealthy_threshold: Some(5),
        max_queue_depth: None,
        queue_timeout_ms: None,
        soft_cap_wait_ms: None,
        aliases: Some(vec![parse_model_alias("cli-alias=Model-A").unwrap()]),
    };
    let reload = minimal.to_router_reload(&fallbacks).unwrap();
    assert_eq!(reload.policy, RoutingPolicy::Prefix);
    assert!(reload.shared_selene);
    assert_eq!(reload.max_prefix_imbalance, Some(4));
    assert_eq!(reload.prefill_busy_threshold, 2048);
    assert_eq!(reload.unhealthy_threshold, 5);
    assert_eq!(reload.aliases.len(), 1);
    assert_eq!(reload.aliases[0].alias, "cli-alias");

    // Token file loader trims whitespace and rejects empty files.
    let tok_path = std::env::temp_dir().join(format!("iris-tok-test-{}.txt", std::process::id()));
    std::fs::write(&tok_path, "  my-secret-token\r\n").unwrap();
    assert_eq!(load_admin_token_file(&tok_path).unwrap(), "my-secret-token");
    std::fs::write(&tok_path, "   \n").unwrap();
    assert!(load_admin_token_file(&tok_path).is_err());
    let _ = std::fs::remove_file(&tok_path);

    // Sub-50us TTFT still reports 0.1ms (never 0.0 / "—") once window_samples > 0.
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    router.observe_ttft(Duration::from_micros(20));
    let summary = router.ttft_summary();
    assert_eq!(summary.window_samples, 1);
    assert_eq!(summary.p50_ms, 0.1);
    assert_eq!(summary.p95_ms, 0.1);
    assert_eq!(
        router
            .unhealthy_threshold_atomic()
            .load(std::sync::atomic::Ordering::Acquire),
        3
    );
}

// ---------------------------------------------------------------------------
// v0.5.0: Restart prefix-clear, KV/reuse feedback, single-pass prefix Value, X-Request-Id
// ---------------------------------------------------------------------------

#[test]
fn extract_request_prefix_from_value_matches_bytes_bit_for_bit() {
    let base64_img = format!("data:image/png;base64,{}", "Z".repeat(64 * 1024));
    let payloads = [
        serde_json::json!({
            "model": "chat-model",
            "reasoning": {"effort": "high"},
            "tools": [{"type": "function", "function": {"name": "calc", "parameters": {"b": 2, "a": 1}}}],
            "core_parameters": {"enable_thinking": true, "steering_scale": 0.75},
            "messages": [
                {"role": "system", "content": "System prompt ".repeat(40)},
                {"role": "user", "content": [
                    {"type": "text", "text": "Analyze this chart."},
                    {"type": "image_url", "image_url": {"url": base64_img, "detail": "high"}}
                ]}
            ]
        }),
        serde_json::json!({
            "model": "comp-model",
            "prompt": "P".repeat(900)
        }),
        serde_json::json!({
            "model": "resp-model",
            "instructions": "Be exact.",
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "R".repeat(700)}]}]
        }),
    ];

    for val in &payloads {
        let bytes = serde_json::to_vec(val).unwrap();
        let from_bytes = extract_request_prefix(&bytes);
        let from_val = extract_request_prefix_from_value(val);
        assert_eq!(from_val, from_bytes);
        assert!(from_val.has_prefix());
    }

    // Single-pass prepare_alias_request matches re-parsing prepared.body for single & multi-target aliases.
    let aliases = vec![
        parse_model_alias("single=Real-Model?enable_thinking=true").unwrap(),
        parse_model_alias("multi=Model-A|Model-B?steering_scale=1.0").unwrap(),
    ];
    for alias_name in ["single", "multi"] {
        let req = serde_json::to_vec(&serde_json::json!({
            "model": alias_name,
            "messages": [
                {"role": "system", "content": "Shared system context ".repeat(30)},
                {"role": "user", "content": "Hello"}
            ]
        }))
        .unwrap();
        let prepared = prepare_alias_request(&req, &aliases).expect("alias should match");
        assert_eq!(
            prepared.prefix_analysis,
            extract_request_prefix(&prepared.body)
        );
    }

    // Non-OpenAI field shapes (e.g. embeddings arrays / boolean reasoning) still preserve model.
    let emb_req = serde_json::to_vec(&serde_json::json!({
        "model": "single",
        "reasoning": true,
        "input": [[1, 2, 3]]
    }))
    .unwrap();
    let emb_prep = prepare_alias_request(&emb_req, &aliases).expect("alias should match");
    assert_eq!(
        emb_prep.prefix_analysis.model.as_deref(),
        Some("Real-Model")
    );
}

#[test]
fn backend_restart_detection_survives_outage_and_clears_warm_prefix() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "K".repeat(700)
        }))
        .unwrap(),
    );

    // Warm prefix onto both backends.
    let l0 = router.acquire(Some(req.clone()), 0).unwrap();
    l0.mark_first_byte();
    l0.mark_completed();
    drop(l0);
    let l1 = router.acquire(Some(req.clone()), 1u64 << 0).unwrap();
    l1.mark_first_byte();
    l1.mark_completed();
    drop(l1);
    assert!(router.prefix_index().match_backends(&req, 2)[0].matched_blocks > 0);
    assert!(router.prefix_index().match_backends(&req, 2)[1].matched_blocks > 0);

    let t0 = Instant::now();
    let prom_up = "\
flare_active_requests 0
flare_uptime_seconds 3600.0
flare_cache_reused_tokens_total 50000
flare_cache_lookups_total 200
flare_cache_hits_total 180
";
    let m1 = parse_flare_metrics(prom_up);
    assert!((m1.uptime_seconds - 3600.0).abs() < 1e-6);

    let out1 = router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m1, 0, t0);
    assert!(!out1.restarted);

    // Simulate backend going down (mark_unhealthy_now) and restarting with uptime=2.0s.
    router.backends()[0].telemetry.mark_unhealthy_now();
    let mut m_restarted = m1.clone();
    m_restarted.uptime_seconds = 2.0;
    m_restarted.cache_reused_tokens_total = 0;
    m_restarted.cache_lookups_total = 0;
    m_restarted.cache_hits_total = 0;
    let out2 = router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_restarted, 0, t0 + Duration::from_secs(2));
    assert!(out2.restarted);
    assert_eq!(router.backends()[0].telemetry.snapshot().restarts_total, 1);

    router.on_backend_restarted(0);
    let matches = router.prefix_index().match_backends(&req, 2);
    assert_eq!(
        matches[0].matched_blocks, 0,
        "restarted backend 0 prefix must be cleared"
    );
    assert!(
        matches[1].matched_blocks > 0,
        "healthy peer 1 prefix must remain warm"
    );

    let prom = router.render_prometheus_metrics();
    assert!(prom.contains("iris_backend_restarts_total{backend=\"pair-a\"} 1\n"));
    assert!(prom.contains("iris_backend_restarts_total{backend=\"pair-b\"} 0\n"));

    // Counter-only restart (without uptime metric) is also detected (cache OR token counters).
    let m_cnt1 = FlareMetrics {
        scraped: true,
        cache_reused_tokens_total: 40_000,
        cache_lookups_total: 100,
        cache_hits_total: 90,
        generated_tokens_total: 5_000,
        prefill_tokens_total: 20_000,
        ..Default::default()
    };
    let mut m_cnt2 = m_cnt1.clone();
    m_cnt2.generated_tokens_total = 10;
    let b1_telem = &router.backends()[1].telemetry;
    assert!(
        !b1_telem
            .update_flare_metrics_with_outcome_at(&m_cnt1, 0, t0)
            .restarted
    );
    assert!(
        b1_telem
            .update_flare_metrics_with_outcome_at(&m_cnt2, 0, t0 + Duration::from_secs(1))
            .restarted
    );

    // Out-of-order concurrent scrape (older scrape_seq finishing after newer scrape_seq)
    // must be ignored as stale without triggering a false-positive restart.
    let seq_old = b1_telem.begin_scrape();
    let seq_new = b1_telem.begin_scrape();
    let mut m_newer = m_cnt2.clone();
    m_newer.generated_tokens_total = 200;
    let out_new = b1_telem.update_flare_metrics_with_seq_at(
        &m_newer,
        0,
        seq_new,
        t0 + Duration::from_secs(2),
    );
    assert!(!out_new.stale && !out_new.restarted);
    let out_stale =
        b1_telem.update_flare_metrics_with_seq_at(&m_cnt2, 0, seq_old, t0 + Duration::from_secs(3));
    assert!(out_stale.stale);
    assert!(!out_stale.restarted);
    assert_eq!(b1_telem.restarts_total(), 1);

    // Fast restart (<5s uptime, including observed flare_uptime_seconds 0) is detected immediately.
    let m_fast_up = parse_flare_metrics("flare_active_requests 0\nflare_uptime_seconds 3.0\n");
    let m_fast_zero = parse_flare_metrics("flare_active_requests 0\nflare_uptime_seconds 0.0\n");
    assert!(m_fast_zero.uptime_observed);
    let fast_telem = iris::metrics::AtomicTelemetry::new();
    assert!(
        !fast_telem
            .update_flare_metrics_with_outcome_at(&m_fast_up, 0, t0)
            .restarted
    );
    assert!(
        fast_telem
            .update_flare_metrics_with_outcome_at(&m_fast_zero, 0, t0 + Duration::from_secs(1))
            .restarted
    );

    // Outage recovery WITHOUT restart must not trigger false restart or eviction pressure.
    let rec_telem = iris::metrics::AtomicTelemetry::new();
    let m_pre_outage = FlareMetrics {
        scraped: true,
        uptime_seconds: 600.0,
        kv_cache_usage_ratio: 0.40,
        total_kv_tokens: 1_000_000,
        cached_kv_tokens: 500_000,
        generated_tokens_total: 10_000,
        ..Default::default()
    };
    rec_telem.update_flare_metrics_with_outcome_at(&m_pre_outage, 0, t0);
    rec_telem.mark_unhealthy_now();
    let m_post_outage = FlareMetrics {
        scraped: true,
        uptime_seconds: 660.0,
        kv_cache_usage_ratio: 0.92,
        total_kv_tokens: 1_000_000,
        cached_kv_tokens: 200_000,
        generated_tokens_total: 10_600,
        ..Default::default()
    };
    let rec_out = rec_telem.update_flare_metrics_with_outcome_at(
        &m_post_outage,
        0,
        t0 + Duration::from_secs(60),
    );
    assert!(!rec_out.restarted);
    let rec_snap = rec_telem.snapshot();
    assert!(!rec_snap.kv_eviction_pressure);
    assert_eq!(rec_snap.decode_tok_per_sec, 0.0);
}

#[test]
fn adaptive_kv_eviction_pressure_tracks_reuse_rate_and_relaxes_stickiness() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "prompt": "E".repeat(600)
        }))
        .unwrap(),
    );

    // Warm prefix on backend 0.
    let l0 = router.acquire(Some(req.clone()), 0).unwrap();
    assert_eq!(l0.backend_idx(), 0);
    l0.mark_first_byte();
    l0.mark_completed();
    drop(l0);

    let t0 = Instant::now();
    // Baseline scrape: healthy KV usage, 500K cached tokens.
    let m0 = FlareMetrics {
        scraped: true,
        free_request_slots: 16,
        kv_cache_usage_ratio: 0.45,
        total_kv_tokens: 1_000_000,
        cached_kv_tokens: 500_000,
        cache_reused_tokens_total: 10_000,
        cache_lookups_total: 100,
        cache_hits_total: 90,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m0, 0, t0);
    router.backends()[1]
        .telemetry
        .update_flare_metrics_with_outcome_at(
            &FlareMetrics {
                scraped: true,
                free_request_slots: 16,
                kv_cache_usage_ratio: 0.05,
                total_kv_tokens: 1_000_000,
                cached_kv_tokens: 50_000,
                ..Default::default()
            },
            0,
            t0,
        );

    // Backend 0 enters KV eviction thrash: 95% KV usage + cached tokens shrinking + low recent hit rate.
    let m_thrash = FlareMetrics {
        scraped: true,
        free_request_slots: 16,
        kv_cache_usage_ratio: 0.95,
        total_kv_tokens: 1_000_000,
        cached_kv_tokens: 200_000,
        cache_reused_tokens_total: 15_000,
        cache_lookups_total: 110,
        cache_hits_total: 91,
        ..Default::default()
    };
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_thrash, 0, t0 + Duration::from_secs(1));

    let snap0 = router.backends()[0].telemetry.snapshot();
    assert!(snap0.kv_eviction_pressure);
    assert!((snap0.reused_tok_per_sec - 5000.0).abs() < 10.0);
    assert!((snap0.recent_cache_hit_ratio.unwrap() - 0.10).abs() < 1e-6);

    // Scaled-down prefix credit + high KV cliff lets idle backend 1 absorb the request.
    let next = router.acquire(Some(req), 0).unwrap();
    assert_eq!(next.backend_idx(), 1);
    next.mark_completed();
    drop(next);

    let status = router.status_json();
    assert_eq!(status["backends"][0]["kv_eviction_pressure"], true);
    assert!(status["total_reused_tok_per_sec"].as_f64().unwrap() >= 4900.0);

    // Exhausted cache (cached=0, free<4096) at >90% KV holds pressure across consecutive ticks
    // without flapping, and clears immediately when KV drops below 85%.
    let mut m_empty = m_thrash.clone();
    m_empty.cached_kv_tokens = 0;
    m_empty.free_kv_tokens = 1_024;
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_empty, 0, t0 + Duration::from_secs(2));
    assert!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .kv_eviction_pressure
    );
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_empty, 0, t0 + Duration::from_secs(3));
    assert!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .kv_eviction_pressure
    );

    let mut m_cool = m_empty.clone();
    m_cool.kv_cache_usage_ratio = 0.70;
    m_cool.free_kv_tokens = 300_000;
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_cool, 0, t0 + Duration::from_secs(4));
    assert!(
        !router.backends()[0]
            .telemetry
            .snapshot()
            .kv_eviction_pressure
    );

    // Stale recent_cache_hit_ratio expires after 30s of zero lookups.
    router.backends()[0]
        .telemetry
        .update_flare_metrics_with_outcome_at(&m_cool, 0, t0 + Duration::from_secs(40));
    assert_eq!(
        router.backends()[0]
            .telemetry
            .snapshot()
            .recent_cache_hit_ratio,
        None
    );

    // Healthy 92% KV with 95% cache hit rate & normal page promotion does NOT false-positive,
    // and a single cold prompt (delta_lookups=1) does not snap recent_cache_hit_ratio to 0%.
    let healthy_telem = iris::metrics::AtomicTelemetry::new();
    let m_h0 = FlareMetrics {
        scraped: true,
        kv_cache_usage_ratio: 0.91,
        total_kv_tokens: 1_000_000,
        cached_kv_tokens: 500_000,
        free_kv_tokens: 90_000,
        cache_lookups_total: 100,
        cache_hits_total: 95,
        ..Default::default()
    };
    healthy_telem.update_flare_metrics_with_outcome_at(&m_h0, 0, t0);
    let m_h1 = FlareMetrics {
        kv_cache_usage_ratio: 0.92,
        cached_kv_tokens: 460_000, // 8% drop from cache hits promoting cached -> active pages
        cache_lookups_total: 120,
        cache_hits_total: 114, // 95% hit rate
        ..m_h0.clone()
    };
    healthy_telem.update_flare_metrics_with_outcome_at(&m_h1, 0, t0 + Duration::from_secs(1));
    assert!(!healthy_telem.snapshot().kv_eviction_pressure);
    let m_h2 = FlareMetrics {
        cache_lookups_total: 121, // single cold miss buffered (< 3 lookups)
        cache_hits_total: 114,
        ..m_h1.clone()
    };
    healthy_telem.update_flare_metrics_with_outcome_at(&m_h2, 0, t0 + Duration::from_secs(2));
    assert!(healthy_telem.snapshot().recent_cache_hit_ratio.unwrap() >= 0.90);
    assert!(!healthy_telem.snapshot().kv_eviction_pressure);
}

#[test]
fn request_id_resolution_preserves_valid_and_replaces_invalid() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    let state = ProxyState::new(router, ProxyConfig::default());

    let empty = http::HeaderMap::new();
    let gen1 = state.resolve_request_id(&empty);
    let gen2 = state.resolve_request_id(&empty);
    assert!(gen1.starts_with("iris-"));
    assert_ne!(gen1, gen2);

    let mut valid = http::HeaderMap::new();
    valid.insert(HEADER_REQUEST_ID, "trace-req_01.abc".parse().unwrap());
    assert_eq!(state.resolve_request_id(&valid), "trace-req_01.abc");

    let mut bad_space = http::HeaderMap::new();
    bad_space.insert(HEADER_REQUEST_ID, "bad id with spaces".parse().unwrap());
    assert!(state.resolve_request_id(&bad_space).starts_with("iris-"));

    let mut too_long = http::HeaderMap::new();
    too_long.insert(HEADER_REQUEST_ID, "a".repeat(200).parse().unwrap());
    assert!(state.resolve_request_id(&too_long).starts_with("iris-"));

    // Ambiguous duplicate x-request-id headers must be replaced with a fresh iris-* ID.
    let mut dup = http::HeaderMap::new();
    dup.append(HEADER_REQUEST_ID, "trace-a".parse().unwrap());
    dup.append(HEADER_REQUEST_ID, "trace-b".parse().unwrap());
    assert!(state.resolve_request_id(&dup).starts_with("iris-"));

    // Router::new normalizes trailing slashes and rejects malformed backend URLs directly.
    let normalized = Router::new(
        vec![BackendSpec {
            id: "b0".to_owned(),
            url: "http://192.0.2.1:8000/".to_owned(),
            weight: 1.0,
            draining: false,
            reserve: 0,
            soft_cap: 0,
        }],
        RouterConfig::default(),
    )
    .expect("trailing slash should normalize");
    assert_eq!(normalized.backends()[0].url, "http://192.0.2.1:8000");

    let bad_url = Router::new(
        vec![BackendSpec {
            id: "b0".to_owned(),
            url: "192.0.2.1:8000".to_owned(),
            weight: 1.0,
            draining: false,
            reserve: 0,
            soft_cap: 0,
        }],
        RouterConfig::default(),
    );
    assert!(bad_url.is_err());
}

#[test]
fn response_pin_lru_validation_eviction_and_backend_isolation() {
    use iris::prefix::{
        MAX_RESPONSE_ID_LEN, ResponsePinIndex, extract_request_prefix_from_value,
        is_valid_response_id,
    };

    assert!(is_valid_response_id("resp_01abc-DEF.2:3"));
    assert!(!is_valid_response_id(""));
    assert!(!is_valid_response_id("."));
    assert!(!is_valid_response_id(".."));
    assert!(!is_valid_response_id("resp/1"));
    assert!(!is_valid_response_id("resp\\1"));
    assert!(!is_valid_response_id("resp?a=1"));
    assert!(!is_valid_response_id("resp#frag"));
    assert!(!is_valid_response_id("resp%201"));
    assert!(!is_valid_response_id("resp;1"));
    assert!(!is_valid_response_id("resp 1"));
    assert!(!is_valid_response_id(&"r".repeat(MAX_RESPONSE_ID_LEN + 1)));
    assert!(is_valid_response_id(&"r".repeat(MAX_RESPONSE_ID_LEN)));

    // Capacity 1 edge case: eviction & replacement work without panic.
    let cap1 = ResponsePinIndex::new(1);
    assert_eq!(cap1.capacity(), 1);
    cap1.insert("resp_a", 0);
    assert_eq!(cap1.get("resp_a"), Some(0));
    cap1.insert("resp_b", 1);
    assert_eq!(cap1.len(), 1);
    assert_eq!(cap1.get("resp_a"), None);
    assert_eq!(cap1.get("resp_b"), Some(1));

    // LRU promotion on get(), update in-place, remove(), and clear_backend() isolation.
    let pins = ResponsePinIndex::new(3);
    pins.insert("resp_1", 0);
    pins.insert("resp_2", 1);
    pins.insert("resp_3", 0);
    // Touch resp_1 so resp_2 becomes the LRU victim.
    assert_eq!(pins.get("resp_1"), Some(0));
    pins.insert("resp_4", 1);
    assert_eq!(pins.len(), 3);
    assert_eq!(pins.get("resp_2"), None);
    assert_eq!(pins.get("resp_1"), Some(0));
    assert_eq!(pins.get("resp_3"), Some(0));
    assert_eq!(pins.get("resp_4"), Some(1));

    // Updating an existing key reassigns backend ownership and promotes it to MRU.
    pins.insert("resp_3", 1);
    assert_eq!(pins.len(), 3);
    assert_eq!(pins.get("resp_3"), Some(1));
    // Re-touch resp_4 so resp_1 becomes the LRU victim; inserting resp_5 evicts resp_1.
    assert_eq!(pins.get("resp_4"), Some(1));
    pins.insert("resp_5", 0);
    assert_eq!(pins.get("resp_1"), None);
    assert_eq!(pins.get("resp_3"), Some(1));
    assert_eq!(pins.get("resp_4"), Some(1));
    assert_eq!(pins.get("resp_5"), Some(0));

    // Clear only backend 0; backend 1's pins remain intact.
    pins.clear_backend(0);
    assert_eq!(pins.len(), 2);
    assert_eq!(pins.get("resp_5"), None);
    assert_eq!(pins.get("resp_3"), Some(1));
    assert_eq!(pins.get("resp_4"), Some(1));

    // Remove frees slot cleanly and rejects repeated removal.
    assert!(pins.remove("resp_3"));
    assert!(pins.remove("resp_4"));
    assert!(!pins.remove("resp_4"));
    assert!(pins.is_empty());

    // Re-inserting after clear/remove reuses free-list slots up to capacity.
    for i in 0..5 {
        pins.insert(&format!("resp_reuse_{i}"), i % 2);
    }
    assert_eq!(pins.len(), 3);

    // `extract_request_prefix` and `extract_request_prefix_from_value` extract identical
    // `previous_response_id` across all malformed JSON types AND object-valued `output`
    // items (`computer_call_output`).
    let raw_ok = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk",
        "previous_response_id": "  resp_chain_42  ",
        "input": "continue"
    }))
    .unwrap();
    let val_ok: serde_json::Value = serde_json::from_slice(&raw_ok).unwrap();
    let a_raw = extract_request_prefix(&raw_ok);
    let a_val = extract_request_prefix_from_value(&val_ok);
    assert_eq!(a_raw, a_val);
    assert_eq!(a_raw.previous_response_id.as_deref(), Some("resp_chain_42"));

    for bad_val in [
        serde_json::Value::Null,
        serde_json::json!(true),
        serde_json::json!(12345),
        serde_json::json!(3.5),
        serde_json::json!(["resp_a"]),
        serde_json::json!({"id": "resp_a"}),
    ] {
        let raw_bad_type = serde_json::to_vec(&serde_json::json!({
            "model": "NemoChonk",
            "previous_response_id": bad_val,
            "input": "hello world"
        }))
        .unwrap();
        let val_bad: serde_json::Value = serde_json::from_slice(&raw_bad_type).unwrap();
        let b_raw = extract_request_prefix(&raw_bad_type);
        let b_val = extract_request_prefix_from_value(&val_bad);
        assert_eq!(b_raw, b_val);
        assert_eq!(b_raw.previous_response_id, None);
        assert!(b_raw.has_prefix());
    }

    // Object-valued `output` (OpenAI Responses `computer_call_output`) must preserve
    // `previous_response_id`, `model`, and exact parity with `extract_request_prefix_from_value`.
    let computer_call_raw = serde_json::to_vec(&serde_json::json!({
        "model": "NemoChonk",
        "previous_response_id": "resp_screen_9",
        "input": [
            {
                "type": "computer_call_output",
                "call_id": "call_1",
                "output": {
                    "type": "computer_screenshot",
                    "image_url": "data:image/png;base64,AAAA"
                }
            },
            {
                "role": "user",
                "content": "Click submit"
            }
        ]
    }))
    .unwrap();
    let computer_call_val: serde_json::Value = serde_json::from_slice(&computer_call_raw).unwrap();
    let cc_raw = extract_request_prefix(&computer_call_raw);
    let cc_val = extract_request_prefix_from_value(&computer_call_val);
    assert_eq!(cc_raw, cc_val);
    assert_eq!(cc_raw.model.as_deref(), Some("NemoChonk"));
    assert_eq!(
        cc_raw.previous_response_id.as_deref(),
        Some("resp_screen_9")
    );
    assert!(cc_raw.has_prefix());
}

#[test]
fn router_response_pin_routing_draining_and_restart_clearing() {
    let router = Router::new(two_specs(), RouterConfig::default()).unwrap();
    router.record_response_pin("resp_on_b1", 1);
    router.record_response_pin("resp_on_b0", 0);

    // Even when backend 1 has higher in-flight load, `previous_response_id` pins to backend 1.
    let busy_lease = router.acquire(None, 0).unwrap();
    let busy_lease2 = router.acquire(None, 0).unwrap();
    assert_eq!(busy_lease2.backend_idx(), 1);
    let follow_req = extract_request_prefix(
        &serde_json::to_vec(&serde_json::json!({
            "model": "m",
            "previous_response_id": "resp_on_b1",
            "input": "next turn"
        }))
        .unwrap(),
    );
    let pinned = router.acquire(Some(follow_req.clone()), 0).unwrap();
    assert_eq!(pinned.backend_idx(), 1);
    assert_eq!(pinned.reason(), RouteReason::ResponsePin);
    pinned.mark_completed();
    drop(pinned);
    busy_lease.mark_completed();
    busy_lease2.mark_completed();
    drop(busy_lease);
    drop(busy_lease2);

    // Draining backend 1 stops new POST `previous_response_id` pinning (falls back to b0),
    // while `acquire_for_response_id` (GET/DELETE/cancel) still reaches live draining b1.
    router.set_backend_draining("pair-b", true, false).unwrap();
    let post_while_draining = router.acquire(Some(follow_req), 0).unwrap();
    assert_eq!(post_while_draining.backend_idx(), 0);
    assert_ne!(post_while_draining.reason(), RouteReason::ResponsePin);
    post_while_draining.mark_completed();
    drop(post_while_draining);

    let get_while_draining = router.acquire_for_response_id("resp_on_b1", 0).unwrap();
    assert_eq!(get_while_draining.backend_idx(), 1);
    assert_eq!(get_while_draining.reason(), RouteReason::ResponsePin);
    get_while_draining.mark_completed();
    drop(get_while_draining);

    // Restarting backend 1 clears backend 1's response pin while keeping backend 0's pin.
    router.set_backend_draining("pair-b", false, false).unwrap();
    router.on_backend_restarted(1);
    assert_eq!(router.response_pins().get("resp_on_b1"), None);
    assert_eq!(router.response_pins().get("resp_on_b0"), Some(0));

    // Metrics & status expose response-pin counters and LRU gauges.
    let status = router.status_json();
    assert_eq!(status["total_response_pins"], 2);
    assert_eq!(status["response_pin_lru_entries"], 1);
    let prom = router.render_prometheus_metrics();
    assert!(prom.contains("iris_requests_total{backend=\"pair-b\",reason=\"response-pin\"} 2\n"));
    assert!(prom.contains("iris_response_pins_total{backend=\"pair-b\"} 2\n"));
    assert!(prom.contains("iris_response_pin_lru_entries 1\n"));
}
