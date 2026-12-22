//! Integration test for `--dry-run` (#524): matched rules are logged with a
//! `[dry-run]` marker, but no webhook is ever sent.

mod helpers;

use tracing_test::traced_test;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use txwatch_config::{AlertRule, AppConfig, WebhookConfig};

#[tokio::test]
#[traced_test]
async fn dry_run_logs_matches_but_sends_no_webhooks() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("dry001", "700", true)),
        )
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path("/transactions/dry001/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Any POST to the webhook receiver is a failure in dry-run mode.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction { name: None }],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    let failed = txwatch_poller::run_once(cfg, true)
        .await
        .expect("dry-run poll cycle should succeed");
    assert_eq!(failed, 0);

    let received = receiver.received_requests().await.unwrap_or_default();
    assert_eq!(received.len(), 0, "dry-run must not send any webhooks");
    assert!(logs_contain("[dry-run]"), "dry-run match should be logged");
}

/// Audit the dry-run guarantee across every delivery variant: signed,
/// compressed, batched, and multi-endpoint configurations must all produce
/// exactly zero receiver requests (no POSTs, no TLS handshakes), while
/// Horizon reads still occur.
#[tokio::test]
#[traced_test]
async fn dry_run_sends_zero_requests_across_all_delivery_variants() {
    let horizon = MockServer::start().await;
    let receiver_a = MockServer::start().await;
    let receiver_b = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("dry002", "700", true)),
        )
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path("/transactions/dry002/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Every receiver must observe exactly zero requests of any method.
    for receiver in [&receiver_a, &receiver_b] {
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(receiver)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(receiver)
            .await;
    }

    // Variant 1: signed + compressed + batched, single endpoint.
    let mut signed_compressed_batched = helpers::contract(
        &format!("{}/hook", receiver_a.uri()),
        vec![AlertRule::AnyTransaction { name: None }],
    );
    signed_compressed_batched.test_horizon_base_url = Some(horizon.uri());
    signed_compressed_batched.webhook = Some(WebhookConfig {
        url: format!("{}/hook", receiver_a.uri()),
        secret: Some("super-secret-signing-key".to_string()),
        compress: true,
        batch_size: Some(10),
        batch_window_ms: Some(100),
        ..Default::default()
    });

    // Variant 2: multi-endpoint fan-out (two receivers).
    let mut multi_endpoint = helpers::contract(
        &format!("{}/hook", receiver_a.uri()),
        vec![AlertRule::AnyTransaction { name: None }],
    );
    multi_endpoint.test_horizon_base_url = Some(horizon.uri());
    multi_endpoint.webhook = Some(WebhookConfig {
        url: format!("{}/hook", receiver_a.uri()),
        secret: Some("another-secret".to_string()),
        compress: true,
        batch_size: Some(5),
        batch_window_ms: Some(50),
        extra_urls: vec![format!("{}/hook", receiver_b.uri())],
        ..Default::default()
    });

    let cfg = AppConfig {
        poll_interval_seconds: 1,
        contracts: vec![signed_compressed_batched, multi_endpoint],
        cursor_file: None,
        max_alerts_per_cycle: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    let failed = txwatch_poller::run_once(cfg, true)
        .await
        .expect("dry-run poll cycle should succeed");
    assert_eq!(failed, 0);

    // Zero receiver requests across all delivery variants.
    for (name, receiver) in [("receiver_a", &receiver_a), ("receiver_b", &receiver_b)] {
        let received = receiver.received_requests().await.unwrap_or_default();
        assert_eq!(
            received.len(),
            0,
            "dry-run must not send any requests to {name} (got {} requests)",
            received.len()
        );
        for req in &received {
            assert_ne!(
                req.method.as_str(),
                "POST",
                "dry-run must not POST to {name}"
            );
        }
    }

    // Horizon reads must still occur in dry-run mode.
    let horizon_requests = horizon.received_requests().await.unwrap_or_default();
    assert!(
        !horizon_requests.is_empty(),
        "dry-run must still read from Horizon"
    );
    assert!(
        horizon_requests
            .iter()
            .any(|r| r.method.as_str() == "GET"),
        "dry-run must issue GET reads against Horizon"
    );

    assert!(logs_contain("[dry-run]"), "dry-run match should be logged");
}
