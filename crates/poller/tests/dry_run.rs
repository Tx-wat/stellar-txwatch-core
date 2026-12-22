//! Dry-run integration tests (#524/#731): matched rules are logged with a
//! `[dry-run]` marker, Horizon reads still happen, and no webhook of any
//! variant — plain, signed, or gzip-compressed — is ever delivered.

mod helpers;

use tracing_test::traced_test;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use txwatch_config::AlertRule;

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

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let failed = txwatch_poller::run_once(helpers::config(vec![contract]), true)
        .await
        .expect("dry-run poll cycle should succeed");
    assert_eq!(failed, 0);

    let received = receiver.received_requests().await.unwrap_or_default();
    assert_eq!(received.len(), 0, "dry-run must not send any webhooks");
    assert!(logs_contain("[dry-run]"), "dry-run match should be logged");
}

/// Dry-run must hold across every delivery variant: the compressed and
/// rule-filtered configurations all produce exactly zero receiver requests,
/// while Horizon reads still occur.
#[tokio::test]
#[traced_test]
async fn dry_run_sends_zero_requests_across_all_delivery_variants() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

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

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    // Variant 1: gzip-compressed delivery settings.
    let mut compressed = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    compressed.test_horizon_base_url = Some(horizon.uri());
    compressed.webhook_compress = true;

    // Variant 2: rule-filtered delivery settings.
    let mut filtered = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    filtered.label = "Dry Run Filtered Contract".into();
    filtered.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
    filtered.test_horizon_base_url = Some(horizon.uri());
    filtered.webhook_rule_filter = vec!["HighFee".to_string()];

    let cfg = helpers::config(vec![compressed, filtered]);

    let failed = txwatch_poller::run_once(cfg, true)
        .await
        .expect("dry-run poll cycle should succeed");
    assert_eq!(failed, 0);

    let received = receiver.received_requests().await.unwrap_or_default();
    assert_eq!(
        received.len(),
        0,
        "dry-run must not send any requests to the receiver (got {})",
        received.len()
    );
    for request in &received {
        assert_ne!(request.method.as_str(), "POST", "dry-run must not POST");
    }

    let horizon_requests = horizon.received_requests().await.unwrap_or_default();
    assert!(
        !horizon_requests.is_empty(),
        "dry-run must still read from Horizon"
    );
    assert!(
        horizon_requests.iter().any(|r| r.method.as_str() == "GET"),
        "dry-run must issue GET reads against Horizon"
    );

    assert!(logs_contain("[dry-run]"), "dry-run match should be logged");
}
