/// Cross-crate integration test (Issue #683) asserting the notifier's
/// contract headers on the *live* dispatch path: `txwatch-poller`'s full
/// poll → evaluate → notify loop, not `txwatch-notifier` unit tests in
/// isolation. This exercises the actual wiring between the poller and
/// notifier crates so a regression in either side's header-building logic
/// (or in how the poller invokes it) is caught here.
mod helpers;

use std::time::Duration;

use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use txwatch_config::{AlertRule, AppConfig};

/// Every webhook dispatched by the real poll loop must carry the notifier's
/// standard contract headers: `Content-Type: application/json`,
/// `X-TxWatch-Version`, and `X-TxWatch-Idempotency-Key`. Receivers build
/// dedup/retry logic on these, so a drop in header coverage on the live
/// dispatch path (as opposed to just the notifier crate's own unit tests)
/// would be a real breaking change for downstream integrators.
#[tokio::test]
async fn live_dispatch_includes_notifier_contract_headers() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("hdr_tx", "1", true)),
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
        .and(path("/transactions/hdr_tx/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract =
        helpers::contract(&format!("{}/hook", receiver.uri()), vec![AlertRule::AnyTransaction { name: None }]);
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1, "expected exactly one webhook POST on the live dispatch path");
    let req = &requests[0];

    let content_type = req
        .headers
        .get("content-type")
        .expect("live dispatch must set Content-Type");
    assert_eq!(content_type, "application/json");

    let version = req
        .headers
        .get("x-txwatch-version")
        .expect("live dispatch must set X-TxWatch-Version");
    assert!(!version.as_bytes().is_empty(), "X-TxWatch-Version must not be empty");

    let idempotency_key = req
        .headers
        .get("x-txwatch-idempotency-key")
        .expect("live dispatch must set X-TxWatch-Idempotency-Key");
    assert!(
        !idempotency_key.as_bytes().is_empty(),
        "X-TxWatch-Idempotency-Key must not be empty"
    );
}

/// When `webhook_secret` is configured, the live dispatch path must sign the
/// payload with `X-TxWatch-Signature: sha256=<hmac>` — not just the notifier
/// crate's own unit-tested `send_webhook_with_headers` helper in isolation.
#[tokio::test]
async fn live_dispatch_signs_payload_when_webhook_secret_configured() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("sig_tx", "1", true)),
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
        .and(path("/transactions/sig_tx/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract =
        helpers::contract(&format!("{}/hook", receiver.uri()), vec![AlertRule::AnyTransaction { name: None }]);
    contract.test_horizon_base_url = Some(horizon.uri());
    contract.webhook_secret = Some(txwatch_config::SecretString::new("test-secret"));

    let cfg = AppConfig {
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1, "expected exactly one webhook POST on the live dispatch path");
    let req = &requests[0];

    let signature = req
        .headers
        .get("x-txwatch-signature")
        .expect("live dispatch must sign the payload when webhook_secret is configured")
        .to_str()
        .expect("signature header must be valid UTF-8");
    assert!(
        signature.starts_with("sha256="),
        "signature header must be 'sha256=<hmac>', got: {signature}"
    );
    assert!(signature.len() > "sha256=".len(), "signature hash must not be empty");
}
