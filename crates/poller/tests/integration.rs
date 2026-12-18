/// Integration tests for the full poll → evaluate → notify pipeline.
///
/// These tests spin up two wiremock servers:
///   - a mock Horizon server (transactions + operations endpoints)
///   - a mock webhook receiver
///
/// They then either call the public `run()` entry-point or drive the evaluate /
/// notify helpers directly to verify end-to-end behaviour without touching the
/// real Stellar network.
mod helpers;

use reqwest::Client;
use std::time::Duration;

use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use txwatch_config::{AlertRule, AppConfig};
use txwatch_rules::{evaluate, EnrichedTransaction};

// ── Tests ─────────────────────────────────────────────────────────────────────

/// `run()` polling loop: fires exactly one webhook for the single transaction
/// returned on the first poll cycle, then gets empty pages on subsequent cycles.
#[tokio::test]
async fn run_polls_once_and_fires_webhook() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("run001", "500", true)),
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
        .and(path("/transactions/run001/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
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
    // MockServer drop verifies that exactly 1 webhook was received.
}

#[tokio::test]
async fn poll_includes_fee_charged_and_fires_high_fee_rule() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash":         "fee_tx_poll",
                    "created_at":   "2024-06-01T10:00:00Z",
                    "successful":   true,
                    "paging_token": "1",
                    "fee_charged":  "50000",
                    "envelope_xdr": null,
                    "result_xdr":   null
                }]
            }
        })))
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    // Later poll cycles see no new transactions, so the single webhook is the only delivery.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path("/transactions/fee_tx_poll/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(&format!("{}/hook", receiver.uri()), vec![
        AlertRule::HighFee { threshold_stroops: 10_000, threshold_xlm: None },
    ]);
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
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
}

#[tokio::test]
async fn cursor_file_is_loaded_and_used_for_initial_cursor() {
    use std::fs::OpenOptions;
    use std::io::Write;

    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // Expect the poll request to include cursor=100 (the persisted value).
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions.*cursor=100.*"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    let mut contract = helpers::contract(&format!("{}/hook", receiver.uri()), vec![AlertRule::AnyTransaction]);
    contract.test_horizon_base_url = Some(horizon.uri());

    let tmp = std::env::temp_dir().join("txwatch_test_cursor_integration.json");
    let mapping = serde_json::json!({ contract.contract_id.clone(): "100" });
    let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp).unwrap();
    write!(f, "{}", mapping).unwrap();

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: Some(tmp.to_string_lossy().to_string()),
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;
    let _ = std::fs::remove_file(&tmp);
}

/// AnyTransaction rule fires and webhook is called exactly once.
#[tokio::test]
async fn any_transaction_fires_webhook() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("hash001", "100", true)),
        )
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path("/transactions/hash001/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client   = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );

    let url = format!(
        "{}/accounts/{}/transactions?cursor=now&order=asc&limit=200",
        horizon.uri(),
        contract.contract_id
    );

    #[derive(serde::Deserialize)]
    struct Page { _embedded: Emb }
    #[derive(serde::Deserialize)]
    struct Emb  { records: Vec<txwatch_rules::HorizonTransaction> }

    let page: Page = client.get(&url).send().await.unwrap().json().await.unwrap();
    let records = page._embedded.records;
    assert_eq!(records.len(), 1);

    for raw in records {
        let ops_url = format!("{}/transactions/{}/operations", horizon.uri(), raw.hash);
        let _ = client.get(&ops_url).send().await.unwrap().bytes().await.unwrap();

        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        let payloads = evaluate(
            &contract.label,
            &contract.contract_id,
            &contract.network,
            &horizon.uri(),
            "https://stellar.expert/explorer/testnet",
            &contract.rules,
            &enriched,
        );
        assert_eq!(payloads.len(), 1);

        for payload in &payloads {
            txwatch_notifier::send_webhook(&client, &contract.webhook_url, payload, None, helpers::shutdown_rx())
                .await
                .unwrap();
        }
    }
}

/// TransactionFailed rule fires only for failed transactions.
#[tokio::test]
async fn transaction_failed_rule_fires_only_on_failure() {
    let receiver = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client   = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::TransactionFailed],
    );

    let txs = vec![
        EnrichedTransaction::from_horizon(
            txwatch_rules::HorizonTransaction {
                hash: "ok_tx".into(),
                created_at: "2024-06-01T10:00:00Z".into(),
                successful: true,
                paging_token: "1".into(),
                fee_charged: None,
                operation_count: None,
                envelope_xdr: None,
                result_xdr: None,
                memo_type: None,
                memo: None,
            },
            vec![], None, None,
        ).unwrap(),
        EnrichedTransaction::from_horizon(
            txwatch_rules::HorizonTransaction {
                hash: "fail_tx".into(),
                created_at: "2024-06-01T10:01:00Z".into(),
                successful: false,
                paging_token: "2".into(),
                fee_charged: None,
                operation_count: None,
                envelope_xdr: None,
                result_xdr: None,
                memo_type: None,
                memo: None,
            },
            vec![], None, None,
        ).unwrap(),
    ];

    for tx in &txs {
        let payloads = evaluate(
            &contract.label, &contract.contract_id,
            contract.network.as_str(),
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &contract.rules, tx,
        );
        for p in &payloads {
            txwatch_notifier::send_webhook(&client, &contract.webhook_url, p, None, helpers::shutdown_rx())
                .await
                .unwrap();
        }
    }
}

/// LargeTransfer rule fires when payment amount meets threshold.
#[tokio::test]
async fn large_transfer_fires_above_threshold() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client   = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::LargeTransfer { threshold_xlm: 5_000 }],
    );

    let tx = EnrichedTransaction::from_horizon(
        txwatch_rules::HorizonTransaction {
            hash: "big_tx".into(),
            created_at: "2024-06-01T10:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
        },
        vec![], Some(100_000_000_000), None,
    ).unwrap();

    let payloads = evaluate(
        &contract.label, &contract.contract_id,
        contract.network.as_str(),
        "https://horizon-testnet.stellar.org",
        "https://stellar.expert/explorer/testnet",
        &contract.rules, &tx,
    );
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].amount_xlm, Some(10_000));

    txwatch_notifier::send_webhook(&client, &contract.webhook_url, &payloads[0], None, helpers::shutdown_rx())
        .await
        .unwrap();
}

/// FunctionCalled rule fires only when the function name matches.
#[tokio::test]
async fn function_called_rule_fires_on_exact_match() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client   = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::FunctionCalled { function_name: "withdraw".into() }],
    );

    let txs = vec![
        EnrichedTransaction::from_horizon(
            txwatch_rules::HorizonTransaction {
                hash: "t1".into(),
                created_at: "2024-06-01T10:00:00Z".into(),
                successful: true,
                paging_token: "1".into(),
                fee_charged: None,
                operation_count: None,
                envelope_xdr: None,
                result_xdr: None,
                memo_type: None,
                memo: None,
            },
            vec!["deposit".into()], None, None,
        ).unwrap(),
        EnrichedTransaction::from_horizon(
            txwatch_rules::HorizonTransaction {
                hash: "t2".into(),
                created_at: "2024-06-01T10:01:00Z".into(),
                successful: true,
                paging_token: "2".into(),
                fee_charged: None,
                operation_count: None,
                envelope_xdr: None,
                result_xdr: None,
                memo_type: None,
                memo: None,
            },
            vec!["withdraw".into()], None, None,
        ).unwrap(),
    ];

    for tx in &txs {
        let payloads = evaluate(
            &contract.label, &contract.contract_id,
            contract.network.as_str(),
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &contract.rules, tx,
        );
        for p in &payloads {
            txwatch_notifier::send_webhook(&client, &contract.webhook_url, p, None, helpers::shutdown_rx())
                .await
                .unwrap();
        }
    }
}

/// Cursor advances so the same transaction is not processed twice.
/// Uses CursorMap (issue #254) directly.
#[test]
fn cursor_advances_after_each_transaction() {
    use txwatch_poller::CursorMap;
    use txwatch_config::{AlertRule, Network, WatchedContract};

    let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let contract = WatchedContract {
        label: "test".into(),
        contract_id: contract_id.into(),
        network: Network::Testnet,
        rules: vec![AlertRule::AnyTransaction],
        webhook_url: "https://example.com/hook".into(),
        webhook_secret: None,
        webhook_headers: Default::default(),
        horizon_url: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        tags: None,
        tls: None,
        webhook_tls_cert_pem: None,
        webhook_rule_filter: Vec::new(),
        webhook_compress: false,
        enabled: true,
        horizon_base_url_override: None,
        max_alerts_per_minute: None,
        cursor_alias: None,
    };

    let mut cursors = CursorMap::new_for_contracts(&[contract]);
    assert_eq!(cursors.get(contract_id), "now");

    for token in &["100", "200", "300"] {
        cursors.set(contract_id, token);
    }
    assert_eq!(cursors.get(contract_id), "300");
}

/// HighFee rule fires when fee_charged from Horizon response exceeds threshold.
#[tokio::test]
async fn high_fee_rule_fires_on_fee_charged() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash":         "fee_tx",
                    "created_at":   "2024-06-01T10:00:00Z",
                    "successful":   true,
                    "paging_token": "1",
                    "fee_charged":  "50000",
                    "envelope_xdr": null,
                    "result_xdr":   null
                }]
            }
        })))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path("/transactions/fee_tx/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client   = Client::new();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::HighFee { threshold_stroops: 10_000, threshold_xlm: None }],
    );

    let tx = EnrichedTransaction::from_horizon(
        txwatch_rules::HorizonTransaction {
            hash: "fee_tx".into(),
            created_at: "2024-06-01T10:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: Some("50000".into()),
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
        },
        vec![],
        None,
        None,
    )
    .unwrap();
        vec![], None, None,
    ).unwrap();

    let payloads = evaluate(
        &contract.label, &contract.contract_id,
        contract.network.as_str(),
        &horizon.uri(),
        "https://stellar.expert/explorer/testnet",
        &contract.rules, &tx,
    );
    assert_eq!(payloads.len(), 1);
    assert!(payloads[0].rule_triggered.contains("HighFee"));
    assert_eq!(payloads[0].fee_charged_stroops, Some(50_000));

    txwatch_notifier::send_webhook(&client, &contract.webhook_url, &payloads[0], None, helpers::shutdown_rx())
        .await
        .unwrap();
}

/// When run in dry-run mode, matched rules are logged but webhooks are not sent.
#[tokio::test]
async fn run_polls_once_and_skips_webhook_in_dry_run() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(helpers::tx_page("dryrun001", "500", true)),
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
        .and(path("/transactions/dryrun001/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Expect exactly 0 POSTs when dry-run is enabled.
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run_with(cfg, true)).await;
}

/// End-to-end: LargeTransfer poll fires webhook with correct payload,
/// and the cursor is advanced after the transaction is processed. (#issue 4)
#[tokio::test]
async fn large_transfer_poll_fires_webhook_and_advances_cursor() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // First request: one LargeTransfer tx
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("large_tx", "1", true)),
        )
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    // Second request (after cursor advance): empty page
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Operations: payment of 5000 XLM
    Mock::given(method("GET"))
        .and(path("/transactions/large_tx/operations"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(helpers::payment_ops_page("5000.0000000")),
        )
        .mount(&horizon)
        .await;

    // Webhook receiver: expect exactly 1 POST
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::LargeTransfer { threshold_xlm: 1_000 }],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        cursor_file: None,
        contracts: vec![contract],
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    // Assert webhook received correct payload
    let webhook_requests = receiver.received_requests().await.unwrap();
    assert_eq!(webhook_requests.len(), 1, "expected exactly one webhook POST");

    let body: serde_json::Value =
        serde_json::from_slice(&webhook_requests[0].body).expect("webhook body is JSON");
    assert_eq!(body["rule_type"].as_str(),     Some("LargeTransfer"));
    assert_eq!(body["rule_triggered"].as_str(), Some("LargeTransfer(>=1000XLM)"));
    assert_eq!(body["amount_xlm"].as_u64(),    Some(5_000));

    // Assert cursor advanced: the second Horizon request should use cursor=1
    let horizon_requests = horizon.received_requests().await.unwrap();
    assert!(
        horizon_requests.iter().any(|r| r.url.as_str().contains("cursor=1")),
        "expected a Horizon request with cursor=1 after processing large_tx (paging_token=1)"
    );
}

/// horizon_link in webhook payloads always points to the canonical Horizon URL
/// even when polling against a mock server (test_horizon_base_url set). Closes #92.
#[tokio::test]
async fn horizon_link_uses_canonical_url_not_mock_server() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("link_tx", "1", true)),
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
        .and(path("/transactions/link_tx/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let canonical_base = txwatch_config::Network::Testnet.horizon_base_url();

    let cfg = AppConfig {
        include_suppressed_annotations: None,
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
    assert_eq!(requests.len(), 1, "expected exactly 1 webhook POST");

    let body: serde_json::Value =
        serde_json::from_slice(&requests[0].body).expect("webhook body is JSON");
    let horizon_link = body["horizon_link"].as_str().expect("horizon_link field present");

    assert!(
        horizon_link.starts_with(canonical_base),
        "horizon_link should start with '{}', got: {}",
        canonical_base, horizon_link
    );
    assert!(
        !horizon_link.starts_with("http://127.0.0.1"),
        "horizon_link must not point to mock server, got: {}",
        horizon_link
    );
}

/// Two contracts polled in the same cycle: both get their webhooks. Closes #36.
#[tokio::test]
async fn contracts_polled_concurrently() {
    const DELAY_MS: u64 = 300;

    let horizon1 = MockServer::start().await;
    let horizon2 = MockServer::start().await;
    let receiver = MockServer::start().await;

    for horizon in [&horizon1, &horizon2] {
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(helpers::tx_page("delayed_tx", "1", true))
                    .set_delay(Duration::from_millis(DELAY_MS)),
            )
            .up_to_n_times(1)
            .mount(horizon)
            .await;

        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
            .mount(horizon)
            .await;

        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
            .mount(horizon)
            .await;
    }

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&receiver)
        .await;

    let make_contract = |label: &str, horizon_uri: &str| {
        let mut c = helpers::contract(
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::AnyTransaction],
        );
        c.label = label.to_string();
        c.contract_id = if label == "A" {
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_string()
        } else {
            "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".to_string()
        };
        c.test_horizon_base_url = Some(horizon_uri.to_string());
        c
    };

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![
            make_contract("A", &horizon1.uri()),
            make_contract("B", &horizon2.uri()),
        ],
        cursor_file: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
    };

    let start   = std::time::Instant::now();
    let _       = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;
    let elapsed = start.elapsed();

    assert!(
        elapsed < Duration::from_millis(DELAY_MS * 18 / 10 + 300),
        "contracts should be polled concurrently; elapsed {:?} ≥ {:.0}ms",
        elapsed,
        DELAY_MS as f64 * 1.8 + 300.0,
    );
}

/// Issue #261: cursor_file is written atomically after each poll cycle.
/// After two poll cycles (one transaction returned, then empty), the cursor
/// file must exist and contain the latest paging token.
#[tokio::test]
async fn cursor_file_is_written_after_poll_cycle() {
    use std::time::Duration;

    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    // First poll returns one transaction with paging_token "999".
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("cursor_tx", "999", true)),
        )
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    // Subsequent polls return empty.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Operations endpoint (fallback, returns empty).
    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Webhook receiver.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![txwatch_config::AlertRule::AnyTransaction],
    );
    contract.horizon_base_url_override = Some(horizon.uri());
    let contract_id = contract.contract_id.clone();

    // Use a temp file for cursor persistence.
    let cursor_path = std::env::temp_dir()
        .join(format!("txwatch_cursor_test_{}.json", std::process::id()));
    let cursor_path_str = cursor_path.to_string_lossy().to_string();

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: Some(cursor_path_str.clone()),
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
    };

    // Run two poll cycles (1.5 s > 1 s interval means at least one full cycle).
    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    // Cursor file must exist and contain paging token "999".
    let raw = std::fs::read_to_string(&cursor_path)
        .expect("cursor_file should be written after poll cycle");
    let map: std::collections::HashMap<String, String> =
        serde_json::from_str(&raw).expect("cursor_file should be valid JSON");
    assert_eq!(
        map.get(&contract_id).map(String::as_str),
        Some("999"),
        "cursor_file should contain the latest paging token '999'"
    );

    // Cleanup.
    let _ = std::fs::remove_file(&cursor_path);
}

/// Issue #448: cursors must be keyed by `contract_id`, not `label`.
///
/// Builds a config where `label != contract_id`, persists a `cursor_file`,
/// and runs two poll cycles. The first cycle returns a transaction with a
/// known `paging_token`; the second cycle's Horizon request must carry
/// `cursor=<that token>` (not `cursor=now`), proving the cursor was read back
/// under the contract_id key.
#[tokio::test]
async fn cursor_is_read_back_by_contract_id_not_label() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // First poll returns one transaction with paging_token "777".
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(helpers::tx_page("label_tx", "777", true)),
        )
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    // Subsequent polls return empty.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    // Ensure label differs from contract_id.
    contract.label = "My Escrow Contract".to_string();
    contract.contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_string();
    contract.test_horizon_base_url = Some(horizon.uri());

    let cursor_path = std::env::temp_dir()
        .join(format!("txwatch_cursor_label_test_{}.json", std::process::id()));
    let cursor_path_str = cursor_path.to_string_lossy().to_string();
    let _ = std::fs::remove_file(&cursor_path);

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: Some(cursor_path_str.clone()),
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    // Run long enough for at least two poll cycles.
    let _ = tokio::time::timeout(Duration::from_millis(2500), txwatch_poller::run(cfg)).await;

    let horizon_requests = horizon.received_requests().await.unwrap();
    let tx_urls: Vec<String> = horizon_requests
        .iter()
        .filter(|r| r.url.path().contains("/transactions"))
        .map(|r| r.url.to_string())
        .collect();

    assert!(
        tx_urls.iter().any(|u| u.contains("cursor=777")),
        "expected a Horizon request with cursor=777 after processing label_tx \
         (paging_token=777); got: {:?}",
        tx_urls
    );

    // The persisted cursor file must be keyed by contract_id, not label.
    let raw = std::fs::read_to_string(&cursor_path)
        .expect("cursor_file should be written after poll cycle");
    let map: std::collections::HashMap<String, String> =
        serde_json::from_str(&raw).expect("cursor_file should be valid JSON");
    assert_eq!(
        map.get("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").map(String::as_str),
        Some("777"),
        "cursor_file should key the cursor by contract_id"
    );
    assert!(
        !map.contains_key("My Escrow Contract"),
        "cursor_file must not key the cursor by label"
    );

    let _ = std::fs::remove_file(&cursor_path);
}

/// Issue #374: after 3 consecutive Horizon failures the circuit breaker opens and
/// the contract is skipped for `2^failures` intervals, so no further Horizon
/// requests are made during the skip window.
#[tokio::test]
async fn circuit_breaker_skips_contract_after_consecutive_failures() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // Every Horizon transactions request fails with 503.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&horizon)
        .await;

    // No webhooks should ever be delivered.
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    // Run long enough for several poll cycles. Once the breaker opens after the
    // 3rd consecutive failure, the contract is skipped for 2^3 = 8 intervals,
    // so the total number of Horizon requests must stay small (bounded by the
    // failures needed to trip the breaker plus at most one in-flight request).
    let _ = tokio::time::timeout(Duration::from_millis(2500), txwatch_poller::run(cfg)).await;

    let horizon_requests = horizon.received_requests().await.unwrap();
    let tx_requests = horizon_requests
        .iter()
        .filter(|r| r.url.path().contains("/transactions"))
        .count();

    assert!(
        tx_requests <= 4,
        "circuit breaker should stop polling after 3 consecutive failures, \
         but saw {} Horizon transaction requests",
        tx_requests
    );
    assert!(
        tx_requests >= 3,
        "expected at least 3 Horizon requests before the breaker opens, saw {}",
        tx_requests
    );
}

/// Issue #555: a per-contract `horizon_url` override is honoured by the poller.
/// The contract points at a mock Horizon server via `horizon_url`; if the
/// override is used, the mock receives the transactions request.
#[tokio::test]
async fn per_contract_horizon_url_override_is_used() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    // Use the per-contract override (not the test-only field).
    contract.horizon_base_url_override = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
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

    let horizon_requests = horizon.received_requests().await.unwrap();
    assert!(
        horizon_requests
            .iter()
            .any(|r| r.url.path().contains("/transactions")),
        "expected the mock Horizon (per-contract horizon_url override) to receive a \
         transactions request, but saw none"
    );
}

/// Issue #374: the circuit breaker recovers once Horizon starts responding
/// successfully again, and polling resumes for the contract.
#[tokio::test]
async fn circuit_breaker_recovers_after_successful_response() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // First three requests fail with 503 to trip the breaker.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(3)
        .mount(&horizon)
        .await;

    // Subsequent requests succeed with an empty page.
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    // Run long enough to trip the breaker (3 failures), wait out the backoff
    // window, and observe a successful poll after recovery.
    let _ = tokio::time::timeout(Duration::from_millis(4000), txwatch_poller::run(cfg)).await;

    let horizon_requests = horizon.received_requests().await.unwrap();
    let tx_requests = horizon_requests
        .iter()
        .filter(|r| r.url.path().contains("/transactions"))
        .count();

    // More than the 3 failing requests means polling resumed after the breaker
    // opened, i.e. the contract recovered.
    assert!(
        tx_requests > 3,
        "expected polling to resume after recovery, but saw only {} Horizon requests",
        tx_requests
    );
}

/// Issue #543: a busy contract with a low `max_alerts_per_minute` must only
/// deliver the allowed number of webhooks; the rest are suppressed.
#[tokio::test]
async fn rate_limit_suppresses_excess_alerts() {
    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // A single page with 5 matching transactions.
    let records: Vec<serde_json::Value> = (0..5)
        .map(|i| {
            serde_json::json!({
                "hash":         format!("busy_tx_{}", i),
                "created_at":   "2024-06-01T10:00:00Z",
                "successful":   true,
                "paging_token": format!("{}", i + 1),
                "fee_charged":  "100",
                "envelope_xdr": null,
                "result_xdr":   null
            })
        })
        .collect();

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": records }
        })))
        .up_to_n_times(1)
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    // Only 2 webhooks may be delivered despite 5 matching transactions.
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());
    contract.max_alerts_per_minute = Some(2);

    let cfg = AppConfig {
        include_suppressed_annotations: None,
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
    assert_eq!(
        requests.len(),
        2,
        "rate limiter should deliver at most 2 webhooks, got {}",
        requests.len()
    );
}

/// Issue #547: when the primary label has no cursor entry but a `cursor_alias`
/// does, polling resumes from the aliased token instead of restarting at "now".
#[tokio::test]
async fn cursor_alias_fallback_resumes_from_aliased_token() {
    use std::fs::OpenOptions;
    use std::io::Write;

    let horizon  = MockServer::start().await;
    let receiver = MockServer::start().await;

    // Expect the poll request to include cursor=4242 (the aliased value).
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions.*cursor=4242.*"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());
    contract.label = "renamed-label".into();
    contract.cursor_alias = Some("old-label".into());

    let tmp = std::env::temp_dir().join(format!(
        "txwatch_test_cursor_alias_{}.json",
        std::process::id()
    ));
    // Cursor file only contains the old (aliased) label, not the new one.
    let mapping = serde_json::json!({ "old-label": "4242" });
    let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp).unwrap();
    write!(f, "{}", mapping).unwrap();

    let cfg = AppConfig {
        include_suppressed_annotations: None,
        poll_interval_seconds: 1,
        contracts: vec![contract],
        cursor_file: Some(tmp.to_string_lossy().to_string()),
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
    };

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    let horizon_requests = horizon.received_requests().await.unwrap();
    assert!(
        horizon_requests
            .iter()
            .any(|r| r.url.as_str().contains("cursor=4242")),
        "expected polling to resume from aliased cursor=4242, requests: {:?}",
        horizon_requests.iter().map(|r| r.url.as_str()).collect::<Vec<_>>()
    );
    assert!(
        !horizon_requests
            .iter()
            .any(|r| r.url.as_str().contains("cursor=now")),
        "polling must not restart from 'now' when an alias cursor exists"
    );

    let _ = std::fs::remove_file(&tmp);
}
