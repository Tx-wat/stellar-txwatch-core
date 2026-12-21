//! Integration tests for the full poll → evaluate → notify pipeline.
//!
//! Each test spins up wiremock doubles for the Horizon endpoints (transactions
//! and operations) plus a webhook receiver, then drives either the public
//! `run`/`run_with` entry points or the evaluate/notify helpers directly.

mod helpers;

use std::time::Duration;

use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use txwatch_config::{AlertRule, RuleEntry};
use txwatch_rules::{evaluate, EnrichedTransaction, HorizonTransaction};

fn horizon_tx(
    hash: &str,
    created_at: &str,
    successful: bool,
    paging_token: &str,
    fee_charged: Option<String>,
) -> HorizonTransaction {
    HorizonTransaction {
        hash: hash.into(),
        created_at: created_at.into(),
        successful,
        paging_token: paging_token.into(),
        fee_charged,
        operation_count: None,
        envelope_xdr: None,
        result_xdr: None,
        memo_type: None,
        memo: None,
        source_account: None,
        ledger: None,
    }
}

/// Mount the standard pair of Horizon mocks: one transactions page followed by
/// empty pages, plus an (empty) operations fallback endpoint.
async fn mount_horizon(horizon: &MockServer, page: serde_json::Value, ops_path: &'static str) {
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(page))
        .up_to_n_times(1)
        .mount(horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(ops_path))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(horizon)
        .await;
}

#[tokio::test]
async fn run_polls_once_and_fires_webhook() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    mount_horizon(&horizon, helpers::tx_page("run001", "500", true), "/transactions/run001/operations").await;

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

    let _ = tokio::time::timeout(
        Duration::from_millis(1500),
        txwatch_poller::run(helpers::config(vec![contract])),
    )
    .await;
}

#[tokio::test]
async fn poll_includes_fee_charged_and_fires_high_fee_rule() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    let page = serde_json::json!({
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
    });
    mount_horizon(&horizon, page, "/transactions/fee_tx_poll/operations").await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::HighFee { threshold_stroops: Some(10_000), threshold_xlm: None }],
    );
    contract.test_horizon_base_url = Some(horizon.uri());

    let _ = tokio::time::timeout(
        Duration::from_millis(1500),
        txwatch_poller::run(helpers::config(vec![contract])),
    )
    .await;
}

#[tokio::test]
async fn cursor_file_is_loaded_and_used_for_initial_cursor() {
    use std::io::Write;

    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.test_horizon_base_url = Some(horizon.uri());
    let contract_id = contract.contract_id.clone();

    let tmp = std::env::temp_dir().join("txwatch_test_cursor_integration.json");
    let mapping = serde_json::json!({ contract_id.clone(): "100" });
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)
        .unwrap();
    write!(f, "{}", mapping).unwrap();

    let mut cfg = helpers::config(vec![contract]);
    cfg.cursor_file = Some(tmp.to_string_lossy().to_string());

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    // The first Horizon request must resume from the persisted cursor value.
    let requests = horizon.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.url.as_str().contains("cursor=100")),
        "expected a Horizon request carrying cursor=100, got: {:?}",
        requests.iter().map(|r| r.url.as_str().to_string()).collect::<Vec<_>>()
    );
    let _ = std::fs::remove_file(&tmp);
}

#[tokio::test]
async fn any_transaction_fires_webhook() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );

    let tx = EnrichedTransaction::from_horizon(
        horizon_tx("hash001", "2024-06-01T10:00:00Z", true, "1", None),
        vec![],
        None,
        None,
    )
    .unwrap();

    let payloads = evaluate(
        &contract.label,
        &contract.contract_id,
        &contract.network,
        "https://horizon-testnet.stellar.org",
        "https://stellar.expert/explorer/testnet",
        &contract
            .rules
            .iter()
            .filter_map(|entry| match entry {
                RuleEntry::Inline(rule) => Some(rule.clone()),
                RuleEntry::Template(_) => None,
            })
            .collect::<Vec<_>>(),
        None,
        &tx,
    );
    assert_eq!(payloads.len(), 1);

    for payload in &payloads {
        txwatch_notifier::send_webhook(
            &client,
            &contract.webhook_url,
            payload,
            None,
            None,
            false,
            helpers::shutdown_rx(),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn transaction_failed_rule_fires_only_on_failure() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::TransactionFailed],
    );
    let rules: Vec<AlertRule> = contract
        .rules
        .iter()
        .filter_map(|entry| match entry {
            RuleEntry::Inline(rule) => Some(rule.clone()),
            RuleEntry::Template(_) => None,
        })
        .collect();

    let txs = vec![
        EnrichedTransaction::from_horizon(
            horizon_tx("ok_tx", "2024-06-01T10:00:00Z", true, "1", None),
            vec![],
            None,
            None,
        )
        .unwrap(),
        EnrichedTransaction::from_horizon(
            horizon_tx("fail_tx", "2024-06-01T10:01:00Z", false, "2", None),
            vec![],
            None,
            None,
        )
        .unwrap(),
    ];

    for tx in &txs {
        let payloads = evaluate(
            &contract.label,
            &contract.contract_id,
            &contract.network,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &rules,
            None,
            tx,
        );
        for payload in &payloads {
            txwatch_notifier::send_webhook(
                &client,
                &contract.webhook_url,
                payload,
                None,
                None,
                false,
                helpers::shutdown_rx(),
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn large_transfer_fires_above_threshold() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::LargeTransfer { threshold_xlm: Some(5_000), threshold_stroops: None }],
    );

    let tx = EnrichedTransaction::from_horizon(
        horizon_tx("big_tx", "2024-06-01T10:00:00Z", true, "1", None),
        vec![],
        Some(100_000_000_000),
        None,
    )
    .unwrap();

    let payloads = evaluate(
        &contract.label,
        &contract.contract_id,
        &contract.network,
        "https://horizon-testnet.stellar.org",
        "https://stellar.expert/explorer/testnet",
        &[AlertRule::LargeTransfer { threshold_xlm: Some(5_000), threshold_stroops: None }],
        None,
        &tx,
    );
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].amount_xlm, Some(10_000));

    txwatch_notifier::send_webhook(
        &client,
        &contract.webhook_url,
        &payloads[0],
        None,
        None,
        false,
        helpers::shutdown_rx(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn function_called_rule_fires_on_exact_match() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::FunctionCalled { function_name: "withdraw".into() }],
    );

    let txs = vec![
        (
            EnrichedTransaction::from_horizon(
                horizon_tx("t1", "2024-06-01T10:00:00Z", true, "1", None),
                vec!["deposit".into()],
                None,
                None,
            )
            .unwrap(),
            0,
        ),
        (
            EnrichedTransaction::from_horizon(
                horizon_tx("t2", "2024-06-01T10:01:00Z", true, "2", None),
                vec!["withdraw".into()],
                None,
                None,
            )
            .unwrap(),
            1,
        ),
    ];

    for (tx, expected) in &txs {
        let payloads = evaluate(
            &contract.label,
            &contract.contract_id,
            &contract.network,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &[AlertRule::FunctionCalled { function_name: "withdraw".into() }],
            None,
            tx,
        );
        assert_eq!(payloads.len(), *expected);
        for payload in &payloads {
            txwatch_notifier::send_webhook(
                &client,
                &contract.webhook_url,
                payload,
                None,
                None,
                false,
                helpers::shutdown_rx(),
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn high_fee_rule_fires_on_fee_charged() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let client = txwatch_notifier::build_client().unwrap();
    let contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::HighFee { threshold_stroops: Some(10_000), threshold_xlm: None }],
    );

    let tx = EnrichedTransaction::from_horizon(
        horizon_tx("fee_tx", "2024-06-01T10:00:00Z", true, "1", Some("50000".into())),
        vec![],
        None,
        None,
    )
    .unwrap();

    let payloads = evaluate(
        &contract.label,
        &contract.contract_id,
        &contract.network,
        "https://horizon-testnet.stellar.org",
        "https://stellar.expert/explorer/testnet",
        &[AlertRule::HighFee { threshold_stroops: Some(10_000), threshold_xlm: None }],
        None,
        &tx,
    );
    assert_eq!(payloads.len(), 1);
    assert!(payloads[0].rule_triggered.contains("HighFee"));
    assert_eq!(payloads[0].fee_charged_stroops, Some(50_000));

    txwatch_notifier::send_webhook(
        &client,
        &contract.webhook_url,
        &payloads[0],
        None,
        None,
        false,
        helpers::shutdown_rx(),
    )
    .await
    .unwrap();
}

/// End-to-end: LargeTransfer poll fires a webhook carrying the expected payload
/// fields, the cursor advances to the processed paging token, and every Horizon
/// transactions request uses the canonical parameter set (#704 acceptance).
#[tokio::test]
async fn large_transfer_poll_fires_webhook_and_advances_cursor() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::tx_page("large_tx", "1", true)))
        .up_to_n_times(1)
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::empty_page()))
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path("/transactions/large_tx/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(helpers::payment_ops_page("5000.0000000")))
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
        vec![AlertRule::LargeTransfer { threshold_xlm: Some(1_000), threshold_stroops: None }],
    );
    contract.test_horizon_base_url = Some(horizon.uri());
    let contract_id = contract.contract_id.clone();

    let cursor_path = std::env::temp_dir()
        .join(format!("txwatch_large_transfer_cursor_{}.json", std::process::id()));
    let mut cfg = helpers::config(vec![contract]);
    cfg.cursor_file = Some(cursor_path.to_string_lossy().to_string());

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    let webhook_requests = receiver.received_requests().await.unwrap();
    assert_eq!(webhook_requests.len(), 1, "expected exactly one webhook POST");

    let body: serde_json::Value =
        serde_json::from_slice(&webhook_requests[0].body).expect("webhook body is JSON");
    assert_eq!(body["rule_type"].as_str(), Some("LargeTransfer"));
    assert_eq!(body["rule_triggered"].as_str(), Some("LargeTransfer(>=1000XLM)"));
    assert_eq!(body["amount_xlm"].as_u64(), Some(5_000));

    let horizon_requests = horizon.received_requests().await.unwrap();
    assert!(
        horizon_requests
            .iter()
            .any(|r| r.url.as_str().contains("cursor=1")),
        "expected a Horizon request with cursor=1 after processing paging_token=1"
    );
    for request in &horizon_requests {
        let url = request.url.as_str();
        if !url.contains("/transactions?") {
            continue;
        }
        assert!(
            url.contains("join=operations")
                && url.contains("limit=200")
                && url.contains("order=asc"),
            "every transactions-page request must carry the canonical parameter set: {url}"
        );
    }

    let raw = std::fs::read_to_string(&cursor_path).expect("cursor file written");
    let map: std::collections::HashMap<String, String> =
        serde_json::from_str(&raw).expect("cursor file is valid JSON");
    assert_eq!(
        map.get(&contract_id).map(String::as_str),
        Some("1"),
        "cursor must be keyed by contract_id and advanced to the processed token"
    );
    let _ = std::fs::remove_file(&cursor_path);
}

/// `horizon_link` always points at the canonical network Horizon URL even when
/// polling a mock server (#92).
#[tokio::test]
async fn horizon_link_uses_canonical_url_not_mock_server() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    mount_horizon(&horizon, helpers::tx_page("link_tx", "1", true), "/transactions/link_tx/operations").await;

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

    let _ = tokio::time::timeout(
        Duration::from_millis(1500),
        txwatch_poller::run(helpers::config(vec![contract])),
    )
    .await;

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1, "expected exactly 1 webhook POST");

    let body: serde_json::Value =
        serde_json::from_slice(&requests[0].body).expect("webhook body is JSON");
    let horizon_link = body["horizon_link"].as_str().expect("horizon_link present");
    assert!(
        horizon_link.starts_with(canonical_base),
        "horizon_link should start with '{canonical_base}', got: {horizon_link}"
    );
    assert!(
        !horizon_link.starts_with("http://127.0.0.1"),
        "horizon_link must not point at the mock server, got: {horizon_link}"
    );
}

/// Multiple contracts in one cycle are each polled and each receive their own
/// webhook delivery (#36).
#[tokio::test]
async fn multiple_contracts_polled_within_one_cycle() {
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

    let cfg = helpers::config(vec![
        make_contract("A", &horizon1.uri()),
        make_contract("B", &horizon2.uri()),
    ]);

    let _ = tokio::time::timeout(Duration::from_millis(2500), txwatch_poller::run(cfg)).await;

    let received = receiver.received_requests().await.unwrap();
    assert_eq!(received.len(), 2, "both contracts must deliver their webhook");
}

/// The cursor file is persisted after a poll cycle and keyed by `contract_id`
/// rather than the human-readable label (#448).
#[tokio::test]
async fn cursor_file_is_written_after_poll_cycle() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    mount_horizon(&horizon, helpers::tx_page("cursor_tx", "999", true), "/transactions/cursor_tx/operations").await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let mut contract = helpers::contract(
        &format!("{}/hook", receiver.uri()),
        vec![AlertRule::AnyTransaction],
    );
    contract.label = "Labelled Differently From Id".into();
    contract.test_horizon_base_url = Some(horizon.uri());
    let contract_id = contract.contract_id.clone();

    let cursor_path = std::env::temp_dir()
        .join(format!("txwatch_cursor_cycle_{}.json", std::process::id()));

    let mut cfg = helpers::config(vec![contract]);
    cfg.cursor_file = Some(cursor_path.to_string_lossy().to_string());

    let _ = tokio::time::timeout(Duration::from_millis(1500), txwatch_poller::run(cfg)).await;

    let raw = std::fs::read_to_string(&cursor_path)
        .expect("cursor_file should be written after the poll cycle");
    let map: std::collections::HashMap<String, String> =
        serde_json::from_str(&raw).expect("cursor_file should be valid JSON");
    assert_eq!(
        map.get(&contract_id).map(String::as_str),
        Some("999"),
        "cursor_file must contain the latest paging token under the contract id"
    );
    assert!(
        !map.contains_key("Labelled Differently From Id"),
        "cursor_file must not be keyed by the contract label"
    );

    let _ = std::fs::remove_file(&cursor_path);
}
