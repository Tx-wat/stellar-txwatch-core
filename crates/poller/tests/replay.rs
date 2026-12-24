//! Issue #706: `--from-beginning` replay must make deterministic decisions
//! across per-rule cooldowns, per-cycle caps, and TimeWindow rules evaluated
//! against historical transaction timestamps.

use std::time::Duration;

use tracing_test::traced_test;
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use txwatch_config::{AlertRule, AppConfig, Network, WatchedContract};

const CONTRACT_A: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTRACT_B: &str = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

fn record(hash: &str, token: usize, created_at: &str, successful: bool) -> serde_json::Value {
    serde_json::json!({
        "hash": hash,
        "created_at": created_at,
        "successful": successful,
        "paging_token": token.to_string(),
        "fee_charged": "100",
        "envelope_xdr": null,
        "result_xdr": null,
        "operations": [{ "type": "invoke_host_function", "function": "ping" }]
    })
}

fn page(records: Vec<serde_json::Value>) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(serde_json::json!({ "_embedded": { "records": records } }))
}

/// Contract A: Monday 10:00-16:00 UTC TimeWindow with cooldown suppression.
struct ReplayWindowContract;

impl Respond for ReplayWindowContract {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let url = request.url.as_str();
        if url.contains("cursor=0") {
            let mut records = Vec::with_capacity(200);
            // 197 transactions outside the 09:00-17:00 Monday window.
            for i in 1..=197 {
                records.push(record(
                    &format!("a_outside_{i}"),
                    i,
                    "2024-01-15T18:00:00Z",
                    true,
                ));
            }
            // One delivered alert at Monday 10:00, then two cooldown suppressions.
            records.push(record("a_delivered", 198, "2024-01-15T10:00:00Z", true));
            records.push(record("a_cooldown_1", 199, "2024-01-15T11:00:00Z", true));
            records.push(record("a_cooldown_2", 200, "2024-01-15T16:00:00Z", true));
            page(records)
        } else if url.contains("cursor=200") {
            page(vec![
                record("a_cooldown_3", 201, "2024-01-15T10:30:00Z", true),
                record("a_sunday", 202, "2024-01-14T10:00:00Z", true),
                record("a_cooldown_4", 203, "2024-01-15T10:15:00Z", true),
            ])
        } else {
            page(vec![])
        }
    }
}

/// Contract B: two alerts are delivered, then the per-cycle cap suppresses one.
struct ReplayCappedContract;

impl Respond for ReplayCappedContract {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let url = request.url.as_str();
        if url.contains("cursor=0") {
            let mut records = Vec::with_capacity(200);
            for i in 1..=198 {
                records.push(record(
                    &format!("b_ok_{i}"),
                    i,
                    "2024-01-15T10:00:00Z",
                    true,
                ));
            }
            records.push(record("b_fail_199", 199, "2024-01-15T10:01:00Z", false));
            records.push(record("b_fail_200", 200, "2024-01-15T10:02:00Z", false));
            page(records)
        } else if url.contains("cursor=200") {
            page(vec![record(
                "b_fail_201",
                201,
                "2024-01-15T10:03:00Z",
                false,
            )])
        } else {
            page(vec![])
        }
    }
}

fn contract(
    label: &str,
    contract_id: &str,
    horizon_uri: &str,
    webhook_url: &str,
    rules: Vec<AlertRule>,
    cooldown: Option<u64>,
    cap: Option<u64>,
) -> WatchedContract {
    WatchedContract {
        label: label.into(),
        contract_id: contract_id.into(),
        network: Network::Testnet,
        rules,
        webhook_url: webhook_url.into(),
        webhook_secret: None,
        webhook_headers: Default::default(),
        test_horizon_base_url: Some(horizon_uri.to_string()),
        horizon_url: None,
        max_alerts_per_cycle: cap,
        alert_cooldown_secs: cooldown,
        max_alerts_per_minute: None,
        cursor_alias: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: Some(true),
        tags: None,
        tls: None,
        webhook_tls_cert_pem: None,
        webhook_rule_filter: Vec::new(),
        webhook_compress: false,
        enabled: true,
    }
}

#[tokio::test]
#[traced_test]
async fn from_beginning_replay_honours_cooldown_cap_and_historical_time_window() {
    let horizon = MockServer::start().await;
    let receiver = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex(&format!("/accounts/{CONTRACT_A}/transactions")))
        .respond_with(ReplayWindowContract)
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(&format!("/accounts/{CONTRACT_B}/transactions")))
        .respond_with(ReplayCappedContract)
        .mount(&horizon)
        .await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    // The persisted cursor file must be ignored during replay and left as-is.
    let cursor_path = std::env::temp_dir().join(format!(
        "txwatch-replay-cursor-{}-{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let persisted = serde_json::json!({
        CONTRACT_A: "777",
        CONTRACT_B: "888",
    });
    let persisted_text = serde_json::to_string(&persisted).unwrap();
    std::fs::write(&cursor_path, &persisted_text).unwrap();

    let webhook_url = format!("{}/hook", receiver.uri());
    let cfg = AppConfig {
        poll_interval_seconds: 1,
        contracts: vec![
            contract(
                "Replay TimeWindow Contract",
                CONTRACT_A,
                &horizon.uri(),
                &webhook_url,
                vec![AlertRule::TimeWindow {
                    name: None,
                    hours_utc: "09:00-17:00".into(),
                    weekdays: vec!["Mon".into()],
                    wrap_rule: None,
                }],
                Some(3600),
                None,
            ),
            contract(
                "Replay Capped Contract",
                CONTRACT_B,
                &horizon.uri(),
                &webhook_url,
                vec![AlertRule::TransactionFailed { name: None }],
                None,
                Some(2),
            ),
        ],
        cursor_file: Some(cursor_path.to_string_lossy().into_owned()),
        max_alerts_per_cycle: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        http_user_agent: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        horizon_startup_check: false,
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(async move {
        txwatch_poller::run_with_options(cfg, false, true, shutdown_rx).await
    });

    let delivered = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let requests = receiver.received_requests().await.unwrap_or_default();
            if requests.len() >= 3 {
                break requests;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("replay should deliver three webhooks");

    let _ = shutdown_tx.send(true);
    let _ = handle.await;

    assert_eq!(delivered.len(), 3, "exactly one TimeWindow + two capped alerts");
    let mut time_window = Vec::new();
    let mut cap_hashes = Vec::new();
    for request in &delivered {
        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        match body["rule_type"].as_str() {
            Some("TimeWindow") => time_window.push(body),
            Some("TransactionFailed") => {
                cap_hashes.push(body["transaction_hash"].as_str().unwrap().to_string())
            }
            other => panic!("unexpected rule_type in replay webhook: {other:?}"),
        }
    }

    assert_eq!(time_window.len(), 1, "cooldown must suppress repeated TimeWindow alerts");
    assert_eq!(
        time_window[0]["timestamp_iso"].as_str(),
        Some("2024-01-15T10:00:00Z"),
        "TimeWindow must be decided from the historical transaction timestamp"
    );

    cap_hashes.sort();
    assert_eq!(
        cap_hashes,
        vec!["b_fail_199".to_string(), "b_fail_200".to_string()],
        "per-cycle cap must deliver the first two failures and suppress the third"
    );

    assert!(
        logs_contain("suppressed_by_cooldown=4"),
        "expected four cooldown suppressions in logs"
    );
    assert!(
        logs_contain("suppressed_by_cap=1"),
        "expected one per-cycle cap suppression in logs"
    );

    // Replay starts from cursor 0, not the persisted 777/888 values.
    let horizon_requests = horizon.received_requests().await.unwrap_or_default();
    for contract_id in [CONTRACT_A, CONTRACT_B] {
        let contract_requests: Vec<_> = horizon_requests
            .iter()
            .filter(|r| r.url.path().contains(contract_id))
            .collect();
        assert!(
            contract_requests.iter().any(|r| r.url.as_str().contains("cursor=0")),
            "replay must start {contract_id} from cursor 0"
        );
        assert!(
            contract_requests
                .iter()
                .all(|r| !r.url.as_str().contains("cursor=777")
                    && !r.url.as_str().contains("cursor=888")),
            "replay must ignore persisted cursor values"
        );
    }

    let after = std::fs::read_to_string(&cursor_path).unwrap();
    let _ = std::fs::remove_file(&cursor_path);
    assert_eq!(after, persisted_text, "cursor file must remain untouched");
}
