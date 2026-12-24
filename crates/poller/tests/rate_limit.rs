//! Issue #705: observed Horizon request-rate warnings should fire when
//! pagination and operation fallbacks amplify a scripted poll cycle.

use std::time::Duration;

use tracing_test::traced_test;
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use txwatch_config::{AlertRule, AppConfig, Network, WatchedContract};

fn empty_page() -> serde_json::Value {
    serde_json::json!({ "_embedded": { "records": [] } })
}

/// First transactions page has 200 records without inline operations, forcing
/// 200 fallback `/operations` requests plus the page fetches.
struct ScriptedPagination;

impl Respond for ScriptedPagination {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let url = request.url.as_str();
        if url.contains("cursor=0") || url.contains("cursor=now") {
            let records: Vec<serde_json::Value> = (1..=200)
                .map(|i| {
                    serde_json::json!({
                        "hash": format!("observed_rate_tx_{i}"),
                        "created_at": "2024-06-01T10:00:00Z",
                        "successful": true,
                        "paging_token": i.to_string(),
                        "fee_charged": "100",
                        "envelope_xdr": null,
                        "result_xdr": null
                    })
                })
                .collect();
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "_embedded": { "records": records } }))
        } else {
            ResponseTemplate::new(200).set_body_json(empty_page())
        }
    }
}

fn contract(horizon_uri: &str) -> WatchedContract {
    WatchedContract {
        label: "Observed Rate Contract".into(),
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        network: Network::Testnet,
        rules: vec![AlertRule::AnyTransaction { name: None }],
        webhook_url: "https://hooks.example.com/unused".into(),
        webhook_secret: None,
        webhook_headers: Default::default(),
        test_horizon_base_url: Some(horizon_uri.to_string()),
        horizon_url: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        max_alerts_per_minute: None,
        cursor_alias: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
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
async fn observed_rate_warning_fires_for_scripted_pagination() {
    let horizon = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ScriptedPagination)
        .mount(&horizon)
        .await;

    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
        .mount(&horizon)
        .await;

    let cfg = AppConfig {
        poll_interval_seconds: 1,
        contracts: vec![contract(&horizon.uri())],
        cursor_file: None,
        max_alerts_per_cycle: Some(0),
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
        txwatch_poller::run_with_options(cfg, true, false, shutdown_rx).await
    });

    let warned = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if logs_contain("observed Horizon request rate") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();

    let _ = shutdown_tx.send(true);
    let _ = handle.await;

    assert!(
        warned,
        "expected observed-rate warning after scripted pagination and fallback fan-out"
    );
    assert!(
        logs_contain("horizon_requests_interval=202"),
        "warning should include the observed request count"
    );
}
