#![allow(dead_code)]
use txwatch_config::{AlertRule, Network, WatchedContract};

/// A shutdown receiver that never fires. The sender is leaked on purpose so the
/// channel stays open for the lifetime of the test process.
pub fn shutdown_rx() -> tokio::sync::oneshot::Receiver<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::mem::forget(tx);
    rx
}

pub fn contract(webhook_url: &str, rules: Vec<AlertRule>) -> WatchedContract {
    WatchedContract {
        label: "Integration Test Contract".into(),
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        network: Network::Testnet,
        rules,
        webhook_url: webhook_url.to_string(),
        webhook_secret: None,
        webhook_headers: Default::default(),
        max_alerts_per_minute: None,
        cursor_alias: None,
        webhook_compress: false,
        enabled: true,
        webhook_rule_filter: Vec::new(),
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: Some(false),
        horizon_url: None,
        test_horizon_base_url: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        tags: Vec::new(),
        tls: None,
        webhook_tls_cert_pem: None,
    }
}

/// Builds a Horizon error response body (e.g. a 503 Service Unavailable).
pub fn horizon_error(status: u16, title: &str) -> serde_json::Value {
    serde_json::json!({
        "type":   "https://stellar.org/horizon-errors/error",
        "title":  title,
        "status": status,
        "detail": title,
    })
}

pub fn tx_page(hash: &str, paging_token: &str, successful: bool) -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [{
                "hash":         hash,
                "created_at":   "2024-06-01T10:00:00Z",
                "successful":   successful,
                "paging_token": paging_token,
                "fee_charged":  "100",
                "envelope_xdr": null,
                "result_xdr":   null
            }]
        }
    })
}

pub fn ops_page(function_name: &str) -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [{
                "type":     "invoke_host_function",
                "function": function_name
            }]
        }
    })
}

pub fn payment_ops_page(amount_str: &str) -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [{
                "type":   "payment",
                "amount": amount_str
            }]
        }
    })
}

pub fn empty_page() -> serde_json::Value {
    serde_json::json!({ "_embedded": { "records": [] } })
}

/// Builds a contract with webhook compression enabled (for dry-run audit tests).
pub fn compressed_contract(webhook_url: &str, rules: Vec<AlertRule>) -> WatchedContract {
    let mut c = contract(webhook_url, rules);
    c.webhook_compress = true;
    c
}

/// Builds a contract with a webhook secret set (signed delivery, for dry-run audit tests).
pub fn signed_contract(
    webhook_url: &str,
    rules: Vec<AlertRule>,
    secret: &str,
) -> WatchedContract {
    let mut c = contract(webhook_url, rules);
    c.webhook_secret = Some(secret.to_string());
    c
}

/// Builds a contract with both signing and compression enabled.
pub fn signed_compressed_contract(
    webhook_url: &str,
    rules: Vec<AlertRule>,
    secret: &str,
) -> WatchedContract {
    let mut c = signed_contract(webhook_url, rules, secret);
    c.webhook_compress = true;
    c
}

/// Builds a contract with a batching limit configured (multi-alert batched delivery).
pub fn batched_contract(
    webhook_url: &str,
    rules: Vec<AlertRule>,
    max_alerts_per_cycle: u32,
) -> WatchedContract {
    let mut c = contract(webhook_url, rules);
    c.max_alerts_per_cycle = Some(max_alerts_per_cycle);
    c
}

/// Builds a set of contracts fanning out to multiple distinct webhook endpoints.
pub fn multi_endpoint_contracts(
    webhook_urls: &[&str],
    rules: Vec<AlertRule>,
) -> Vec<WatchedContract> {
    webhook_urls
        .iter()
        .enumerate()
        .map(|(i, url)| {
            let mut c = contract(url, rules.clone());
            c.label = format!("Integration Test Contract {i}");
            c
        })
        .collect()
}

/// Counts the total number of requests received by a wiremock server, optionally
/// filtered to a specific HTTP method (e.g. `"POST"`). Used by the dry-run audit
/// to assert that zero outbound sends reach receiver hosts.
pub async fn receiver_request_count(
    server: &wiremock::MockServer,
    method: Option<&str>,
) -> usize {
    let requests = server.received_requests().await.unwrap_or_default();
    match method {
        Some(m) => requests
            .iter()
            .filter(|r| r.method.as_str().eq_ignore_ascii_case(m))
            .count(),
        None => requests.len(),
    }
}

/// Asserts that a wiremock receiver has received zero requests (of any method).
pub async fn assert_zero_receiver_requests(server: &wiremock::MockServer) {
    let count = receiver_request_count(server, None).await;
    assert_eq!(
        count, 0,
        "dry-run must not send any requests to receiver hosts, but {count} were observed"
    );
}

/// Asserts that a wiremock receiver has received zero POST requests.
pub async fn assert_zero_receiver_posts(server: &wiremock::MockServer) {
    let count = receiver_request_count(server, Some("POST")).await;
    assert_eq!(
        count, 0,
        "dry-run must not POST to receiver hosts, but {count} POSTs were observed"
    );
}

pub fn tx_page_3(hash1: &str, hash2: &str, hash3: &str) -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [
                {
                    "hash": hash1, "created_at": "2024-06-01T10:00:00Z",
                    "successful": true, "paging_token": "1",
                    "fee_charged": "100", "envelope_xdr": null, "result_xdr": null
                },
                {
                    "hash": hash2, "created_at": "2024-06-01T10:01:00Z",
                    "successful": true, "paging_token": "2",
                    "fee_charged": "100", "envelope_xdr": null, "result_xdr": null
                },
                {
                    "hash": hash3, "created_at": "2024-06-01T10:02:00Z",
                    "successful": true, "paging_token": "3",
                    "fee_charged": "100", "envelope_xdr": null, "result_xdr": null
                }
            ]
        }
    })
}
