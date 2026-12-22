//! Shared fixtures for the poller integration tests.
#![allow(dead_code)]

use txwatch_config::{AlertRule, Network, RuleEntry, WatchedContract};

/// A shutdown receiver that never fires. The sender is leaked on purpose so
/// the channel stays open for the lifetime of the test process.
pub fn shutdown_rx() -> tokio::sync::oneshot::Receiver<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::mem::forget(tx);
    rx
}

pub fn contract(webhook_url: &str, rules: Vec<AlertRule>) -> WatchedContract {
    let rules = rules.into_iter().map(RuleEntry::Inline).collect();
    WatchedContract {
        label: "Integration Test Contract".into(),
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        network: Network::Testnet,
        rules,
        webhook_url: webhook_url.to_string(),
        webhook_secret: None,
        webhook_headers: Default::default(),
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
        include_xdr_refs: false,
        enabled: true,
        test_horizon_base_url: None,
    }
}

/// Build a full `AppConfig` for one poll cycle with the given contracts.
pub fn config(contracts: Vec<WatchedContract>) -> txwatch_config::AppConfig {
    txwatch_config::AppConfig {
        poll_interval_seconds: 1,
        contracts,
        rule_templates: Default::default(),
        cursor_file: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        http_user_agent: None,
        webhook_timeout_seconds: None,
        max_alerts_per_cycle: None,
        allow_internal_webhook_urls: None,
        horizon_startup_check: false,
        include_xdr_refs: false,
    }
}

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
