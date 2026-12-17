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

/// Builds a contract with explicit suppression settings (per-cycle cap,
/// cooldown window and rule filter) so matrix tests can exercise the
/// interaction of the three suppression dimensions.
pub fn contract_with_suppression(
    webhook_url: &str,
    rules: Vec<AlertRule>,
    max_alerts_per_cycle: Option<u32>,
    alert_cooldown_secs: Option<u64>,
    webhook_rule_filter: Vec<String>,
) -> WatchedContract {
    let mut c = contract(webhook_url, rules);
    c.max_alerts_per_cycle = max_alerts_per_cycle;
    c.alert_cooldown_secs = alert_cooldown_secs;
    c.webhook_rule_filter = webhook_rule_filter;
    c
}

/// Reads the current value of a Prometheus counter/gauge from the global
/// registry by metric name and optional label pairs. Returns `None` when the
/// series has not been registered/observed yet.
pub fn metric_value(name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let mut out = String::new();
    let encoder = prometheus::TextEncoder::new();
    let families = prometheus::gather();
    encoder.encode(&families, &mut out).ok()?;
    let label_suffix = if labels.is_empty() {
        String::new()
    } else {
        let inner = labels
            .iter()
            .map(|(k, v)| format!("{k}=\"{v}\""))
            .collect::<Vec<_>>()
            .join(",");
        format!("{{{inner}}}")
    };
    let prefix = format!("{name}{label_suffix} ");
    for line in out.lines() {
        if let Some(rest) = line.strip_prefix(&prefix) {
            if let Ok(v) = rest.trim().parse::<f64>() {
                return Some(v);
            }
        }
    }
    None
}

/// Convenience wrapper for reading a labelled suppression counter value.
pub fn suppressed_total(reason: &str) -> f64 {
    metric_value("txwatch_alerts_suppressed_total", &[("reason", reason)]).unwrap_or(0.0)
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
