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
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
        network: Network::Testnet,
        rules,
        webhook_url: webhook_url.to_string(),
        webhook_urls: vec![webhook_url.to_string()],
        webhook_secret: None,
        webhook_headers: Default::default(),
        max_alerts_per_minute: None,
        cursor_alias: None,
        webhook_compress: false,
        enabled: true,
        webhook_expected_status: None,
        horizon_timeout_secs: None,
        webhook_rule_filter: Vec::new(),
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: Some(false),
        horizon_url: None,
        test_horizon_base_url: None,
        horizon_url: None,
        max_alerts_per_cycle: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: Some(true),
        alert_cooldown_secs: None,
        tags: None,
        tls: None,
        webhook_tls_cert_pem: None,
        webhook_compress: false,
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

/// Builds a contract with an explicit `enabled` flag and contract id, so tests
/// can mix enabled and disabled contracts in a single config.
pub fn contract_with_enabled(
    webhook_url: &str,
    rules: Vec<AlertRule>,
    contract_id: &str,
    enabled: bool,
) -> WatchedContract {
    let mut c = contract(webhook_url, rules);
    c.contract_id = contract_id.to_string();
    c.enabled = enabled;
    c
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

/// Builds a Horizon transactions page from `(hash, paging_token)` pairs, with
/// an optional `_links.next.href` so the poller will follow a continuation page.
pub fn tx_page_with_next(
    records: &[(&str, &str)],
    next_href: Option<&str>,
) -> serde_json::Value {
    let embedded: Vec<serde_json::Value> = records
        .iter()
        .map(|(hash, token)| {
            serde_json::json!({
                "hash":         hash,
                "created_at":   "2024-06-01T10:00:00Z",
                "successful":   true,
                "paging_token": token,
                "fee_charged":  "100",
                "envelope_xdr": null,
                "result_xdr":   null
            })
        })
        .collect();

    let mut page = serde_json::json!({
        "_embedded": { "records": embedded }
    });

    if let Some(href) = next_href {
        page["_links"] = serde_json::json!({
            "next": { "href": href }
        });
    }

    page
}

/// Builds a Horizon operations page containing a single failing operation
/// record (used to inject mid-page enrichment failures).
pub fn failing_ops_page() -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [{
                "type":     "invoke_host_function",
                "function": null
            }]
        }
    })
}

/// A webhook receiver that fails the first `fail_first` deliveries with a 500,
/// then succeeds with a 200. Useful for injecting delivery failures mid-page.
#[derive(Clone)]
pub struct FlakyWebhook {
    pub fail_first: usize,
    pub deliveries: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl FlakyWebhook {
    pub fn new(fail_first: usize) -> Self {
        Self {
            fail_first,
            deliveries: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub fn delivery_count(&self) -> usize {
        self.deliveries.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Spawns the webhook server on an ephemeral port and returns its base URL.
    pub async fn spawn(self) -> String {
        use axum::{http::StatusCode, routing::post, Router};

        let state = self;
        let app = Router::new().route(
            "/hook",
            post(move |_body: String| {
                let state = state.clone();
                async move {
                    let n = state
                        .deliveries
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if n < state.fail_first {
                        StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        StatusCode::OK
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind flaky webhook");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/hook")
    }
}

/// A Horizon mock server that counts requests per contract path (the path
/// segment following `/contracts/`) and serves an empty transactions page for
/// every request. Used to prove disabled contracts are never polled.
#[derive(Clone)]
pub struct CountingHorizon {
    pub hits: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, usize>>,
    >,
}

impl CountingHorizon {
    pub fn new() -> Self {
        Self {
            hits: std::sync::Arc::new(std::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
        }
    }

    /// Number of requests observed for the given contract id.
    pub fn hits_for(&self, contract_id: &str) -> usize {
        self.hits
            .lock()
            .unwrap()
            .get(contract_id)
            .copied()
            .unwrap_or(0)
    }

    /// Total number of requests observed across all contracts.
    pub fn total_hits(&self) -> usize {
        self.hits.lock().unwrap().values().sum()
    }

    /// Spawns the mock server on an ephemeral port and returns its base URL.
    pub async fn spawn(self) -> String {
        use axum::{routing::any, Router};

        let state = self;
        let app = Router::new().fallback(any(move |req: axum::extract::Request| {
            let state = state.clone();
            async move {
                let path = req.uri().path().to_string();
                if let Some(rest) = path.split("/contracts/").nth(1) {
                    let contract_id = rest.split('/').next().unwrap_or("").to_string();
                    if !contract_id.is_empty() {
                        *state
                            .hits
                            .lock()
                            .unwrap()
                            .entry(contract_id)
                            .or_insert(0) += 1;
                    }
                }
                axum::Json(serde_json::json!({ "_embedded": { "records": [] } }))
            }
        }));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind counting horizon");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }
}

/// A Horizon mock server that serves a scripted sequence of responses per path
/// prefix, allowing page-2 (or any later) requests to fail with an error status.
#[derive(Clone)]
pub struct ScriptedHorizon {
    pub responses: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, std::collections::VecDeque<(u16, serde_json::Value)>>>,
    >,
}

impl ScriptedHorizon {
    pub fn new() -> Self {
        Self {
            responses: std::sync::Arc::new(std::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
        }
    }

    /// Queues a response for requests whose path starts with `prefix`.
    pub fn push(&self, prefix: &str, status: u16, body: serde_json::Value) {
        self.responses
            .lock()
            .unwrap()
            .entry(prefix.to_string())
            .or_default()
            .push_back((status, body));
    }

    /// Spawns the mock server on an ephemeral port and returns its base URL.
    pub async fn spawn(self) -> String {
        use axum::{http::StatusCode, routing::any, Router};

        let state = self;
        let app = Router::new().fallback(any(move |req: axum::extract::Request| {
            let state = state.clone();
            async move {
                let path = req.uri().path().to_string();
                let mut guard = state.responses.lock().unwrap();
                let mut chosen: Option<(u16, serde_json::Value)> = None;
                for (prefix, queue) in guard.iter_mut() {
                    if path.starts_with(prefix.as_str()) {
                        if let Some(resp) = queue.pop_front() {
                            chosen = Some(resp);
                            break;
                        }
                    }
                }
                drop(guard);
                let (status, body) = chosen.unwrap_or_else(|| {
                    (200, serde_json::json!({ "_embedded": { "records": [] } }))
                });
                let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
                (code, axum::Json(body))
            }
        }));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scripted horizon");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }
}
