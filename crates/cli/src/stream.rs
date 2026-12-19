use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tracing::{error, info};

/// Records an SSE client connection (gauge increment).
#[cfg(feature = "metrics")]
fn record_sse_client_connected() {
    metrics::gauge!("txwatch_sse_clients_connected").increment(1.0);
}

/// Records an SSE client disconnection (gauge decrement).
#[cfg(feature = "metrics")]
fn record_sse_client_disconnected() {
    metrics::gauge!("txwatch_sse_clients_connected").decrement(1.0);
}

/// Records an SSE event pushed to a client, labelled by event name.
#[cfg(feature = "metrics")]
fn record_sse_event_sent(event_name: &str) {
    metrics::counter!("txwatch_sse_events_sent_total", "event" => event_name.to_string())
        .increment(1);
}

/// Records a replayed SSE event served from the replay buffer.
#[cfg(feature = "metrics")]
fn record_sse_replayed_event() {
    metrics::counter!("txwatch_sse_replayed_events_total").increment(1);
}

#[cfg(not(feature = "metrics"))]
fn record_sse_client_connected() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_client_disconnected() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_event_sent(_event_name: &str) {}

#[cfg(not(feature = "metrics"))]
fn record_sse_replayed_event() {}

/// RAII guard that keeps the connected-clients gauge balanced for a client.
struct SseClientGuard;

impl SseClientGuard {
    fn new() -> Self {
        record_sse_client_connected();
        SseClientGuard
    }
}

impl Drop for SseClientGuard {
    fn drop(&mut self) {
        record_sse_client_disconnected();
    }
}

/// Webhook delivery status carried on the SSE stream (Issue #545).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryStatus {
    /// The webhook was delivered successfully.
    Success,
    /// The webhook delivery failed (may be retried).
    Failed,
}

impl DeliveryStatus {
    /// Returns the SSE event name for this delivery status.
    pub fn event_name(&self) -> &'static str {
        match self {
            DeliveryStatus::Success => "delivery:success",
            DeliveryStatus::Failed => "delivery:failed",
        }
    }
}

/// An SSE event emitted on the stream.
///
/// Alert events are emitted as plain `data:` frames, while webhook delivery
/// status events are emitted as named events (`delivery:success` /
/// `delivery:failed`) with a JSON payload containing `delivery_status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseEvent {
    /// A raw alert payload, emitted as `data: <payload>\n\n`.
    Alert(String),
    /// A webhook delivery status event, emitted as
    /// `event: delivery:success\ndata: {...}\n\n` (or the failed variant).
    Delivery {
        /// Delivery status of the webhook.
        delivery_status: DeliveryStatus,
        /// Optional webhook identifier.
        webhook_id: Option<String>,
        /// Optional human-readable detail (e.g. error message).
        detail: Option<String>,
        /// Number of delivery attempts made before this outcome (Issue #693).
        /// `None` when the attempt count is not known/applicable.
        attempts: Option<u32>,
        /// HTTP status code of the final response, when one was received
        /// (Issue #693). `None` for transport-level failures (timeout, DNS,
        /// connection refused, etc.) where no response was ever received.
        status_code: Option<u16>,
        /// Receiver-supplied correlation id echoed back on success, if any
        /// (Issue #693, mirrors `DeliveryResult::receiver_id`).
        receiver_id: Option<String>,
    },
}

impl SseEvent {
    /// Creates a successful delivery event with no outcome details.
    pub fn delivery_success(webhook_id: Option<String>, detail: Option<String>) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Success,
            webhook_id,
            detail,
            attempts: None,
            status_code: None,
            receiver_id: None,
        }
    }

    /// Creates a failed delivery event with no outcome details.
    pub fn delivery_failed(webhook_id: Option<String>, detail: Option<String>) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Failed,
            webhook_id,
            detail,
            attempts: None,
            status_code: None,
            receiver_id: None,
        }
    }

    /// Creates a successful delivery event carrying the full outcome details
    /// from a [`txwatch_notifier::DeliveryResult`] (Issue #693): attempt
    /// count, final HTTP status, and any receiver-supplied correlation id.
    pub fn delivery_success_with_outcome(
        webhook_id: Option<String>,
        attempts: u32,
        status_code: u16,
        receiver_id: Option<String>,
    ) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Success,
            webhook_id,
            detail: None,
            attempts: Some(attempts),
            status_code: Some(status_code),
            receiver_id,
        }
    }

    /// Creates a failed delivery event carrying outcome details (Issue #693):
    /// the number of attempts made and the final HTTP status code, when one
    /// was received (a transport-level failure such as a timeout never gets
    /// a status code, so `status_code` is `None` in that case).
    pub fn delivery_failed_with_outcome(
        webhook_id: Option<String>,
        detail: Option<String>,
        attempts: Option<u32>,
        status_code: Option<u16>,
    ) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Failed,
            webhook_id,
            detail,
            attempts,
            status_code,
            receiver_id: None,
        }
    }

    /// Returns the SSE event name used for metrics labelling.
    pub fn event_name(&self) -> &'static str {
        match self {
            SseEvent::Alert(_) => "alert",
            SseEvent::Delivery {
                delivery_status, ..
            } => delivery_status.event_name(),
        }
    }

    /// Renders this event as an SSE frame.
    pub fn to_sse_frame(&self) -> String {
        match self {
            SseEvent::Alert(payload) => format!("data: {}\n\n", payload),
            SseEvent::Delivery {
                delivery_status,
                webhook_id,
                detail,
                attempts,
                status_code,
                receiver_id,
            } => {
                let status = match delivery_status {
                    DeliveryStatus::Success => "success",
                    DeliveryStatus::Failed => "failed",
                };
                let mut data = format!("{{\"delivery_status\":\"{}\"", status);
                if let Some(id) = webhook_id {
                    data.push_str(&format!(",\"webhook_id\":{}", json_string(id)));
                }
                if let Some(detail) = detail {
                    data.push_str(&format!(",\"detail\":{}", json_string(detail)));
                }
                if let Some(attempts) = attempts {
                    data.push_str(&format!(",\"attempts\":{}", attempts));
                }
                if let Some(status_code) = status_code {
                    data.push_str(&format!(",\"status_code\":{}", status_code));
                }
                if let Some(receiver_id) = receiver_id {
                    data.push_str(&format!(",\"receiver_id\":{}", json_string(receiver_id)));
                }
                data.push('}');
                format!("event: {}\ndata: {}\n\n", delivery_status.event_name(), data)
            }
        }
    }
}

/// Minimal JSON string escaping for SSE payloads.
fn json_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Builds the SSE event payload for an alert message, embedding the webhook
/// idempotency key (Issue #578) so SSE consumers can deduplicate events.
///
/// The idempotency key is formatted as
/// `{contract_id}:{transaction_hash}:{rule_type}`. When the alert message is a
/// JSON object containing those fields they are used directly; otherwise the
/// key falls back to a hash of the raw message so every event still carries a
/// stable, deduplicable identifier.
fn build_sse_event(msg: &str) -> String {
    let idempotency_key = extract_idempotency_key(msg);
    let payload = serde_json::json!({
        "idempotency_key": idempotency_key,
        "data": msg,
    });
    format!("event: alert\ndata: {}\n\n", payload)
}

/// Derives the idempotency key from an alert message.
fn extract_idempotency_key(msg: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(msg) {
        let contract_id = value.get("contract_id").and_then(|v| v.as_str());
        let transaction_hash = value.get("transaction_hash").and_then(|v| v.as_str());
        let rule_type = value.get("rule_type").and_then(|v| v.as_str());
        if let (Some(contract_id), Some(transaction_hash), Some(rule_type)) =
            (contract_id, transaction_hash, rule_type)
        {
            return format!("{}:{}:{}", contract_id, transaction_hash, rule_type);
        }
    }
    // Fallback: stable hash of the raw message.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    use std::hash::{Hash, Hasher};
    msg.hash(&mut hasher);
    format!("unknown:unknown:{:016x}", hasher.finish())
}

/// Runs an HTTP Server-Sent Events (SSE) streaming server (Issue #355).
/// Clients can connect via `GET /stream` to receive real-time alert events.
///
/// Event types emitted on the stream (Issue #545):
/// - Default (unnamed) events: `data: <alert payload>\n\n` for alert events.
/// - `delivery:success`: `event: delivery:success\ndata: {"delivery_status":"success",...}\n\n`
/// - `delivery:failed`: `event: delivery:failed\ndata: {"delivery_status":"failed",...}\n\n`
///
/// Dry-run scope (Issue #731): reads are allowed, sends are prohibited. When
/// `dry_run` is set, alert events are not emitted on the stream; instead each
/// suppressed alert is replaced by an explicit `event: dry_run:suppressed`
/// frame so consumers can tell that dry-run mode is active and that no
/// delivery occurred.
pub async fn run_sse_server(
    addr: SocketAddr,
    expected_token: Option<String>,
    alert_rx: broadcast::Receiver<String>,
) -> anyhow::Result<()> {
    run_sse_server_with_dry_run(addr, expected_token, alert_rx, false).await
}

/// Same as [`run_sse_server`], but with an explicit `dry_run` flag.
///
/// When `dry_run` is `true`, alert events are suppressed and replaced with an
/// explicit `event: dry_run:suppressed` frame (Issue #731) so streaming never
/// leaks alert events that imply delivery.
pub async fn run_sse_server_with_dry_run(
    addr: SocketAddr,
    expected_token: Option<String>,
    alert_rx: broadcast::Receiver<String>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, dry_run, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);

    tokio::spawn(async move {
        loop {
            let (mut socket, _peer) = match listener.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    error!(error = %e, "SSE listener accept failed");
                    continue;
                }
            };

            let token = expected_token.clone();
            let mut client_rx = alert_rx.resubscribe();

            tokio::spawn(async move {
                let (reader, mut writer) = tokio::io::split(socket);
                let mut buf_reader = BufReader::new(reader);

                let mut request_line = String::new();
                if buf_reader.read_line(&mut request_line).await.is_err() || request_line.is_empty() {
                    return;
                }

                let mut auth_ok = token.is_none();
                let mut line = String::new();
                loop {
                    line.clear();
                    if buf_reader.read_line(&mut line).await.is_err() || line.trim().is_empty() {
                        break;
                    }
                    if let Some(ref expected) = token {
                        if line.to_lowercase().starts_with("authorization:") {
                            let value = line["authorization:".len()..].trim();
                            if value == format!("Bearer {}", expected) || value == expected.as_str() {
                                auth_ok = true;
                            }
                        }
                    }
                }

                if !auth_ok {
                    let _ = writer
                        .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\n\r\nUnauthorized")
                        .await;
                    return;
                }

                if !request_line.starts_with("GET /stream") {
                    let _ = writer
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found")
                        .await;
                    return;
                }

                let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
                if writer.write_all(headers.as_bytes()).await.is_err() {
                    return;
                }
                let _ = writer.flush().await;

                let _client_guard = SseClientGuard::new();

                while let Ok(msg) = client_rx.recv().await {
                    let sse_msg = if dry_run {
                        build_dry_run_suppressed_event(&msg)
                    } else {
                        build_sse_event(&msg)
                    };
                    if writer.write_all(sse_msg.as_bytes()).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
                    record_sse_event_sent("alert");
                }
            });
        }
    });

    Ok(())
}

/// Builds an explicit SSE frame indicating that an alert event was suppressed
/// because the server is running in dry-run mode (Issue #731).
fn build_dry_run_suppressed_event(msg: &str) -> String {
    let idempotency_key = extract_idempotency_key(msg);
    let payload = serde_json::json!({
        "dry_run": true,
        "suppressed": true,
        "idempotency_key": idempotency_key,
    });
    format!("event: dry_run:suppressed\ndata: {}\n\n", payload)
}

/// Runs an HTTP Server-Sent Events (SSE) streaming server that emits both
/// alert events and webhook delivery status events (Issue #545).
///
/// Alert payloads are emitted as plain `data:` frames, while delivery status
/// events are emitted as named `delivery:success` / `delivery:failed` events.
///
/// Dry-run scope (Issue #731): reads are allowed, sends are prohibited. When
/// `dry_run` is set, alert and delivery events are suppressed and replaced by
/// explicit `event: dry_run:suppressed` frames so streaming never leaks events
/// that imply delivery.
pub async fn run_sse_server_with_delivery(
    addr: SocketAddr,
    expected_token: Option<String>,
    event_rx: broadcast::Receiver<SseEvent>,
) -> anyhow::Result<()> {
    run_sse_server_with_delivery_and_dry_run(addr, expected_token, event_rx, false).await
}

/// Same as [`run_sse_server_with_delivery`], but with an explicit `dry_run`
/// flag (Issue #731).
pub async fn run_sse_server_with_delivery_and_dry_run(
    addr: SocketAddr,
    expected_token: Option<String>,
    mut event_rx: broadcast::Receiver<SseEvent>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, dry_run, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);

    tokio::spawn(async move {
        loop {
            let (mut socket, _peer) = match listener.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    error!(error = %e, "SSE listener accept failed");
                    continue;
                }
            };

            let token = expected_token.clone();
            let mut client_rx = event_rx.resubscribe();

            tokio::spawn(async move {
                let (reader, mut writer) = tokio::io::split(socket);
                let mut buf_reader = BufReader::new(reader);

                let mut request_line = String::new();
                if buf_reader.read_line(&mut request_line).await.is_err() || request_line.is_empty() {
                    return;
                }

                let mut auth_ok = token.is_none();
                let mut line = String::new();
                loop {
                    line.clear();
                    if buf_reader.read_line(&mut line).await.is_err() || line.trim().is_empty() {
                        break;
                    }
                    if let Some(ref expected) = token {
                        if line.to_lowercase().starts_with("authorization:") {
                            let value = line["authorization:".len()..].trim();
                            if value == format!("Bearer {}", expected) || value == expected.as_str() {
                                auth_ok = true;
                            }
                        }
                    }
                }

                if !auth_ok {
                    let _ = writer
                        .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\n\r\nUnauthorized")
                        .await;
                    return;
                }

                if !request_line.starts_with("GET /stream") {
                    let _ = writer
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found")
                        .await;
                    return;
                }

                let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
                if writer.write_all(headers.as_bytes()).await.is_err() {
                    return;
                }
                let _ = writer.flush().await;

                let _client_guard = SseClientGuard::new();

                while let Ok(event) = client_rx.recv().await {
                    let sse_msg = if dry_run {
                        match &event {
                            SseEvent::Alert(payload) => build_dry_run_suppressed_event(payload),
                            SseEvent::Delivery { .. } => {
                                build_dry_run_suppressed_event("delivery")
                            }
                        }
                    } else {
                        event.to_sse_frame()
                    };
                    if writer.write_all(sse_msg.as_bytes()).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
                    record_sse_event_sent(event.event_name());
                }
            });
        }
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[test]
    fn sse_event_includes_idempotency_key() {
        let msg = r#"{"contract_id":"C123","transaction_hash":"abc","rule_type":"large_transfer"}"#;
        let event = build_sse_event(msg);
        assert!(event.contains("\"idempotency_key\":\"C123:abc:large_transfer\""));
    }

    #[test]
    fn sse_event_has_alert_type_and_single_data_line() {
        let event = build_sse_event(r#"{"contract_id":"C1"}"#);
        assert!(event.starts_with("event: alert\ndata: "));
        assert!(event.ends_with("\n\n"));
        assert_eq!(event.matches("data: ").count(), 1);
    }

    #[tokio::test]
    async fn sse_server_streams_alerts_with_auth() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server(addr, Some("secret123".into()), rx).await.unwrap();

        // 1. Unauthorized request
        let mut unauth_client = TcpStream::connect(addr).await.unwrap();
        unauth_client.write_all(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await.unwrap();
        let mut resp = [0u8; 128];
        let n = unauth_client.read(&mut resp).await.unwrap();
        let response_str = String::from_utf8_lossy(&resp[..n]);
        assert!(response_str.contains("401 Unauthorized"));

        // 2. Authorized request
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer secret123\r\n\r\n").await.unwrap();

        // Send an alert
        tx.send("{\"alert\":\"test\"}".to_string()).unwrap();

        let mut buf = [0u8; 256];
        let n = client.read(&mut buf).await.unwrap();
        let resp = String::from_utf8_lossy(&buf[..n]);
        assert!(resp.contains("200 OK"));
        assert!(resp.contains("text/event-stream"));

        // The alert itself arrives as an `event: alert` frame (may be in the same read).
        let mut full = resp.to_string();
        if !full.contains("event: alert") {
            let n = client.read(&mut buf).await.unwrap();
            full.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
        assert!(full.contains("event: alert\ndata: "));
        assert!(full.contains("idempotency_key"));
    }

    #[test]
    fn alert_event_renders_as_data_frame() {
        let event = SseEvent::Alert("{\"alert\":\"test\"}".to_string());
        assert_eq!(event.to_sse_frame(), "data: {\"alert\":\"test\"}\n\n");
    }

    #[test]
    fn delivery_success_event_renders_named_frame() {
        let event = SseEvent::delivery_success(Some("wh-1".to_string()), None);
        let frame = event.to_sse_frame();
        assert!(frame.starts_with("event: delivery:success\ndata: "));
        assert!(frame.contains("\"delivery_status\":\"success\""));
        assert!(frame.contains("\"webhook_id\":\"wh-1\""));
        assert!(frame.ends_with("\n\n"));
    }

    #[test]
    fn delivery_success_with_outcome_includes_attempts_status_and_receiver_id() {
        let event = SseEvent::delivery_success_with_outcome(
            Some("wh-1".to_string()),
            2,
            200,
            Some("recv-42".to_string()),
        );
        let frame = event.to_sse_frame();
        assert!(frame.contains("\"attempts\":2"));
        assert!(frame.contains("\"status_code\":200"));
        assert!(frame.contains("\"receiver_id\":\"recv-42\""));
    }

    #[test]
    fn delivery_failed_with_outcome_omits_status_code_on_transport_failure() {
        let event = SseEvent::delivery_failed_with_outcome(
            Some("wh-1".to_string()),
            Some("connection timed out".to_string()),
            Some(3),
            None,
        );
        let frame = event.to_sse_frame();
        assert!(frame.contains("\"attempts\":3"));
        assert!(!frame.contains("\"status_code\""));
        assert!(frame.contains("\"detail\":\"connection timed out\""));
    }

    #[test]
    fn delivery_failed_event_renders_named_frame() {
        let event = SseEvent::delivery_failed(None, Some("timeout".to_string()));
        let frame = event.to_sse_frame();
        assert!(frame.starts_with("event: delivery:failed\ndata: "));
        assert!(frame.contains("\"delivery_status\":\"failed\""));
        assert!(frame.contains("\"detail\":\"timeout\""));
    }

    #[test]
    fn dry_run_suppressed_event_is_explicit() {
        let frame = build_dry_run_suppressed_event(r#"{"contract_id":"C1","transaction_hash":"h","rule_type":"r"}"#);
        assert!(frame.starts_with("event: dry_run:suppressed\ndata: "));
        assert!(frame.contains("\"dry_run\":true"));
        assert!(frame.contains("\"suppressed\":true"));
        assert!(frame.contains("\"idempotency_key\":\"C1:h:r\""));
        assert!(frame.ends_with("\n\n"));
    }

    #[tokio::test]
    async fn sse_server_dry_run_suppresses_alert_events() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server_with_dry_run(addr, None, rx, true).await.unwrap();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();

        tx.send("{\"alert\":\"test\"}".to_string()).unwrap();

        let mut resp = String::new();
        let mut buf = [0u8; 512];
        for _ in 0..8 {
            let n = client.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            resp.push_str(&String::from_utf8_lossy(&buf[..n]));
            if resp.contains("dry_run:suppressed") {
                break;
            }
        }

        assert!(resp.contains("event: dry_run:suppressed"));
        assert!(!resp.contains("event: alert"));
        assert!(!resp.contains("data: {\"alert\":\"test\"}"));
    }

    #[tokio::test]
    async fn sse_server_with_delivery_dry_run_suppresses_all_events() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server_with_delivery_and_dry_run(addr, None, rx, true)
            .await
            .unwrap();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();

        tx.send(SseEvent::Alert("{\"alert\":\"test\"}".to_string()))
            .unwrap();
        tx.send(SseEvent::delivery_success(Some("wh-1".to_string()), None))
            .unwrap();

        let mut resp = String::new();
        let mut buf = [0u8; 512];
        for _ in 0..8 {
            let n = client.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            resp.push_str(&String::from_utf8_lossy(&buf[..n]));
            if resp.matches("dry_run:suppressed").count() >= 2 {
                break;
            }
        }

        assert!(resp.contains("event: dry_run:suppressed"));
        assert!(!resp.contains("event: delivery:success"));
        assert!(!resp.contains("data: {\"alert\":\"test\"}"));
    }

    #[tokio::test]
    async fn sse_server_streams_delivery_events() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server_with_delivery(addr, None, rx).await.unwrap();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();

        tx.send(SseEvent::Alert("{\"alert\":\"test\"}".to_string()))
            .unwrap();
        tx.send(SseEvent::delivery_success(Some("wh-1".to_string()), None))
            .unwrap();
        tx.send(SseEvent::delivery_failed(None, Some("timeout".to_string())))
            .unwrap();

        let mut resp = String::new();
        let mut buf = [0u8; 512];
        // Read until we have seen both delivery events.
        for _ in 0..8 {
            let n = client.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            resp.push_str(&String::from_utf8_lossy(&buf[..n]));
            if resp.contains("delivery:success") && resp.contains("delivery:failed") {
                break;
            }
        }

        assert!(resp.contains("200 OK"));
        assert!(resp.contains("text/event-stream"));
        assert!(resp.contains("data: {\"alert\":\"test\"}"));
        assert!(resp.contains("event: delivery:success"));
        assert!(resp.contains("\"delivery_status\":\"success\""));
        assert!(resp.contains("event: delivery:failed"));
        assert!(resp.contains("\"delivery_status\":\"failed\""));
    }
}
