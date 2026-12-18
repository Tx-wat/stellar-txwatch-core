use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tracing::{error, info};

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
        /// Counts of alerts suppressed since the last delivered payload,
        /// carried on the delivery event just like on alert payloads and batch
        /// envelopes (Issue #745).
        suppressed_since_last: Option<std::collections::BTreeMap<String, u64>>,
    },
}

impl SseEvent {
    /// Creates a successful delivery event.
    pub fn delivery_success(webhook_id: Option<String>, detail: Option<String>) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Success,
            webhook_id,
            detail,
            suppressed_since_last: None,
        }
    }

    /// Creates a failed delivery event.
    pub fn delivery_failed(webhook_id: Option<String>, detail: Option<String>) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Failed,
            webhook_id,
            detail,
            suppressed_since_last: None,
        }
    }

    /// Creates a successful delivery event carrying the suppression annotation
    /// gathered since the previous delivery (Issue #745).
    pub fn delivery_success_with_suppressed(
        webhook_id: Option<String>,
        detail: Option<String>,
        suppressed_since_last: std::collections::BTreeMap<String, u64>,
    ) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Success,
            webhook_id,
            detail,
            suppressed_since_last: Some(suppressed_since_last),
        }
    }

    /// Renders this event as an SSE frame.
    pub fn to_sse_frame(&self) -> String {
        self.to_sse_frame_signed(None)
    }

    /// Renders this event as an SSE frame, embedding an HMAC-SHA256 signature
    /// over the unsigned event payload when `signing_secret` is set (Issue #728).
    pub fn to_sse_frame_signed(&self, signing_secret: Option<&str>) -> String {
        match self {
            SseEvent::Alert(payload) => format!("data: {}\n\n", payload),
            SseEvent::Delivery {
                delivery_status,
                webhook_id,
                detail,
                suppressed_since_last,
            } => {
                let status = match delivery_status {
                    DeliveryStatus::Success => "success",
                    DeliveryStatus::Failed => "failed",
                };
                let mut data = serde_json::json!({ "delivery_status": status });
                if let Some(id) = webhook_id {
                    data["webhook_id"] = serde_json::json!(id);
                }
                if let Some(detail) = detail {
                    data["detail"] = serde_json::json!(detail);
                }
                if let Some(counts) = suppressed_since_last {
                    data["suppressed_since_last"] = serde_json::json!(counts);
                }
                let data = match signing_secret {
                    Some(secret) => sign_event_envelope(&data, secret),
                    None => data,
                };
                format!("event: {}\ndata: {}\n\n", delivery_status.event_name(), data)
            }
        }
    }
}

/// Builds the SSE event payload for an alert message, embedding the webhook
/// idempotency key (Issue #578) so SSE consumers can deduplicate events.
///
/// The idempotency key is formatted as
/// `{contract_id}:{transaction_hash}:{rule_type}`. When the alert message is a
/// JSON object containing those fields they are used directly; otherwise the
/// key falls back to a hash of the raw message so every event still carries a
/// stable, deduplicable identifier.
///
/// When `signing_secret` is set, the envelope additionally carries
/// `signature` (the same `sha256=<hex>` HMAC-SHA256 form as the webhook
/// `X-TxWatch-Signature` header) and `signed_fields`, letting consumers verify
/// event integrity through intermediary proxies or relays (Issue #728).
fn build_sse_event(msg: &str, signing_secret: Option<&str>) -> String {
    let idempotency_key = extract_idempotency_key(msg);
    let envelope = serde_json::json!({
        "idempotency_key": idempotency_key,
        "data": msg,
    });
    let envelope = match signing_secret {
        Some(secret) => sign_event_envelope(&envelope, secret),
        None => envelope,
    };
    format!("event: alert\ndata: {}\n\n", envelope)
}

/// Embed `signature` and `signed_fields` in a JSON event envelope, signing
/// every field the envelope currently carries with the shared HMAC secret
/// scheme used for webhook signatures (Issue #728).
fn sign_event_envelope(envelope: &serde_json::Value, secret: &str) -> serde_json::Value {
    let Some(object) = envelope.as_object() else {
        return envelope.clone();
    };
    let signed_fields: Vec<String> = object.keys().cloned().collect();
    let canonical = serde_json::to_string(envelope).unwrap_or_default();
    let signature = txwatch_notifier::sign_payload(secret, canonical.as_bytes());
    let mut signed = envelope.clone();
    signed["signature"] = serde_json::json!(signature);
    signed["signed_fields"] = serde_json::json!(signed_fields);
    signed
}

/// Verify the `signature` embedded in an SSE event envelope (the JSON object
/// carried on the `data:` line) against `secret` (Issue #728).
///
/// The unsigned envelope is reconstructed from the fields listed in
/// `signed_fields` and compared using the notifier's constant-time HMAC
/// verification, mirroring the documented webhook receiver contract.
pub fn verify_sse_event_signature(secret: &str, event_json: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(event_json) else {
        return false;
    };
    let Some(object) = value.as_object() else {
        return false;
    };
    let Some(signature) = object.get("signature").and_then(|v| v.as_str()) else {
        return false;
    };
    let Some(fields) = object.get("signed_fields").and_then(|v| v.as_array()) else {
        return false;
    };
    let mut rebuilt = serde_json::Map::new();
    for field in fields {
        let Some(name) = field.as_str() else {
            return false;
        };
        let Some(field_value) = object.get(name) else {
            return false;
        };
        rebuilt.insert(name.to_string(), field_value.clone());
    }
    let Ok(canonical) = serde_json::to_string(&serde_json::Value::Object(rebuilt)) else {
        return false;
    };
    txwatch_notifier::verify_signature_constant_time(
        secret.as_bytes(),
        canonical.as_bytes(),
        signature,
    )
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
/// When `signing_secret` is set, every alert envelope additionally carries
/// `signature` and `signed_fields` (Issue #728); without it the stream stays
/// unsigned, which is the default.
pub async fn run_sse_server(
    addr: SocketAddr,
    expected_token: Option<String>,
    signing_secret: Option<String>,
    alert_rx: broadcast::Receiver<String>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);
    let signing_secret = signing_secret.map(Arc::new);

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
            let secret = signing_secret.clone();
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

                while let Ok(msg) = client_rx.recv().await {
                    let sse_msg = build_sse_event(&msg, secret.as_deref());
                    if writer.write_all(sse_msg.as_bytes()).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    Ok(())
}

/// Runs an HTTP Server-Sent Events (SSE) streaming server that emits both
/// alert events and webhook delivery status events (Issue #545).
///
/// Alert payloads are emitted as plain `data:` frames, while delivery status
/// events are emitted as named `delivery:success` / `delivery:failed` events.
/// When `signing_secret` is set, delivery payloads are signed with the same
/// embedded-envelope scheme as alert events (Issue #728).
pub async fn run_sse_server_with_delivery(
    addr: SocketAddr,
    expected_token: Option<String>,
    signing_secret: Option<String>,
    mut event_rx: broadcast::Receiver<SseEvent>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);
    let signing_secret = signing_secret.map(Arc::new);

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
            let secret = signing_secret.clone();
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

                while let Ok(event) = client_rx.recv().await {
                    let sse_msg = event.to_sse_frame_signed(secret.as_deref());
                    if writer.write_all(sse_msg.as_bytes()).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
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
        let event = build_sse_event(msg, None);
        assert!(event.contains("\"idempotency_key\":\"C123:abc:large_transfer\""));
    }

    #[test]
    fn sse_event_has_alert_type_and_single_data_line() {
        let event = build_sse_event(r#"{"contract_id":"C1"}"#, None);
        assert!(event.starts_with("event: alert\ndata: "));
        assert!(event.ends_with("\n\n"));
        assert_eq!(event.matches("data: ").count(), 1);
    }

    /// Issue #728: unsigned mode stays the default — no signature fields.
    #[test]
    fn unsigned_sse_event_has_no_signature_fields() {
        let event = build_sse_event(r#"{"contract_id":"C1"}"#, None);
        assert!(!event.contains("signature"));
        assert!(!event.contains("signed_fields"));
    }

    /// Issue #728: alert envelopes verify against the signing secret, and any
    /// mutation of a signed byte invalidates the signature.
    #[test]
    fn signed_sse_alert_event_verifies_and_rejects_mutation() {
        let msg = r#"{"contract_id":"C123","transaction_hash":"abc","rule_type":"AnyTransaction"}"#;
        let secret = "sse-signing-secret";
        let event = build_sse_event(msg, Some(secret));

        let envelope_json = event
            .strip_prefix("event: alert\ndata: ")
            .and_then(|rest| rest.strip_suffix("\n\n"))
            .expect("envelope should be carried on the data line");

        assert!(verify_sse_event_signature(secret, envelope_json));

        let mutated: serde_json::Value = serde_json::from_str(envelope_json).unwrap();
        let mut mutated = mutated;
        mutated["idempotency_key"] = serde_json::json!("C123:abc:Tampered");
        assert!(
            !verify_sse_event_signature(secret, &mutated.to_string()),
            "mutating a signed byte must invalidate the signature"
        );

        let mut wrong_secret = serde_json::from_str::<serde_json::Value>(envelope_json).unwrap();
        wrong_secret["data"] = serde_json::json!(msg.replace('a', 'z'));
        assert!(!verify_sse_event_signature("wrong-secret", &wrong_secret.to_string()));
    }

    #[tokio::test]
    async fn sse_server_streams_alerts_with_auth() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server(addr, Some("secret123".into()), None, rx).await.unwrap();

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
    fn delivery_failed_event_renders_named_frame() {
        let event = SseEvent::delivery_failed(None, Some("timeout".to_string()));
        let frame = event.to_sse_frame();
        assert!(frame.starts_with("event: delivery:failed\ndata: "));
        assert!(frame.contains("\"delivery_status\":\"failed\""));
        assert!(frame.contains("\"detail\":\"timeout\""));
    }

    /// Issue #745: delivery events can carry the suppression annotation.
    #[test]
    fn delivery_event_can_carry_suppressed_annotation() {
        let mut counts = std::collections::BTreeMap::new();
        counts.insert("AnyTransaction".to_string(), 2);
        let event = SseEvent::delivery_success_with_suppressed(
            Some("wh-1".to_string()),
            None,
            counts,
        );
        let frame = event.to_sse_frame();
        assert!(frame.contains("\"suppressed_since_last\":{\"AnyTransaction\":2}"));
        assert!(
            !SseEvent::delivery_success(None, None)
                .to_sse_frame()
                .contains("suppressed_since_last")
        );
    }

    /// Issue #728: delivery event payloads verify when signed, and fail after
    /// mutation.
    #[test]
    fn signed_delivery_event_verifies_and_rejects_mutation() {
        let secret = "sse-delivery-secret";
        let event = SseEvent::delivery_success(Some("wh-1".to_string()), None);
        let frame = event.to_sse_frame_signed(Some(secret));

        let envelope_json = frame
            .strip_prefix("event: delivery:success\ndata: ")
            .and_then(|rest| rest.strip_suffix("\n\n"))
            .expect("delivery envelope on the data line");
        assert!(verify_sse_event_signature(secret, envelope_json));

        let mut mutated: serde_json::Value = serde_json::from_str(envelope_json).unwrap();
        mutated["webhook_id"] = serde_json::json!("wh-2");
        assert!(
            !verify_sse_event_signature(secret, &mutated.to_string()),
            "mutating the signed webhook_id must invalidate the signature"
        );
    }

    #[tokio::test]
    async fn sse_server_streams_delivery_events() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server_with_delivery(addr, None, None, rx).await.unwrap();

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
