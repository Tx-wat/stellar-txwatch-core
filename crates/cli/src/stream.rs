use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tracing::{error, info, warn};

/// Interval between SSE keepalive comment frames on an idle connection.
pub const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// Default capacity of the SSE replay ring buffer.
pub const DEFAULT_REPLAY_BUFFER_CAPACITY: usize = 1024;

/// The keepalive comment frame written to idle connections.
pub const SSE_KEEPALIVE_FRAME: &str = ": keepalive\n\n";

/// Compares two byte slices in constant time.
///
/// The comparison always inspects every byte of the longer input so the
/// running time does not depend on where (or whether) the inputs differ.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = (a.len() ^ b.len()) as u8;
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

/// Constant-time comparison of a presented token against the expected token.
///
/// Both the raw and the hashed forms are compared with [`constant_time_eq`]
/// so neither path leaks timing information.
fn token_matches(presented: &str, expected: &str) -> bool {
    let raw = constant_time_eq(presented.as_bytes(), expected.as_bytes());
    let hashed = constant_time_eq(hash_token(presented).as_bytes(), hash_token(expected).as_bytes());
    raw && hashed
}

/// Hashes a token for the hashed comparison path.
fn hash_token(token: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    token.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Parses the `Authorization` header value and checks it against `expected`.
///
/// Accepts both `Bearer <token>` and the bare token form.
fn authorization_matches(value: &str, expected: &str) -> bool {
    let value = value.trim();
    if let Some(rest) = value.strip_prefix("Bearer ").or_else(|| value.strip_prefix("bearer ")) {
        if token_matches(rest.trim(), expected) {
            return true;
        }
    }
    token_matches(value, expected)
}

/// A sequenced SSE event stored in the replay ring buffer.
#[derive(Debug, Clone)]
struct SequencedEvent {
    seq: u64,
    frame: String,
    event_name: &'static str,
}

/// Bounded in-memory replay buffer keyed by monotonically increasing ids.
#[derive(Debug)]
struct ReplayBuffer {
    capacity: usize,
    next_seq: AtomicU64,
    events: Mutex<VecDeque<SequencedEvent>>,
}

impl ReplayBuffer {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            next_seq: AtomicU64::new(1),
            events: Mutex::new(VecDeque::with_capacity(capacity)),
        }
    }

    /// Assigns the next sequence id and records the event in the ring.
    fn push(&self, frame: String, event_name: &'static str) -> u64 {
        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst);
        let mut events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        if events.len() >= self.capacity {
            events.pop_front();
        }
        events.push_back(SequencedEvent {
            seq,
            frame,
            event_name,
        });
        seq
    }

    /// Returns buffered events with ids greater than `last_id`, in order.
    ///
    /// Also reports whether the buffer has already evicted events the client
    /// would have needed (i.e. the replay is truncated by capacity).
    fn replay_after(&self, last_id: u64) -> (Vec<SequencedEvent>, bool) {
        let events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        let truncated = events
            .front()
            .map(|first| first.seq > last_id.saturating_add(1))
            .unwrap_or(false);
        let replay = events
            .iter()
            .filter(|e| e.seq > last_id)
            .cloned()
            .collect();
        (replay, truncated)
    }
}

/// Parses the `Last-Event-ID` header value.
fn parse_last_event_id(value: &str) -> Option<u64> {
    value.trim().parse::<u64>().ok()
}

/// Renders an `id: <seq>` prefixed SSE frame.
fn frame_with_id(seq: u64, frame: &str) -> String {
    format!("id: {}\n{}", seq, frame)
}

/// Renders the `lagged` event frame for a receiver that fell behind.
fn build_lagged_event(dropped: u64) -> String {
    format!("event: lagged\ndata: {{\"dropped\":{}}}\n\n", dropped)
}

/// Shared shutdown signal used by the operational listeners.
///
/// The listener task stops accepting new connections once the watch value
/// becomes `true`, then waits for in-flight connections (including SSE
/// streams) to drain before returning.
pub type ShutdownRx = tokio::sync::watch::Receiver<bool>;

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

/// Records a truncated replay (client's Last-Event-ID predates the buffer).
#[cfg(feature = "metrics")]
fn record_sse_replay_truncated() {
    metrics::counter!("txwatch_sse_replay_truncated_total").increment(1);
}

/// Records a lagged SSE receiver.
#[cfg(feature = "metrics")]
fn record_sse_lagged() {
    metrics::counter!("txwatch_sse_lagged_total").increment(1);
}

#[cfg(not(feature = "metrics"))]
fn record_sse_client_connected() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_client_disconnected() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_event_sent(_event_name: &str) {}

#[cfg(not(feature = "metrics"))]
fn record_sse_replayed_event() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_replay_truncated() {}

#[cfg(not(feature = "metrics"))]
fn record_sse_lagged() {}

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
        /// Counts of alerts suppressed since the last delivered payload,
        /// carried on the delivery event just like on alert payloads and batch
        /// envelopes (Issue #745).
        suppressed_since_last: Option<std::collections::BTreeMap<String, u64>>,
    },
}

impl SseEvent {
    /// Creates a successful delivery event with no outcome details.
    pub fn delivery_success(webhook_id: Option<String>, detail: Option<String>) -> Self {
        SseEvent::Delivery {
            delivery_status: DeliveryStatus::Success,
            webhook_id,
            detail,
            suppressed_since_last: None,
        }
    }

    /// Creates a failed delivery event with no outcome details.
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
    let rule_name = extract_rule_name(msg);
    let envelope = serde_json::json!({
        "idempotency_key": idempotency_key,
        "cycle_id": cycle_id,
        "rule_name": rule_name,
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

/// Extracts the poll-cycle correlation id from an alert message, if present.
fn extract_cycle_id(msg: &str) -> Option<String> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(msg) {
        if let Some(cycle_id) = value.get("cycle_id").and_then(|v| v.as_str()) {
            return Some(cycle_id.to_string());
        }
    }
    None
}

/// Extracts the optional human-readable `rule_name` from an alert message
/// (Issue #633). Returns `None` when absent or `null`.
fn extract_rule_name(msg: &str) -> Option<String> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(msg) {
        if let Some(rule_name) = value.get("rule_name").and_then(|v| v.as_str()) {
            return Some(rule_name.to_string());
        }
    }
    None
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
    signing_secret: Option<String>,
    alert_rx: broadcast::Receiver<String>,
) -> anyhow::Result<()> {
    run_sse_server_with_dry_run(addr, expected_token, alert_rx, false).await
}

/// Serves the SSE stream on an already-bound listener, stopping accept once
/// `shutdown` flips to `true` and draining in-flight connections.
///
/// This is the mountable form used by the single-socket `--ops-addr` server
/// (Issue #654) so `/stream` can share a listener with `/metrics`.
pub async fn serve_sse_on_listener(
    listener: TcpListener,
    expected_token: Option<String>,
    alert_rx: broadcast::Receiver<String>,
    dry_run: bool,
    mut shutdown: ShutdownRx,
) -> anyhow::Result<()> {
    serve_sse_on_listener_with_buffer(
        listener,
        expected_token,
        alert_rx,
        dry_run,
        shutdown,
        DEFAULT_REPLAY_BUFFER_CAPACITY,
    )
    .await
}

/// Same as [`serve_sse_on_listener`], but with an explicit replay buffer size.
pub async fn serve_sse_on_listener_with_buffer(
    listener: TcpListener,
    expected_token: Option<String>,
    alert_rx: broadcast::Receiver<String>,
    dry_run: bool,
    mut shutdown: ShutdownRx,
    replay_capacity: usize,
) -> anyhow::Result<()> {
    let addr = listener.local_addr()?;
    info!(%addr, dry_run, replay_capacity, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);
    let replay = Arc::new(ReplayBuffer::new(replay_capacity));
    let mut connections = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (socket, _peer) = match accepted {
                    Ok(conn) => conn,
                    Err(e) => {
                        error!(error = %e, "SSE listener accept failed");
                        continue;
                    }
                };
                let token = expected_token.clone();
                let client_rx = alert_rx.resubscribe();
                let replay = replay.clone();
                connections.spawn(async move {
                    handle_sse_connection(socket, token, client_rx, dry_run, replay).await;
                });
            }
        }
    }

    // Drain in-flight connections: each handler finishes its current write
    // before returning, so no SSE frame is dropped mid-flight.
    while connections.join_next().await.is_some() {}

    Ok(())
}

/// Handles a single SSE client connection.
///
/// `delivery` selects whether the connection streams plain alert payloads
/// (`false`) or typed [`SseEvent`] frames (`true`).
async fn handle_sse_connection(
    socket: tokio::net::TcpStream,
    token: Option<Arc<String>>,
    mut client_rx: broadcast::Receiver<String>,
    dry_run: bool,
    replay: Arc<ReplayBuffer>,
) {
    let (reader, mut writer) = tokio::io::split(socket);
    let mut buf_reader = BufReader::new(reader);

    let mut request_line = String::new();
    if buf_reader.read_line(&mut request_line).await.is_err() || request_line.is_empty() {
        return;
    }

    let mut auth_ok = token.is_none();
    let mut last_event_id: Option<u64> = None;
    let mut line = String::new();
    loop {
        line.clear();
        if buf_reader.read_line(&mut line).await.is_err() || line.trim().is_empty() {
            break;
        }
        let lower = line.to_lowercase();
        if let Some(ref expected) = token {
            if lower.starts_with("authorization:") {
                let value = line["authorization:".len()..].trim();
                if authorization_matches(value, expected) {
                    auth_ok = true;
                }
            }
        }
        if lower.starts_with("last-event-id:") {
            last_event_id = parse_last_event_id(&line["last-event-id:".len()..]);
        }
    }

    if !auth_ok {
        warn!("SSE connection rejected: invalid or missing bearer token");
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

    // Replay buffered events newer than the client's Last-Event-ID before
    // switching to live delivery.
    let mut last_sent_seq = last_event_id.unwrap_or(0);
    if let Some(last_id) = last_event_id {
        let (replayed, truncated) = replay.replay_after(last_id);
        if truncated {
            warn!(
                last_event_id = last_id,
                capacity = replay.capacity,
                "SSE replay truncated: client Last-Event-ID predates replay buffer"
            );
            record_sse_replay_truncated();
        }
        for ev in replayed {
            let frame = frame_with_id(ev.seq, &ev.frame);
            if writer.write_all(frame.as_bytes()).await.is_err() {
                return;
            }
            if writer.flush().await.is_err() {
                return;
            }
            last_sent_seq = ev.seq;
            record_sse_replayed_event();
            record_sse_event_sent(ev.event_name);
        }
    }

    let mut keepalive = tokio::time::interval(SSE_KEEPALIVE_INTERVAL);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so the first keepalive fires after a
    // full interval of idleness.
    keepalive.tick().await;

    loop {
        tokio::select! {
            biased;
            _ = keepalive.tick() => {
                if writer.write_all(SSE_KEEPALIVE_FRAME.as_bytes()).await.is_err() {
                    break;
                }
                if writer.flush().await.is_err() {
                    break;
                }
            }
            received = client_rx.recv() => {
                match received {
                    Ok(msg) => {
                        let sse_msg = if dry_run {
                            build_dry_run_suppressed_event(&msg)
                        } else {
                            build_sse_event(&msg)
                        };
                        let seq = replay.push(sse_msg.clone(), "alert");
                        if seq <= last_sent_seq {
                            // Already delivered via replay; skip duplicate.
                            continue;
                        }
                        let frame = frame_with_id(seq, &sse_msg);
                        if writer.write_all(frame.as_bytes()).await.is_err() {
                            break;
                        }
                        if writer.flush().await.is_err() {
                            break;
                        }
                        last_sent_seq = seq;
                        record_sse_event_sent("alert");
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(dropped = n, "SSE client lagged behind broadcast channel");
                        record_sse_lagged();
                        let frame = build_lagged_event(n);
                        if writer.write_all(frame.as_bytes()).await.is_err() {
                            break;
                        }
                        if writer.flush().await.is_err() {
                            break;
                        }
                        record_sse_event_sent("lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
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
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    tokio::spawn(async move {
        if let Err(e) = serve_sse_on_listener(listener, expected_token, alert_rx, dry_run, shutdown_rx).await {
            error!(error = %e, "SSE server exited with error");
        }
    });

    Ok(())
}

/// Builds an explicit SSE frame indicating that an alert event was suppressed
/// because the server is running in dry-run mode (Issue #731).
fn build_dry_run_suppressed_event(msg: &str) -> String {
    let idempotency_key = extract_idempotency_key(msg);
    let cycle_id = extract_cycle_id(msg);
    let rule_name = extract_rule_name(msg);
    let payload = serde_json::json!({
        "dry_run": true,
        "suppressed": true,
        "idempotency_key": idempotency_key,
        "cycle_id": cycle_id,
        "rule_name": rule_name,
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
    event_rx: broadcast::Receiver<SseEvent>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    tokio::spawn(async move {
        if let Err(e) =
            serve_sse_events_on_listener(listener, expected_token, event_rx, dry_run, shutdown_rx)
                .await
        {
            error!(error = %e, "SSE server exited with error");
        }
    });

    Ok(())
}

/// Serves typed [`SseEvent`] frames on an already-bound listener, stopping
/// accept once `shutdown` flips to `true` and draining in-flight connections.
///
/// This is the mountable form used by the single-socket `--ops-addr` server
/// (Issue #654) so `/stream` can share a listener with `/metrics`.
pub async fn serve_sse_events_on_listener(
    listener: TcpListener,
    expected_token: Option<String>,
    event_rx: broadcast::Receiver<SseEvent>,
    dry_run: bool,
    mut shutdown: ShutdownRx,
) -> anyhow::Result<()> {
    serve_sse_events_on_listener_with_buffer(
        listener,
        expected_token,
        event_rx,
        dry_run,
        shutdown,
        DEFAULT_REPLAY_BUFFER_CAPACITY,
    )
    .await
}

/// Same as [`serve_sse_events_on_listener`], but with an explicit replay
/// buffer size.
pub async fn serve_sse_events_on_listener_with_buffer(
    listener: TcpListener,
    expected_token: Option<String>,
    event_rx: broadcast::Receiver<SseEvent>,
    dry_run: bool,
    mut shutdown: ShutdownRx,
    replay_capacity: usize,
) -> anyhow::Result<()> {
    let addr = listener.local_addr()?;
    info!(%addr, dry_run, replay_capacity, "SSE streaming server listening on GET /stream");

    let expected_token = expected_token.map(Arc::new);
    let replay = Arc::new(ReplayBuffer::new(replay_capacity));
    let mut connections = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (socket, _peer) = match accepted {
                    Ok(conn) => conn,
                    Err(e) => {
                        error!(error = %e, "SSE listener accept failed");
                        continue;
                    }
                };
                let token = expected_token.clone();
                let client_rx = event_rx.resubscribe();
                let replay = replay.clone();
                connections.spawn(async move {
                    handle_sse_event_connection(socket, token, client_rx, dry_run, replay).await;
                });
            }
        }
    }

    // Drain in-flight connections: each handler finishes its current write
    // before returning, so no SSE frame is dropped mid-flight.
    while connections.join_next().await.is_some() {}

    Ok(())
}

/// Handles a single SSE client connection streaming typed [`SseEvent`] frames.
async fn handle_sse_event_connection(
    socket: tokio::net::TcpStream,
    token: Option<Arc<String>>,
    mut client_rx: broadcast::Receiver<SseEvent>,
    dry_run: bool,
    replay: Arc<ReplayBuffer>,
) {
    let (reader, mut writer) = tokio::io::split(socket);
    let mut buf_reader = BufReader::new(reader);

    let mut request_line = String::new();
    if buf_reader.read_line(&mut request_line).await.is_err() || request_line.is_empty() {
        return;
    }

    let mut auth_ok = token.is_none();
    let mut last_event_id: Option<u64> = None;
    let mut line = String::new();
    loop {
        line.clear();
        if buf_reader.read_line(&mut line).await.is_err() || line.trim().is_empty() {
            break;
        }
        let lower = line.to_lowercase();
        if let Some(ref expected) = token {
            if lower.starts_with("authorization:") {
                let value = line["authorization:".len()..].trim();
                if authorization_matches(value, expected) {
                    auth_ok = true;
                }
            }
        }
        if lower.starts_with("last-event-id:") {
            last_event_id = parse_last_event_id(&line["last-event-id:".len()..]);
        }
    }

    if !auth_ok {
        warn!("SSE connection rejected: invalid or missing bearer token");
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

    // Replay buffered events newer than the client's Last-Event-ID before
    // switching to live delivery.
    let mut last_sent_seq = last_event_id.unwrap_or(0);
    if let Some(last_id) = last_event_id {
        let (replayed, truncated) = replay.replay_after(last_id);
        if truncated {
            warn!(
                last_event_id = last_id,
                capacity = replay.capacity,
                "SSE replay truncated: client Last-Event-ID predates replay buffer"
            );
            record_sse_replay_truncated();
        }
        for ev in replayed {
            let frame = frame_with_id(ev.seq, &ev.frame);
            if writer.write_all(frame.as_bytes()).await.is_err() {
                return;
            }
            if writer.flush().await.is_err() {
                return;
            }
            last_sent_seq = ev.seq;
            record_sse_replayed_event();
            record_sse_event_sent(ev.event_name);
        }
    }

    let mut keepalive = tokio::time::interval(SSE_KEEPALIVE_INTERVAL);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so the first keepalive fires after a
    // full interval of idleness.
    keepalive.tick().await;

    loop {
        tokio::select! {
            biased;
            _ = keepalive.tick() => {
                if writer.write_all(SSE_KEEPALIVE_FRAME.as_bytes()).await.is_err() {
                    break;
                }
                if writer.flush().await.is_err() {
                    break;
                }
            }
            received = client_rx.recv() => {
                match received {
                    Ok(event) => {
                        let sse_msg = if dry_run {
                            match &event {
                                SseEvent::Alert(payload) => build_dry_run_suppressed_event(payload),
                                SseEvent::Delivery { .. } => build_dry_run_suppressed_event("delivery"),
                            }
                        } else {
                            event.to_sse_frame()
                        };
                        let seq = replay.push(sse_msg.clone(), event.event_name());
                        if seq <= last_sent_seq {
                            // Already delivered via replay; skip duplicate.
                            continue;
                        }
                        let frame = frame_with_id(seq, &sse_msg);
                        if writer.write_all(frame.as_bytes()).await.is_err() {
                            break;
                        }
                        if writer.flush().await.is_err() {
                            break;
                        }
                        last_sent_seq = seq;
                        record_sse_event_sent(event.event_name());
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(dropped = n, "SSE client lagged behind broadcast channel");
                        record_sse_lagged();
                        let frame = build_lagged_event(n);
                        if writer.write_all(frame.as_bytes()).await.is_err() {
                            break;
                        }
                        if writer.flush().await.is_err() {
                            break;
                        }
                        record_sse_event_sent("lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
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
    fn sse_event_includes_cycle_id() {
        let msg = r#"{"contract_id":"C123","transaction_hash":"abc","rule_type":"large_transfer","cycle_id":"cyc-42"}"#;
        let event = build_sse_event(msg);
        assert!(event.contains("\"cycle_id\":\"cyc-42\""));
        assert!(event.contains("\"idempotency_key\":\"C123:abc:large_transfer\""));
    }

    #[test]
    fn delivery_event_includes_cycle_id() {
        let event = SseEvent::delivery_success_with_cycle(
            Some("wh-1".to_string()),
            None,
            Some("cyc-42".to_string()),
        );
        let frame = event.to_sse_frame();
        assert!(frame.contains("\"cycle_id\":\"cyc-42\""));
        assert!(frame.contains("\"delivery_status\":\"success\""));

        let failed = SseEvent::delivery_failed_with_cycle(
            None,
            Some("timeout".to_string()),
            Some("cyc-42".to_string()),
        );
        let frame = failed.to_sse_frame();
        assert!(frame.contains("\"cycle_id\":\"cyc-42\""));
        assert!(frame.contains("\"delivery_status\":\"failed\""));
    }

    #[test]
    fn dry_run_suppressed_event_includes_cycle_id() {
        let frame = build_dry_run_suppressed_event(
            r#"{"contract_id":"C1","transaction_hash":"h","rule_type":"r","cycle_id":"cyc-42"}"#,
        );
        assert!(frame.contains("\"cycle_id\":\"cyc-42\""));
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
        tx.send(SseEvent::delivery_success_with_cycle(
            Some("wh-1".to_string()),
            None,
            Some("cyc-42".to_string()),
        ))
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
        assert!(resp.contains("\"cycle_id\":\"cyc-42\""));
    }

    #[tokio::test]
    async fn stream_info_endpoint_returns_metadata() {
        let (tx, rx) = broadcast::channel(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        run_sse_server(addr, None, rx).await.unwrap();

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /stream/info HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();

        let mut buf = [0u8; 1024];
        let n = client.read(&mut buf).await.unwrap();
        let resp = String::from_utf8_lossy(&buf[..n]);

        assert!(resp.contains("200 OK"));
        assert!(resp.contains("application/json"));
        assert!(resp.contains("\"version\""));
        assert!(resp.contains("\"events\""));
        assert!(resp.contains("\"alert\""));
        assert!(resp.contains("\"delivery:success\""));
        assert!(resp.contains("\"delivery:failed\""));
        assert!(resp.contains("\"replay\""));
        assert!(resp.contains("false"));
        assert!(resp.contains("\"keepalive_secs\""));
    }
}
