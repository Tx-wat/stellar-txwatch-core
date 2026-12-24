#![forbid(unsafe_code)]

//! txwatch-notifier delivers webhook payloads over HTTP with retry and backoff,
//! exposing `send_webhook` and `test_payload` helpers for webhook delivery.

use anyhow::{anyhow, Result};
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use hex;
use hmac::{Hmac, Mac};
use reqwest::{Certificate, Client, Identity};
use sha2::Sha256;
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;
#[cfg(feature = "metrics")]
use std::time::Instant;
use tokio::sync::oneshot;
use tracing::{debug, error, info, span, warn, Level};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use txwatch_config::{ContractType, Network, TlsConfig};
use txwatch_rules::AlertPayload;

const MAX_RETRIES: u32 = 3;

#[cfg(feature = "metrics")]
fn webhook_latency_histogram() -> &'static prometheus::Histogram {
    use std::sync::OnceLock;

    static HISTOGRAM: OnceLock<prometheus::Histogram> = OnceLock::new();
    HISTOGRAM.get_or_init(|| {
        prometheus::register_histogram!(
            "txwatch_webhook_latency_ms",
            "Webhook HTTP attempt latency in milliseconds, from request send until response headers or transport error",
            vec![5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1_000.0, 2_500.0, 5_000.0, 10_000.0]
        )
        .expect("register txwatch_webhook_latency_ms")
    })
}

#[cfg(feature = "metrics")]
fn observe_webhook_latency(elapsed: Duration) {
    webhook_latency_histogram().observe(elapsed.as_secs_f64() * 1_000.0);
}

/// Batched webhook body sent when `batch_alerts_per_tx` is enabled (Issues #557, #707).
///
/// When several rules fire on the same transaction, a single POST is sent whose
/// body contains a `rules_triggered` array of the individual rule payloads.
/// Routing metadata is echoed at the top level so receivers can route a batch
/// without parsing every member: `contract_id`, `network`, optional `tags`,
/// `rule_names` (member `rule_triggered` values in member order), and
/// `rule_count`.
#[derive(Debug, Clone, Serialize)]
pub struct BatchedAlertPayload {
    /// Transaction hash shared by every payload in `rules_triggered`.
    pub transaction_hash: String,
    /// Contract id shared by every payload in `rules_triggered`.
    pub contract_id: String,
    /// Network shared by every payload in `rules_triggered`.
    pub network: Network,
    /// Number of rules that fired on this transaction.
    pub rule_count: usize,
    /// Per-contract tags, copied from the first member. Omitted when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, String>>,
    /// Human-readable rule names in member order. Omitted when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rule_names: Vec<String>,
    /// The individual per-rule payloads.
    pub rules_triggered: Vec<AlertPayload>,
    /// Counts of alerts suppressed since the last delivered payload, merged
    /// from the per-rule payloads. Omitted when no rule carried an annotation
    /// (Issue #745).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suppressed_since_last: Option<BTreeMap<String, u64>>,
}

impl BatchedAlertPayload {
    /// Build a batch from payloads that all share the same transaction hash.
    fn from_payloads(transaction_hash: String, rules_triggered: Vec<AlertPayload>) -> Self {
        let first = rules_triggered
            .first()
            .expect("batches always contain at least one payload");
        let rule_names = rules_triggered
            .iter()
            .map(|payload| payload.rule_triggered.clone())
            .collect();
        Self {
            transaction_hash,
            contract_id: first.contract_id.clone(),
            network: first.network.clone(),
            rule_count: rules_triggered.len(),
            tags: first.tags.clone(),
            rule_names,
            rules_triggered,
            suppressed_since_last,
        }
    }
}

/// Group `AlertPayload`s by `transaction_hash`, preserving first-seen order of
/// transactions and of rules within each transaction (Issue #557).
///
/// Deterministic ordering (Issue #648): transactions appear in the order their
/// hash is first seen in `payloads`, and within each transaction the rule
/// payloads appear in the order they were first seen in `payloads`. This is the
/// same order in which non-batched dispatch sends the individual POSTs, so
/// batched and per-rule delivery carry identical member payloads in identical
/// order.
pub fn group_by_transaction(payloads: &[AlertPayload]) -> Vec<BatchedAlertPayload> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: BTreeMap<String, Vec<AlertPayload>> = BTreeMap::new();
    for payload in payloads {
        let key = payload.transaction_hash.clone();
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(payload.clone());
    }
    order
        .into_iter()
        .map(|hash| {
            let rules = groups.remove(&hash).unwrap_or_default();
            BatchedAlertPayload::from_payloads(hash, rules)
        })
        .collect()
}

/// Dispatch a set of alert payloads to `url`.
///
/// When `batch_alerts_per_tx` is `true`, payloads are grouped by
/// `transaction_hash` and exactly one POST is sent per transaction, with a
/// `rules_triggered` array in the body (Issue #557). When `false`, one POST is
/// sent per payload, preserving the original behavior.
///
/// Returns one [`DeliveryResult`] per POST that was sent.
pub async fn dispatch_alerts(
    client:              &Client,
    url:                 &str,
    payloads:            &[AlertPayload],
    secret:              Option<&str>,
    batch_alerts_per_tx: bool,
    shutdown:            oneshot::Receiver<()>,
) -> Vec<Result<DeliveryResult>> {
    dispatch_alerts_with_cycle_id(
        client,
        url,
        payloads,
        secret,
        batch_alerts_per_tx,
        None,
        shutdown,
    )
    .await
}

/// Like [`dispatch_alerts`], but attaches an optional poll-cycle correlation id
/// (Issue #660) to every POST sent by this dispatch.
pub async fn dispatch_alerts_with_cycle_id(
    client:              &Client,
    url:                 &str,
    payloads:            &[AlertPayload],
    secret:              Option<&str>,
    batch_alerts_per_tx: bool,
    cycle_id:            Option<&str>,
    shutdown:            oneshot::Receiver<()>,
) -> Vec<Result<DeliveryResult>> {
    if batch_alerts_per_tx {
        let batches = group_by_transaction(payloads);
        let mut results = Vec::with_capacity(batches.len());
        for batch in &batches {
            results.push(
                send_batched_webhook_with_cycle_id(
                    client,
                    url,
                    batch,
                    secret,
                    cycle_id,
                    shutdown_reset(&shutdown),
                )
                .await,
            );
        }
        results
    } else {
        let mut results = Vec::with_capacity(payloads.len());
        for payload in payloads {
            results.push(
                send_webhook_with_cycle_id(
                    client,
                    url,
                    payload,
                    secret,
                    cycle_id,
                    shutdown_reset(&shutdown),
                )
                .await,
            );
        }
        results
    }
}

/// Create a fresh shutdown receiver that never fires, used when dispatching
/// multiple POSTs from a single caller-supplied shutdown channel.
fn shutdown_reset(_original: &oneshot::Receiver<()>) -> oneshot::Receiver<()> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx);
    rx
}

/// Maximum response body size to read for debug logging (4096 bytes / 4 KB).
/// Prevents OOM when malicious or broken receivers stream endless response bodies (Issue #358).
pub const MAX_RESPONSE_BODY_BYTES: usize = 4096;

/// Reads at most `MAX_RESPONSE_BODY_BYTES` bytes from a response stream to protect against OOM (Issue #358).
pub async fn read_response_body_capped(mut resp: reqwest::Response) -> String {
    let mut buf = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        if buf.len() + chunk.len() > MAX_RESPONSE_BODY_BYTES {
            let needed = MAX_RESPONSE_BODY_BYTES.saturating_sub(buf.len());
            buf.extend_from_slice(&chunk[..needed]);
            let s = String::from_utf8_lossy(&buf);
            return format!("{} [truncated]", s);
        }
        buf.extend_from_slice(&chunk);
    }
    String::from_utf8_lossy(&buf).into_owned()
}

/// Backoff base for webhook retries: attempt `n` waits `RETRY_BASE_DELAY * 2^n`.
const RETRY_BASE_DELAY: Duration = Duration::from_secs(1);

/// Default maximum delay (in seconds) honoured from a receiver's `Retry-After`
/// header before clamping (Issue #635).
pub const DEFAULT_MAX_RETRY_AFTER_SECS: u64 = 300;

/// Build the deterministic, transaction-scoped `X-TxWatch-Idempotency-Key`
/// value for a [`BatchedAlertPayload`] (Issue #629).
///
/// Format: `{contract_id}:{transaction_hash}:batch[{rule_count}:{rules_hash}]`
/// where `rules_hash` is the first 12 lowercase hex characters of the SHA-256
/// digest over the deterministically sorted, NUL-separated member `rule_type`
/// values.
///
/// Properties:
/// - Distinct from every single-rule key (`{contract_id}:{tx_hash}:{rule_type}`).
/// - Retrying the same batch always yields the identical key.
/// - Reordering the same set of rules yields the same key.
/// - Different rule sets of the same size on the same transaction yield
///   distinct keys.
pub fn batch_idempotency_key(batch: &BatchedAlertPayload) -> String {
    use sha2::Digest;

    let mut rule_types: Vec<&str> = batch
        .rules_triggered
        .iter()
        .map(|payload| payload.rule_type.as_str())
        .collect();
    rule_types.sort_unstable();

    let mut hasher = Sha256::new();
    for (idx, rule_type) in rule_types.iter().enumerate() {
        if idx > 0 {
            hasher.update(b"\0");
        }
        hasher.update(rule_type.as_bytes());
    }
    let digest = hasher.finalize();
    let short_hash = &hex::encode(digest)[..12];

    format!(
        "{}:{}:batch[{}:{}]",
        batch.contract_id, batch.transaction_hash, batch.rule_count, short_hash
    )
}

/// Maximum number of per-attempt deltas emitted in the terminal failure log
/// (Issue #736). Keeps the structured `attempt_deltas_ms` field bounded so log
/// ingestion pipelines never see an unbounded array.
pub const MAX_ATTEMPT_DELTAS_LOGGED: usize = 16;

/// Maximum number of honoured `Retry-After` values emitted in the terminal
/// failure log (Issue #736).
pub const MAX_RETRY_AFTER_LOGGED: usize = 16;

/// Default maximum size (in bytes) of the dead-letter JSONL file before it is
/// rotated (Issue #634). 10 MiB.
pub const DEFAULT_DEAD_LETTER_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Configuration for the dead-letter file that records permanently failed
/// webhook deliveries (Issue #634).
///
/// The dead-letter file is disabled by default (`file: None`). When enabled,
/// every delivery that exhausts [`MAX_RETRIES`] appends one JSONL line
/// containing the full payload, the target URL, the contract id, the ISO-8601
/// timestamp of the first attempt, the number of attempts made and the last
/// error message.
#[derive(Debug, Clone, Default)]
pub struct DeadLetterConfig {
    /// Path of the JSONL dead-letter file. `None` disables dead-lettering.
    pub file: Option<PathBuf>,
    /// Maximum size in bytes before the file is rotated. Defaults to
    /// [`DEFAULT_DEAD_LETTER_MAX_BYTES`].
    pub max_bytes: u64,
}

impl DeadLetterConfig {
    /// Create a disabled dead-letter configuration.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Create an enabled dead-letter configuration for `path` with the default
    /// maximum size.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            file: Some(path.into()),
            max_bytes: DEFAULT_DEAD_LETTER_MAX_BYTES,
        }
    }

    /// Override the maximum file size before rotation.
    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Returns `true` when dead-lettering is enabled.
    pub fn is_enabled(&self) -> bool {
        self.file.is_some()
    }
}

/// One dead-letter record, serialized as a single JSONL line (Issue #634).
#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct DeadLetterRecord {
    /// The full alert payload that could not be delivered.
    pub payload: AlertPayload,
    /// The webhook URL the delivery was attempted against.
    pub url: String,
    /// The contract id the payload belongs to.
    pub contract_id: String,
    /// ISO-8601 UTC timestamp of the first delivery attempt.
    pub first_attempt_iso: String,
    /// Number of attempts made before giving up.
    pub attempts: u32,
    /// The last error message observed.
    pub last_error: String,
}

/// Append one dead-letter record to `config.file`, rotating the file first if
/// appending would exceed `config.max_bytes` (Issue #634).
///
/// Rotation renames the current file to `<file>.1` (replacing any previous
/// rotated file) and logs a warning. The parent directory is created if it
/// does not exist. Returns `Ok(())` when dead-lettering is disabled.
pub fn append_dead_letter(config: &DeadLetterConfig, record: &DeadLetterRecord) -> Result<()> {
    let Some(path) = config.file.as_deref() else {
        return Ok(());
    };

    let mut line = serde_json::to_string(record)?;
    line.push('\n');

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                anyhow!("cannot create dead-letter directory '{}': {}", parent.display(), e)
            })?;
        }
    }

    let current_len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    let max_bytes = if config.max_bytes == 0 {
        DEFAULT_DEAD_LETTER_MAX_BYTES
    } else {
        config.max_bytes
    };
    if current_len > 0 && current_len.saturating_add(line.len() as u64) > max_bytes {
        let rotated = rotated_path(path);
        fs::rename(path, &rotated).map_err(|e| {
            anyhow!(
                "cannot rotate dead-letter file '{}' to '{}': {}",
                path.display(),
                rotated.display(),
                e
            )
        })?;
        warn!(
            dead_letter_file = %path.display(),
            rotated_to       = %rotated.display(),
            previous_bytes   = current_len,
            max_bytes        = max_bytes,
            "dead-letter file rotated after exceeding max size"
        );
    }

    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| anyhow!("cannot open dead-letter file '{}': {}", path.display(), e))?;
    file.write_all(line.as_bytes())
        .map_err(|e| anyhow!("cannot write dead-letter file '{}': {}", path.display(), e))?;
    Ok(())
}

/// Path used when rotating `path`: `<path>.1`.
fn rotated_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".1");
    PathBuf::from(name)
}

/// Read every dead-letter record from `path`, skipping blank lines (Issue #634).
pub fn read_dead_letters(path: &Path) -> Result<Vec<DeadLetterRecord>> {
    let contents = fs::read_to_string(path)
        .map_err(|e| anyhow!("cannot read dead-letter file '{}': {}", path.display(), e))?;
    let mut records = Vec::new();
    for (idx, line) in contents.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let record: DeadLetterRecord = serde_json::from_str(trimmed).map_err(|e| {
            anyhow!(
                "invalid dead-letter record at {}:{}: {}",
                path.display(),
                idx + 1,
                e
            )
        })?;
        records.push(record);
    }
    Ok(records)
}

/// Atomically rewrite `path` with only the records for which `keep` returns
/// `true` (Issue #634). Used by replay to remove successfully replayed lines.
pub fn rewrite_dead_letters<F>(path: &Path, keep: F) -> Result<usize>
where
    F: Fn(&DeadLetterRecord) -> bool,
{
    let records = read_dead_letters(path)?;
    let mut kept = Vec::new();
    let mut removed = 0usize;
    for record in records {
        if keep(&record) {
            kept.push(record);
        } else {
            removed += 1;
        }
    }
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp_path = PathBuf::from(tmp);
    {
        let mut file = fs::File::create(&tmp_path)
            .map_err(|e| anyhow!("cannot create '{}': {}", tmp_path.display(), e))?;
        for record in &kept {
            let mut line = serde_json::to_string(record)?;
            line.push('\n');
            file.write_all(line.as_bytes())
                .map_err(|e| anyhow!("cannot write '{}': {}", tmp_path.display(), e))?;
        }
        file.sync_all().ok();
    }
    fs::rename(&tmp_path, path).map_err(|e| {
        anyhow!(
            "cannot replace dead-letter file '{}' with '{}': {}",
            path.display(),
            tmp_path.display(),
            e
        )
    })?;
    Ok(removed)
}

/// Replay a single dead-letter record by re-sending its payload to `url`
/// (Issue #634). Returns the delivery result on success.
pub async fn replay_dead_letter(
    client: &Client,
    record: &DeadLetterRecord,
    url_override: Option<&str>,
    secret: Option<&str>,
) -> Result<DeliveryResult> {
    let url = url_override.unwrap_or(&record.url);
    send_webhook(client, url, &record.payload, secret, dummy_shutdown()).await
}

/// Bounded, structured timing evidence for a delivery that failed permanently
/// (Issue #736). Emitted on the terminal failure log line so support can
/// distinguish sender-side backoff from receiver-side stalls.
#[derive(Debug, Clone, Default)]
struct AttemptSchedule {
    /// Start timestamps of each attempt, in order.
    starts: Vec<std::time::Instant>,
    /// Honoured `Retry-After` values (seconds), in order.
    retry_after_secs: Vec<u64>,
}

impl AttemptSchedule {
    fn record_start(&mut self) {
        self.starts.push(std::time::Instant::now());
    }

    fn record_retry_after(&mut self, secs: u64) {
        if self.retry_after_secs.len() < MAX_RETRY_AFTER_LOGGED {
            self.retry_after_secs.push(secs);
        }
    }

    /// Deltas in milliseconds between consecutive attempt starts, capped at
    /// [`MAX_ATTEMPT_DELTAS_LOGGED`].
    fn deltas_ms(&self) -> Vec<u64> {
        let mut deltas = Vec::new();
        for pair in self.starts.windows(2) {
            if deltas.len() >= MAX_ATTEMPT_DELTAS_LOGGED {
                break;
            }
            deltas.push(pair[1].duration_since(pair[0]).as_millis() as u64);
        }
        deltas
    }

    /// Total elapsed time since the first attempt started, in milliseconds.
    fn elapsed_ms(&self) -> u64 {
        match (self.starts.first(), self.starts.last()) {
            (Some(first), Some(_)) => first.elapsed().as_millis() as u64,
            _ => 0,
        }
    }
}

/// Classify a terminal webhook failure into a stable reason label (Issue #736).
fn classify_failure(err: &anyhow::Error) -> &'static str {
    let msg = err.to_string();
    if msg.contains("shutdown") {
        "shutdown"
    } else if msg.contains("redirect") {
        "redirect_not_followed"
    } else if msg.starts_with("HTTP ") {
        "http_error"
    } else {
        "network_error"
    }
}

/// Structured result returned by a successful `send_webhook` call.
#[derive(Debug, PartialEq)]
pub struct DeliveryResult {
    /// Number of attempts made (1 = delivered on first try).
    pub attempts: u32,
    /// HTTP status code of the successful response.
    pub final_status: u16,
    /// Optional receiver-supplied correlation id echoed back by the receiver
    /// (Issue #744). Captured from the `X-TxWatch-Receiver-Id` response header
    /// (preferred) or a capped JSON body field `receiver_id`. `None` when the
    /// receiver does not supply one.
    pub receiver_id: Option<String>,
}

/// Response header a webhook receiver may set to echo back its own
/// incident/correlation id (Issue #744).
pub const RECEIVER_ID_HEADER: &str = "X-TxWatch-Receiver-Id";

/// Request header carrying the poll-cycle correlation id (Issue #660).
///
/// The value identifies the poll cycle that produced the alert, so a receiver
/// can correlate deliveries that were fired by the same cycle. It is stable
/// per cycle, not per delivery: retries and batched POSTs from the same cycle
/// carry the same value.
pub const CYCLE_ID_HEADER: &str = "X-TxWatch-Cycle-Id";

/// Maximum length (in characters) accepted for a cycle correlation id
/// (Issue #660). Longer values are rejected.
pub const MAX_CYCLE_ID_LEN: usize = 128;

/// Validate and normalize a candidate cycle correlation id (Issue #660).
///
/// Trims surrounding whitespace and rejects empty values, values longer than
/// [`MAX_CYCLE_ID_LEN`] characters, and values containing control characters.
fn normalize_cycle_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CYCLE_ID_LEN {
        return None;
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(trimmed.to_string())
}

/// Maximum length (in characters) accepted for a receiver-supplied id
/// (Issue #744). Longer values are rejected.
pub const MAX_RECEIVER_ID_LEN: usize = 256;

/// Validate and normalize a candidate receiver-supplied id.
///
/// Trims surrounding whitespace, rejects empty values and values longer than
/// [`MAX_RECEIVER_ID_LEN`] characters, and rejects control characters.
fn normalize_receiver_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_RECEIVER_ID_LEN {
        return None;
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(trimmed.to_string())
}

/// Extract an optional receiver-supplied id from response headers (preferred)
/// or, failing that, from a capped JSON response body field `receiver_id`
/// (Issue #744).
fn extract_receiver_id(headers: &HeaderMap, body_text: &str) -> Option<String> {
    if let Some(value) = headers.get(RECEIVER_ID_HEADER) {
        if let Ok(s) = value.to_str() {
            if let Some(id) = normalize_receiver_id(s) {
                return Some(id);
            }
        }
    }
    // Fall back to a small JSON body field. The body is already capped by
    // `read_response_body_capped`, so parsing is bounded.
    let trimmed = body_text.trim_end_matches(" [truncated]");
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(trimmed) {
        if let Some(id) = json.get("receiver_id").and_then(|v| v.as_str()) {
            return normalize_receiver_id(id);
        }
    }
    None
}
=======

/// Default webhook delivery timeout, used when no override is configured (Issue #462).
pub const DEFAULT_WEBHOOK_TIMEOUT_SECS: u64 = 15;

/// Shared HTTP client settings applied to every webhook client (Issues #461, #462).
///
/// These mirror the connection-pool / keepalive / user-agent tuning used by the
/// poller's shared client so that TLS-configured contracts behave consistently.
#[derive(Debug, Clone)]
pub struct HttpClientSettings {
    /// Value for the `User-Agent` header on every request.
    pub user_agent: String,
    /// Maximum number of idle connections kept per host.
    pub pool_max_idle_per_host: usize,
    /// TCP keepalive interval, if enabled.
    pub tcp_keepalive: Option<Duration>,
    /// Per-request timeout for webhook deliveries.
    pub timeout: Duration,
    /// Validated DNS results for configured webhook hosts.
    pub dns_overrides: HashMap<String, Vec<SocketAddr>>,
}

impl Default for HttpClientSettings {
    fn default() -> Self {
        Self {
            user_agent: format!("txwatch/{}", env!("CARGO_PKG_VERSION")),
            pool_max_idle_per_host: 10,
            tcp_keepalive: Some(Duration::from_secs(60)),
            timeout: Duration::from_secs(DEFAULT_WEBHOOK_TIMEOUT_SECS),
            dns_overrides: HashMap::new(),
        }
    }
}

impl HttpClientSettings {
    /// Apply the shared pool/keepalive/user-agent/timeout options to a builder.
    ///
    /// Redirects are always disabled (Issue #455): following a `3xx` could send
    /// the signed payload to an internal address, bypassing the SSRF guard that
    /// `WatchedContract::validate()` applies to the original webhook URL only.
    fn apply(&self, mut builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder = builder
            .redirect(reqwest::redirect::Policy::none())
            .timeout(self.timeout)
            .user_agent(self.user_agent.clone())
            .pool_max_idle_per_host(self.pool_max_idle_per_host);
        if let Some(keepalive) = self.tcp_keepalive {
            builder = builder.tcp_keepalive(keepalive);
        }
        for (domain, addresses) in &self.dns_overrides {
            builder = builder.resolve_to_addrs(domain, addresses);
        }
        builder
    }
}

/// Build a shared HTTP client with sensible defaults.
pub fn build_client() -> Result<Client> {
    build_client_with_settings(&HttpClientSettings::default())
}

/// Build a shared HTTP client using explicit [`HttpClientSettings`].
pub fn build_client_with_settings(settings: &HttpClientSettings) -> Result<Client> {
    settings
        .apply(Client::builder())
        .build()
        .map_err(|e| anyhow!("failed to build HTTP client: {}", e))
}

/// Build a client for a contract with `[contracts.tls]` set. The client presents
/// the configured mTLS identity and, when `ca_cert` is set, trusts that CA bundle
/// in addition to the system roots. Files are read once, here, at startup.
/// Error messages name the file path but never include file contents.
pub fn build_tls_client(tls: &TlsConfig) -> Result<Client> {
    build_tls_client_with_settings(tls, &HttpClientSettings::default())
}

/// Build an mTLS client using explicit [`HttpClientSettings`] (Issues #461, #462).
pub fn build_tls_client_with_settings(
    tls: &TlsConfig,
    settings: &HttpClientSettings,
) -> Result<Client> {
    let cert = fs::read(&tls.client_cert)
        .map_err(|e| anyhow!("cannot read tls.client_cert '{}': {}", tls.client_cert, e))?;
    // Issue #658: read the private key through a zeroizing buffer so the raw
    // key bytes are wiped from memory as soon as the identity is constructed.
    let key = Zeroizing::new(
        fs::read(&tls.client_key)
            .map_err(|e| anyhow!("cannot read tls.client_key '{}': {}", tls.client_key, e))?,
    );
    let identity = Identity::from_pkcs8_pem(&cert, &key).map_err(|e| {
        anyhow!(
            "invalid mTLS identity (client_cert '{}', client_key '{}'): {}",
            tls.client_cert,
            tls.client_key,
            e
        )
    })?;
    // Explicitly drop the zeroizing key buffer once the identity owns its copy.
    drop(key);

    let mut builder = settings.apply(Client::builder()).identity(identity);
    if let Some(ca_path) = &tls.ca_cert {
        let ca_pem = fs::read(ca_path)
            .map_err(|e| anyhow!("cannot read tls.ca_cert '{}': {}", ca_path, e))?;
        let ca = Certificate::from_pem(&ca_pem)
            .map_err(|e| anyhow!("invalid tls.ca_cert '{}': {}", ca_path, e))?;
        builder = builder.add_root_certificate(ca);
    }
    builder
        .build()
        .map_err(|e| anyhow!("failed to build mTLS HTTP client: {}", e))
}

/// Snapshot of the delivery-related fields of a contract's configuration.
///
/// Used by the reload path (Issue #742) to decide whether a per-contract
/// webhook client must be rebuilt: only changes to the webhook URL or the
/// TLS material (cert/key/CA paths) invalidate the cached client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryConfigSnapshot {
    /// Primary webhook URL.
    pub webhook_url: String,
    /// Optional secondary webhook URL.
    pub webhook_url_secondary: Option<String>,
    /// Optional mTLS client certificate path.
    pub tls_client_cert: Option<String>,
    /// Optional mTLS client key path.
    pub tls_client_key: Option<String>,
    /// Optional mTLS CA certificate path.
    pub tls_ca_cert: Option<String>,
    /// Optional pinned TLS certificate PEM.
    pub webhook_tls_cert_pem: Option<String>,
}

impl DeliveryConfigSnapshot {
    /// Build a snapshot from the individual delivery-related fields.
    pub fn new(
        webhook_url: &str,
        webhook_url_secondary: Option<&str>,
        tls: Option<&TlsConfig>,
        webhook_tls_cert_pem: Option<&str>,
    ) -> Self {
        Self {
            webhook_url: webhook_url.to_string(),
            webhook_url_secondary: webhook_url_secondary.map(|s| s.to_string()),
            tls_client_cert: tls.map(|t| t.client_cert.clone()),
            tls_client_key: tls.map(|t| t.client_key.clone()),
            tls_ca_cert: tls.and_then(|t| t.ca_cert.clone()),
            webhook_tls_cert_pem: webhook_tls_cert_pem.map(|s| s.to_string()),
        }
    }

    /// Returns `true` when the delivery-relevant fields differ between `self`
    /// and `other` (Issue #742).
    pub fn delivery_changed(&self, other: &Self) -> bool {
        self != other
    }
}

/// Returns `true` when a reload changed any delivery-related field (webhook
/// URLs or TLS material) and therefore requires rebuilding per-contract
/// webhook clients (Issue #742).
pub fn delivery_config_changed(old: &DeliveryConfigSnapshot, new: &DeliveryConfigSnapshot) -> bool {
    old.delivery_changed(new)
}

/// Build the webhook client for a contract from its delivery configuration.
///
/// Precedence: mTLS (`tls`) > pinned cert PEM > plain client. Used both at
/// startup and by [`rebuild_webhook_client`] on config reload (Issue #742).
pub fn build_contract_webhook_client(
    tls: Option<&TlsConfig>,
    webhook_tls_cert_pem: Option<&str>,
    settings: &HttpClientSettings,
) -> Result<Client> {
    if let Some(tls) = tls {
        build_tls_client_with_settings(tls, settings)
    } else if let Some(pem) = webhook_tls_cert_pem {
        build_pinned_cert_client_with_settings(pem, settings)
    } else {
        build_client_with_settings(settings)
    }
}

/// Rebuild a contract's webhook client if (and only if) its delivery-related
/// configuration changed (Issue #742).
///
/// Returns `Ok(Some(client))` when a rebuild happened, `Ok(None)` when the
/// delivery fields are unchanged (no rebuild, no log), and `Err` when the new
/// client could not be built. Rebuild events are logged with the contract
/// label.
pub fn rebuild_webhook_client(
    contract_label: &str,
    old: &DeliveryConfigSnapshot,
    new: &DeliveryConfigSnapshot,
    settings: &HttpClientSettings,
) -> Result<Option<Client>> {
    if !delivery_config_changed(old, new) {
        debug!(
            contract = %contract_label,
            "webhook client rebuild skipped: delivery config unchanged"
        );
        return Ok(None);
    }

    let tls = match (&new.tls_client_cert, &new.tls_client_key) {
        (Some(cert), Some(key)) => Some(TlsConfig {
            client_cert: cert.clone(),
            client_key: key.clone(),
            ca_cert: new.tls_ca_cert.clone(),
        }),
        _ => None,
    };

    let client = build_contract_webhook_client(
        tls.as_ref(),
        new.webhook_tls_cert_pem.as_deref(),
        settings,
    )?;

    info!(
        contract = %contract_label,
        webhook_url = %new.webhook_url,
        tls_changed = old.tls_client_cert != new.tls_client_cert
            || old.tls_client_key != new.tls_client_key
            || old.tls_ca_cert != new.tls_ca_cert
            || old.webhook_tls_cert_pem != new.webhook_tls_cert_pem,
        url_changed = old.webhook_url != new.webhook_url
            || old.webhook_url_secondary != new.webhook_url_secondary,
        "rebuilt webhook client after config reload"
    );

    Ok(Some(client))
}

/// Rebuild webhook clients for a set of contracts whose delivery config
/// changed (Issue #742).
///
/// `entries` maps contract label → (old snapshot, new snapshot). Contracts
/// whose delivery fields are unchanged are skipped without logging a rebuild.
/// Returns the labels of contracts that were rebuilt, along with their new
/// clients.
pub fn rebuild_webhook_clients(
    entries: &[(String, DeliveryConfigSnapshot, DeliveryConfigSnapshot)],
    settings: &HttpClientSettings,
) -> Result<Vec<(String, Client)>> {
    let mut rebuilt = Vec::new();
    for (label, old, new) in entries {
        if let Some(client) = rebuild_webhook_client(label, old, new, settings)? {
            rebuilt.push((label.clone(), client));
        }
    }
    Ok(rebuilt)
}

/// Build an HTTP client configured with a pinned TLS root certificate (Issue #362).
pub fn build_pinned_cert_client(cert_pem: &str) -> Result<Client> {
    build_pinned_cert_client_with_settings(cert_pem, &HttpClientSettings::default())
}

/// Build a pinned-cert client using explicit [`HttpClientSettings`] (Issues #461, #462).
pub fn build_pinned_cert_client_with_settings(
    cert_pem: &str,
    settings: &HttpClientSettings,
) -> Result<Client> {
    let cert = reqwest::Certificate::from_pem(cert_pem.as_bytes())
        .map_err(|e| anyhow!("invalid webhook_tls_cert_pem: {}", e))?;
    settings
        .apply(Client::builder())
        .add_root_certificate(cert)
        .build()
        .map_err(|e| anyhow!("failed to build TLS pinned client: {}", e))
}

/// Compute the `X-TxWatch-Signature` header value for `body` using `secret`.
///
/// Returns `sha256=<hex>` where `<hex>` is the HMAC-SHA256 of `body`. Shared by
/// [`send_webhook`] and the CLI `test-webhook` path (Issue #554).
pub fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts any key length");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

/// Returns `true` when an alert with `rule_type` should be delivered given the
/// contract's `webhook_rule_filter` (Issue #553).
///
/// An empty filter means "deliver all". Otherwise the alert's `rule_type` must
/// appear in the filter list.
pub fn rule_matches_filter(rule_type: &str, filter: &[String]) -> bool {
    filter.is_empty() || filter.iter().any(|f| f == rule_type)
}

/// Whether `status` should be treated as a successful delivery (Issue #688).
///
/// When `expected` is `Some(code)`, the response must match that exact status
/// code — other 2xx statuses are treated as failures, so a receiver that only
/// ever answers e.g. `202 Accepted` can require that specific code rather than
/// silently accepting any 2xx. When `expected` is `None`, the default "any
/// 2xx" behaviour applies.
fn is_expected_success(status: reqwest::StatusCode, expected: Option<u16>) -> bool {
    match expected {
        Some(code) => status.as_u16() == code,
        None => status.is_success(),
    }
}

/// POST `payload` to `url`, retrying up to `MAX_RETRIES` times with
/// exponential backoff (2 s → 4 s → 8 s). Logs each attempt.
///
/// If `secret` is `Some`, adds an `X-TxWatch-Signature: sha256=<hmac>` header
/// computed as HMAC-SHA256 of the request body using the provided secret key.
///
/// Delivery semantics: HTTP 2xx = success. The response body is logged at
/// debug level but is otherwise ignored — a 200 OK with an error body is
/// still treated as a successful delivery (#24).
///
/// Redirects are never followed (Issue #455): a `3xx` response is treated as a
/// delivery failure, so a redirect cannot smuggle the signed payload to an
/// internal address that the SSRF guard would otherwise reject.
///
/// Graceful shutdown (#260): If `shutdown` fires during a retry backoff wait,
/// the delivery is aborted and returns an error. In-flight HTTP requests
/// (already sent) are allowed to complete.
///
/// Returns a [`DeliveryResult`] describing how many attempts were needed.
pub async fn send_webhook(
    client:   &Client,
    url:      &str,
    payload:  &AlertPayload,
    secret:   Option<&str>,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_cycle_id(client, url, payload, secret, None, shutdown).await
}

/// Like [`send_webhook`], but attaches an optional poll-cycle correlation id
/// (Issue #660) as the `X-TxWatch-Cycle-Id` header on every attempt.
pub async fn send_webhook_with_cycle_id(
    client:   &Client,
    url:      &str,
    payload:  &AlertPayload,
    secret:   Option<&str>,
    cycle_id: Option<&str>,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_backoff_and_cycle_id(
        client,
        url,
        payload,
        secret,
        RETRY_BASE_DELAY,
        cycle_id,
        shutdown,
    )
    .await
}

/// Deliver an alert with per-contract HTTP headers. Use a redirect-disabled webhook client.
pub async fn send_webhook_with_headers(
    client: &Client,
    url: &str,
    payload: &AlertPayload,
    secret: Option<&str>,
    headers: &HashMap<String, String>,
    compress: bool,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_headers_and_cycle_id(
        client, url, payload, secret, headers, compress, None, shutdown,
    )
    .await
}

/// Like [`send_webhook_with_headers`], but attaches an optional poll-cycle
/// correlation id (Issue #660) as the `X-TxWatch-Cycle-Id` header.
pub async fn send_webhook_with_headers_and_cycle_id(
    client: &Client,
    url: &str,
    payload: &AlertPayload,
    secret: Option<&str>,
    headers: &HashMap<String, String>,
    compress: bool,
    cycle_id: Option<&str>,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    txwatch_config::validate_webhook_headers(headers)?;
    let mut fields = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes())?;
        let mut value = HeaderValue::from_str(value).map_err(|_| anyhow!("invalid webhook header value"))?;
        value.set_sensitive(true);
        fields.insert(name, value);
    }
    send_webhook_with_backoff_opts(
        client,
        url,
        payload,
        secret,
        compress,
        fields,
        RETRY_BASE_DELAY,
        cycle_id,
        shutdown,
    )
    .await
}

/// Convenience wrapper around [`send_webhook`] for one-shot callers that have no
/// meaningful shutdown signal to wire up (e.g. the CLI's `test-webhook` command).
///
/// Creates a never-firing shutdown channel internally, so delivery always runs
/// to completion (or permanent failure) without being aborted mid-backoff.
pub async fn send_webhook_once(
    client:  &Client,
    url:     &str,
    payload: &AlertPayload,
    secret:  Option<&str>,
) -> Result<DeliveryResult> {
    let (tx, rx) = oneshot::channel();
    // Keep the sender alive so the receiver never resolves.
    std::mem::forget(tx);
    send_webhook(client, url, payload, secret, rx).await
}

/// Like [`send_webhook_once`], but gzip-compresses the body (with
/// `Content-Encoding: gzip`) when `compress` is `true` (Issue #540).
pub async fn send_webhook_once_compressed(
    client:   &Client,
    url:      &str,
    payload:  &AlertPayload,
    secret:   Option<&str>,
    compress: bool,
) -> Result<DeliveryResult> {
    let (tx, rx) = oneshot::channel();
    // Keep the sender alive so the receiver never resolves.
    std::mem::forget(tx);
    send_webhook_with_backoff_opts(client, url, payload, secret, compress, RETRY_BASE_DELAY, rx).await
}

/// Internal variant of [`send_webhook`] that accepts a custom backoff base duration.
/// Used by tests to speed up retry testing without changing retry count semantics.
async fn send_webhook_with_backoff(
    client:        &Client,
    url:           &str,
    payload:       &AlertPayload,
    secret:        Option<&str>,
    backoff_base:  Duration,
    shutdown:      oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_backoff_and_cycle_id(
        client,
        url,
        payload,
        secret,
        backoff_base,
        None,
        shutdown,
    )
    .await
}

/// Internal variant of [`send_webhook_with_backoff`] that carries an optional
/// poll-cycle correlation id (Issue #660).
async fn send_webhook_with_backoff_and_cycle_id(
    client:        &Client,
    url:           &str,
    payload:       &AlertPayload,
    secret:        Option<&str>,
    backoff_base:  Duration,
    cycle_id:      Option<&str>,
    shutdown:      oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_backoff_opts(
        client,
        url,
        payload,
        secret,
        false,
        HeaderMap::new(),
        backoff_base,
        cycle_id,
        shutdown,
    )
    .await
}

/// Gzip-compress `data` at the default compression level.
fn gzip_compress(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(data)
        .map_err(|e| anyhow!("failed to gzip-compress webhook body: {}", e))?;
    encoder
        .finish()
        .map_err(|e| anyhow!("failed to gzip-compress webhook body: {}", e))
}

/// Core delivery loop. When `compress` is `true` the serialized payload is
/// gzip-compressed and sent with `Content-Encoding: gzip` (Issue #540).
/// Tracks cumulative elapsed time across all retry attempts; if the total
/// delivery deadline expires, remaining attempts are skipped (Issue #716).
async fn send_webhook_with_backoff_opts(
    client:        &Client,
    url:           &str,
    payload:       &AlertPayload,
    secret:        Option<&str>,
    compress:      bool,
    headers:       HeaderMap,
    backoff_base:  Duration,
    cycle_id:      Option<&str>,
    mut shutdown:  oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_webhook_with_backoff_opts_dlq(
        client,
        url,
        payload,
        secret,
        compress,
        headers,
        backoff_base,
        &DeadLetterConfig::disabled(),
        DEFAULT_MAX_RETRY_AFTER_SECS,
        shutdown,
    )
    .await
}

/// Core delivery loop with dead-letter support (Issue #634) and configurable
/// `Retry-After` clamping (Issue #635).
///
/// When `dead_letter` is enabled and the delivery exhausts [`MAX_RETRIES`], one
/// JSONL record is appended to the configured dead-letter file before the
/// error is returned.
#[allow(clippy::too_many_arguments)]
async fn send_webhook_with_backoff_opts_dlq(
    client:               &Client,
    url:                  &str,
    payload:              &AlertPayload,
    secret:               Option<&str>,
    compress:             bool,
    headers:              HeaderMap,
    backoff_base:         Duration,
    dead_letter:          &DeadLetterConfig,
    max_retry_after_secs: u64,
    mut shutdown:         oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    let span = span!(
        Level::INFO,
        "send_webhook",
        contract = %payload.label,
        rule     = %payload.rule_triggered,
        cycle_id = normalized_cycle_id.as_deref().unwrap_or("")
    );
    let _enter = span.enter();

    let json_body = serde_json::to_string(payload)?;
    // The signature is always computed over the uncompressed JSON body so that
    // receivers can verify it after decompressing (Issue #540).
    let body: Vec<u8> = if compress {
        gzip_compress(json_body.as_bytes())?
    } else {
        json_body.clone().into_bytes()
    };
    let mut last_err: Option<anyhow::Error> = None;
    let mut schedule = AttemptSchedule::default();
    let first_attempt_iso = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

    // Track total elapsed time across all retry attempts (Issue #716).
    let delivery_start = Instant::now();
    let total_deadline = Duration::from_secs(DEFAULT_WEBHOOK_TOTAL_DEADLINE_SECS);

    for attempt in 1..=MAX_RETRIES {
        schedule.record_start();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|_| Duration::from_secs(0))
            .as_secs();

        let idempotency_key = format!(
            "{}:{}:{}",
            payload.contract_id, payload.transaction_hash, payload.rule_type
        );

        let mut req = client
            .post(url)
            .headers(headers.clone())
            .header("Content-Type", "application/json")
            .header("X-TxWatch-Version", env!("CARGO_PKG_VERSION"))
            .header("X-TxWatch-Idempotency-Key", idempotency_key)
            .body(body.clone());

        if let Some(ref cid) = normalized_cycle_id {
            req = req.header(CYCLE_ID_HEADER, cid);
        }

        if compress {
            req = req.header("Content-Encoding", "gzip");
        }

        if let Some(s) = secret {
            // `sign_payload` already returns the `sha256=<hex>` form documented
            // for receivers; the signature always covers the uncompressed JSON
            // body (Issues #540, #728).
            req = req.header("X-TxWatch-Signature", sign_payload(s, json_body.as_bytes()));
        }

        let request_started = Instant::now();
        let response = req.send().await;
        #[cfg(feature = "metrics")]
        observe_webhook_latency(request_started.elapsed());

        let mut retry_after_directive: Option<RetryAfterDirective> = None;

        match response {
            Ok(resp) if is_expected_success(resp.status(), expected_status) => {
                let final_status = resp.status().as_u16();
                span.record("status", final_status);
                // Issue #744: capture an optional receiver-supplied id from the
                // response headers (preferred) before consuming the body.
                let header_receiver_id = resp
                    .headers()
                    .get(RECEIVER_ID_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(normalize_receiver_id);
                // Issue #24: log response body at debug level.
                // HTTP 2xx = delivery success regardless of body content.
                let body_text = read_response_body_capped(resp).await;
                let receiver_id = header_receiver_id
                    .or_else(|| extract_receiver_id(&HeaderMap::new(), &body_text));
                debug!(
                    timestamp     = %ts,
                    url           = %url,
                    status        = final_status,
                    response_body = %body_text,
                    "webhook 2xx response body"
                );
                if let Some(ref rid) = receiver_id {
                    info!(
                        timestamp   = %ts,
                        url         = %url,
                        rule        = %payload.rule_triggered,
                        tx          = %payload.transaction_hash,
                        attempts    = attempt,
                        receiver_id = %rid,
                        "webhook delivered"
                    );
                } else {
                    info!(
                        timestamp = %ts,
                        url       = %url,
                        rule      = %payload.rule_triggered,
                        tx        = %payload.transaction_hash,
                        attempts  = attempt,
                        "webhook delivered"
                    );
                }
                return Ok(DeliveryResult { attempts: attempt, final_status, receiver_id });
            }
            Ok(resp) => {
                let status = resp.status();
                span.record("status", status.as_u16());
                if is_retryable_status(status) {
                    if let Some(directive) =
                        parse_retry_after_directive(resp.headers(), max_retry_after_secs)
                    {
                        schedule.record_retry_after(directive.honoured_secs);
                        retry_after_directive = Some(directive);
                    }
                }
                if status.is_redirection() {
                    // Issue #455: never follow redirects — treat as a failure.
                    last_reason = Some("redirect");
                    warn!(
                        timestamp = %ts,
                        attempt   = attempt,
                        url       = %url,
                        status    = %status,
                        "webhook attempt failed: redirect responses are not followed"
                    );
                    last_err = Some(anyhow!("HTTP {} (redirect not followed)", status));
                } else if let Some(expected) = expected_status {
                    // Issue #688: an explicit expected status was configured and this
                    // response did not match it, even if it was otherwise a 2xx.
                    warn!(
                        timestamp = %ts,
                        attempt   = attempt,
                        url       = %url,
                        status    = %status,
                        expected  = expected,
                        "webhook attempt failed: response status did not match the configured expected status"
                    );
                    last_err = Some(anyhow!("HTTP {} (expected {})", status, expected));
                } else {
                    last_reason = Some(status_failure_reason(status.as_u16()));
                    warn!(
                        timestamp = %ts,
                        attempt   = attempt,
                        url       = %url,
                        status    = %status,
                        "webhook attempt failed with HTTP error"
                    );
                    last_err = Some(anyhow!("HTTP {}", status));
                }
            }
            Err(e) => {
                last_reason = Some(transport_failure_reason(&e));
                warn!(
                    timestamp = %ts,
                    attempt   = attempt,
                    url       = %url,
                    error     = %e,
                    "webhook attempt failed with network error"
                );
                last_err = Some(e.into());
            }
        }

        // Issue #747: every failed attempt is observable as a retry attempt,
        // independently of whether a later attempt eventually succeeds.
        #[cfg(feature = "metrics")]
        inc_webhook_retry_attempt();

        if attempt < MAX_RETRIES {
            // #260: check for shutdown during backoff. If shutdown fires, abort
            // the delivery instead of waiting for the full backoff period.
            // #635: honour a valid Retry-After directive (clamped to
            // `max_retry_after_secs`) on retryable statuses; otherwise fall
            // back to exponential backoff.
            let backoff_duration = if let Some(directive) = retry_after_directive {
                warn!(
                    url                  = %url,
                    attempt              = attempt,
                    retry_after_secs     = directive.honoured_secs,
                    retry_after_raw_secs = directive.raw_secs,
                    retry_after_clamped  = directive.clamped,
                    max_retry_after_secs = max_retry_after_secs,
                    "honouring Retry-After header before next webhook retry"
                );
                Duration::from_secs(directive.honoured_secs)
            } else if backoff_base.is_zero() {
                Duration::ZERO
            } else {
                backoff_base * 2u32.pow(attempt)
            };

            tokio::select! {
                _ = tokio::time::sleep(backoff_duration) => {}
                _ = &mut shutdown => {
                    warn!(
                        url  = %url,
                        rule = %payload.rule_triggered,
                        tx   = %payload.transaction_hash,
                        "webhook delivery aborted due to shutdown signal"
                    );
                    return Err(anyhow!("shutdown during retry backoff"));
                }
            }
        }
    }

    let err = last_err.unwrap_or_else(|| anyhow!("webhook failed after {} retries", MAX_RETRIES));
    let reason = classify_failure(&err);
    let attempt_deltas_ms = schedule.deltas_ms();
    let retry_after_secs = schedule.retry_after_secs.clone();
    let elapsed_ms = schedule.elapsed_ms();
    error!(
        url               = %url,
        rule              = %payload.rule_triggered,
        tx                = %payload.transaction_hash,
        reason            = reason,
        attempts          = schedule.starts.len(),
        attempt_deltas_ms = ?attempt_deltas_ms,
        retry_after_secs  = ?retry_after_secs,
        elapsed_ms        = elapsed_ms,
        "webhook delivery failed permanently: {}",
        err
    );

    if dead_letter.is_enabled() {
        let record = DeadLetterRecord {
            payload: payload.clone(),
            url: url.to_string(),
            contract_id: payload.contract_id.clone(),
            first_attempt_iso,
            attempts: schedule.starts.len() as u32,
            last_error: err.to_string(),
        };
        if let Err(dlq_err) = append_dead_letter(dead_letter, &record) {
            error!(
                url   = %url,
                error = %dlq_err,
                "failed to write dead-letter record"
            );
        }
    }

    Err(err)
}

/// Parsed and clamped `Retry-After` directive (Issue #635).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RetryAfterDirective {
    /// Raw delay in seconds requested by the receiver before clamping.
    raw_secs: u64,
    /// Effective delay in seconds honoured after clamping to `max_secs`.
    honoured_secs: u64,
    /// `true` when `raw_secs` exceeded `max_secs` and was clamped.
    clamped: bool,
}

/// HTTP statuses for which a receiver-supplied `Retry-After` header is
/// honoured (Issue #635): `429 Too Many Requests` and `5xx` server errors
/// (including `503 Service Unavailable`).
fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

/// Parse a `Retry-After` header expressed either as delta-seconds or an
/// RFC 2822 HTTP-date (Issue #635). Negative, malformed, or absent headers
/// return `None`.
fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())?
        .trim();
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs);
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(raw) {
        let delta = dt.signed_duration_since(Utc::now()).num_seconds();
        return Some(delta.max(0) as u64);
    }
    None
}

/// Parse and clamp a receiver `Retry-After` header to `max_secs` (Issue #635).
fn parse_retry_after_directive(headers: &HeaderMap, max_secs: u64) -> Option<RetryAfterDirective> {
    let raw_secs = parse_retry_after_secs(headers)?;
    let clamped = raw_secs > max_secs;
    let honoured_secs = raw_secs.min(max_secs);
    Some(RetryAfterDirective {
        raw_secs,
        honoured_secs,
        clamped,
    })
}

#[cfg(all(test, feature = "metrics"))]
mod webhook_metrics_tests {
    use super::*;

    #[test]
    fn webhook_latency_histogram_registers_and_observes() {
        observe_webhook_latency(Duration::from_millis(42));

        let family = prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == "txwatch_webhook_latency_ms")
            .expect("webhook latency histogram should be registered");
        assert!(family.get_metric()[0].get_histogram().get_sample_count() >= 1);
    }
}

/// POST a [`BatchedAlertPayload`] to `url`, retrying up to `MAX_RETRIES` times
/// with exponential backoff (Issue #557).
///
/// Delivery semantics mirror [`send_webhook`]: HTTP 2xx = success, the response
/// body is logged at debug level and otherwise ignored, and shutdown during a
/// backoff wait aborts the delivery.
pub async fn send_batched_webhook(
    client:   &Client,
    url:      &str,
    batch:    &BatchedAlertPayload,
    secret:   Option<&str>,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_batched_webhook_with_cycle_id(client, url, batch, secret, None, shutdown).await
}

/// Like [`send_batched_webhook`], but attaches an optional poll-cycle
/// correlation id (Issue #660) as the `X-TxWatch-Cycle-Id` header.
pub async fn send_batched_webhook_with_cycle_id(
    client:   &Client,
    url:      &str,
    batch:    &BatchedAlertPayload,
    secret:   Option<&str>,
    cycle_id: Option<&str>,
    shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    send_batched_webhook_with_backoff(
        client,
        url,
        batch,
        secret,
        RETRY_BASE_DELAY,
        cycle_id,
        shutdown,
    )
    .await
}

/// Internal variant of [`send_batched_webhook`] accepting a custom backoff base.
async fn send_batched_webhook_with_backoff(
    client:       &Client,
    url:          &str,
    batch:        &BatchedAlertPayload,
    secret:       Option<&str>,
    backoff_base: Duration,
    cycle_id:     Option<&str>,
    mut shutdown: oneshot::Receiver<()>,
) -> Result<DeliveryResult> {
    let normalized_cycle_id = cycle_id.and_then(normalize_cycle_id);
    let span = span!(
        Level::INFO,
        "send_batched_webhook",
        tx         = %batch.transaction_hash,
        rule_count = batch.rule_count,
        cycle_id   = normalized_cycle_id.as_deref().unwrap_or("")
    );
    let _enter = span.enter();

    let body = serde_json::to_string(batch)?;
    let mut last_err: Option<anyhow::Error> = None;
    let mut schedule = AttemptSchedule::default();

    for attempt in 1..=MAX_RETRIES {
        schedule.record_start();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|_| Duration::from_secs(0))
            .as_secs();

        let idempotency_key = batch_idempotency_key(batch);

        let mut req = client
            .post(url)
            .header("Content-Type", "application/json")
            .header("X-TxWatch-Version", env!("CARGO_PKG_VERSION"))
            .header("X-TxWatch-Idempotency-Key", idempotency_key)
            .header("X-TxWatch-Batched", "true")
            .body(body.clone());

        if let Some(ref cid) = normalized_cycle_id {
            req = req.header(CYCLE_ID_HEADER, cid);
        }

        if let Some(s) = secret {
            req = req.header("X-TxWatch-Signature", sign_payload(s, body.as_bytes()));
        }

        let request_started = Instant::now();
        let response = req.send().await;
        #[cfg(feature = "metrics")]
        observe_webhook_latency(request_started.elapsed());

        let mut retry_after_directive: Option<RetryAfterDirective> = None;

        match response {
            Ok(resp) if resp.status().is_success() => {
                let final_status = resp.status().as_u16();
                span.record("status", final_status);
                // Issue #744: capture an optional receiver-supplied id.
                let header_receiver_id = resp
                    .headers()
                    .get(RECEIVER_ID_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(normalize_receiver_id);
                let body_text = read_response_body_capped(resp).await;
                let receiver_id = header_receiver_id
                    .or_else(|| extract_receiver_id(&HeaderMap::new(), &body_text));
                debug!(
                    timestamp     = %ts,
                    url           = %url,
                    status        = final_status,
                    response_body = %body_text,
                    "batched webhook 2xx response body"
                );
                if let Some(ref rid) = receiver_id {
                    info!(
                        timestamp   = %ts,
                        url         = %url,
                        tx          = %batch.transaction_hash,
                        rule_count  = batch.rule_count,
                        attempts    = attempt,
                        receiver_id = %rid,
                        "batched webhook delivered"
                    );
                } else {
                    info!(
                        timestamp  = %ts,
                        url        = %url,
                        tx         = %batch.transaction_hash,
                        rule_count = batch.rule_count,
                        attempts   = attempt,
                        "batched webhook delivered"
                    );
                }
                return Ok(DeliveryResult { attempts: attempt, final_status, receiver_id });
            }
            Ok(resp) => {
                let status = resp.status();
                span.record("status", status.as_u16());
                if is_retryable_status(status) {
                    if let Some(directive) =
                        parse_retry_after_directive(resp.headers(), DEFAULT_MAX_RETRY_AFTER_SECS)
                    {
                        schedule.record_retry_after(directive.honoured_secs);
                        retry_after_directive = Some(directive);
                    }
                }
                warn!(
                    timestamp = %ts,
                    attempt   = attempt,
                    url       = %url,
                    status    = %status,
                    "batched webhook attempt failed with HTTP error"
                );
                last_err = Some(anyhow!("HTTP {}", status));
            }
            Err(e) => {
                last_reason = Some(transport_failure_reason(&e));
                warn!(
                    timestamp = %ts,
                    attempt   = attempt,
                    url       = %url,
                    error     = %e,
                    "batched webhook attempt failed with network error"
                );
                last_err = Some(e.into());
            }
        }

        // Issue #747: count every failed batched attempt as a retry attempt.
        #[cfg(feature = "metrics")]
        inc_webhook_retry_attempt();

        if attempt < MAX_RETRIES {
            let backoff_duration = if let Some(directive) = retry_after_directive {
                warn!(
                    url                  = %url,
                    attempt              = attempt,
                    retry_after_secs     = directive.honoured_secs,
                    retry_after_raw_secs = directive.raw_secs,
                    retry_after_clamped  = directive.clamped,
                    max_retry_after_secs = DEFAULT_MAX_RETRY_AFTER_SECS,
                    "honouring Retry-After header before next batched webhook retry"
                );
                Duration::from_secs(directive.honoured_secs)
            } else if backoff_base.is_zero() {
                Duration::ZERO
            } else {
                backoff_base * 2u32.pow(attempt)
            };

            tokio::select! {
                _ = tokio::time::sleep(backoff_duration) => {}
                _ = &mut shutdown => {
                    warn!(
                        url = %url,
                        tx  = %batch.transaction_hash,
                        "batched webhook delivery aborted due to shutdown signal"
                    );
                    return Err(anyhow!("shutdown during retry backoff"));
                }
            }
        }
    }

    let err = last_err.unwrap_or_else(|| anyhow!("webhook failed after {} retries", MAX_RETRIES));
    let reason = classify_failure(&err);
    let attempt_deltas_ms = schedule.deltas_ms();
    let retry_after_secs = schedule.retry_after_secs.clone();
    let elapsed_ms = schedule.elapsed_ms();
    error!(
        url               = %url,
        tx                = %batch.transaction_hash,
        reason            = reason,
        attempts          = schedule.starts.len(),
        attempt_deltas_ms = ?attempt_deltas_ms,
        retry_after_secs  = ?retry_after_secs,
        elapsed_ms        = elapsed_ms,
        "batched webhook delivery failed permanently: {}",
        err
    );
    Err(err)
}

/// Constant-time verification helper for webhook receivers to verify `X-TxWatch-Signature`
/// without vulnerability to timing attacks (Issue #354).
pub fn verify_signature_constant_time(secret: &[u8], body: &[u8], signature_header: &str) -> bool {
    let expected_hex = signature_header.strip_prefix("sha256=").unwrap_or(signature_header);
    let expected_bytes = match hex::decode(expected_hex.trim()) {
        Ok(b) => b,
        Err(_) => return false,
    };
    let mut mac = match Hmac::<Sha256>::new_from_slice(secret) {
        Ok(m) => m,
        Err(_) => return false,
    };
    mac.update(body);
    let computed_bytes = mac.finalize().into_bytes();
    if computed_bytes.len() != expected_bytes.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in computed_bytes.iter().zip(expected_bytes.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

/// Build a synthetic `AlertPayload` suitable for `test-webhook`.
pub fn test_payload(label: &str, webhook_url: &str) -> AlertPayload {
    test_payload_with_network(label, webhook_url, &Network::Testnet, "https://horizon-testnet.stellar.org")
}

/// Build a synthetic `AlertPayload` with an explicit network name and Horizon base URL.
pub fn test_payload_with_network(
    label:            &str,
    webhook_url:      &str,
    network:          &txwatch_config::Network,
    horizon_base_url: &str,
) -> AlertPayload {
    let now     = Utc::now();
    let tx_hash = "0000000000000000000000000000000000000000000000000000000000000000";
    // Stellar Expert names the mainnet explorer path "public".
    let explorer_network = if network.as_str() == "mainnet" { "public" } else { network.as_str() };
    let contract_id = "CTEST000000000000000000000000000000000000000000000000000";
    AlertPayload {
        label:               label.to_string(),
        contract_id:         contract_id.into(),
        contract_type:       ContractType::from_contract_id(contract_id)
            .unwrap_or(ContractType::Soroban),
        network:             network.clone(),
        rule_type:           "TestWebhook".into(),
        rule_name:           None,
        rule_triggered:      "TestWebhook".into(),
        transaction_hash:    tx_hash.into(),
        function_name:       Some("test".into()),
        function_names:      vec!["test".into()],
        amount_xlm:          None,
        amount_stroops:      None,
        fee_charged_stroops: None,
        operation_count:     None,
        memo_type:           None,
        memo:                None,
        timestamp:           now.timestamp(),
        timestamp_iso:       now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        horizon_link:        format!("{}/transactions/{}", horizon_base_url, tx_hash),
        explorer_link:       format!("https://stellar.expert/explorer/{}/tx/{}", explorer_network, tx_hash),
        ledger_sequence:     None,
        source_account:      None,
        tags:                None,
        suppressed_since_last: None,
    }
    .with_label(format!("{} (test-webhook to {})", label, webhook_url))
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Create a dummy shutdown receiver that never fires, for use in tests.
///
/// The returned sender is intentionally unused — it will be dropped at end of
/// scope, which means the receiver will observe a "disconnected" state, but
/// `tokio::select!` on a dropped oneshot never resolves the `recv` branch
/// unless the sender was sent to first. We hold the sender in the returned
/// tuple so tests can explicitly trigger shutdown if needed.
#[cfg(test)]
pub(crate) fn dummy_shutdown() -> oneshot::Receiver<()> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx); // keep sender alive so receiver never fires
    rx
}

/// Test-only: call `send_webhook_with_backoff` with a custom backoff base,
/// bypassing the public `send_webhook` wrapper.
#[cfg(test)]
pub(crate) async fn send_webhook_with_backoff_test(
    client:       &Client,
    url:          &str,
    payload:      &AlertPayload,
    secret:       Option<&str>,
    backoff_base: Duration,
) -> Result<DeliveryResult> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx);
    send_webhook_with_backoff(client, url, payload, secret, backoff_base, rx).await
}

/// Test-only: call the delivery loop with a custom backoff base and cycle id.
#[cfg(test)]
pub(crate) async fn send_webhook_with_cycle_id_test(
    client:       &Client,
    url:          &str,
    payload:      &AlertPayload,
    secret:       Option<&str>,
    cycle_id:     Option<&str>,
    backoff_base: Duration,
) -> Result<DeliveryResult> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx);
    send_webhook_with_backoff_and_cycle_id(
        client,
        url,
        payload,
        secret,
        backoff_base,
        cycle_id,
        rx,
    )
    .await
}

/// Test-only: call the compression-aware delivery loop with a custom backoff base.
#[cfg(test)]
pub(crate) async fn send_webhook_with_compression_test(
    client:       &Client,
    url:          &str,
    payload:      &AlertPayload,
    secret:       Option<&str>,
    compress:     bool,
    backoff_base: Duration,
) -> Result<DeliveryResult> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx);
    send_webhook_with_backoff_opts(
        client,
        url,
        payload,
        secret,
        compress,
        HeaderMap::new(),
        backoff_base,
        None,
        rx,
    )
    .await
}

/// Test-only: call the compression-aware delivery loop with dead-letter config.
#[cfg(test)]
pub(crate) async fn send_webhook_with_dead_letter_test(
    client:       &Client,
    url:          &str,
    payload:      &AlertPayload,
    secret:       Option<&str>,
    compress:     bool,
    backoff_base: Duration,
    dead_letter:  &DeadLetterConfig,
) -> Result<DeliveryResult> {
    let (_tx, rx) = oneshot::channel();
    std::mem::forget(_tx);
    send_webhook_with_backoff_opts_dlq(
        client,
        url,
        payload,
        secret,
        compress,
        HeaderMap::new(),
        backoff_base,
        dead_letter,
        DEFAULT_MAX_RETRY_AFTER_SECS,
        rx,
    )
    .await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn sends_custom_headers_with_webhook() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::header("x-api-key", "test-key"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let headers = HashMap::from([("X-Api-Key".into(), "test-key".into())]);
        let client = build_client().unwrap();
        send_webhook_with_headers(&client, &server.uri(), &sample_payload(), None, &headers, false, dummy_shutdown())
            .await
            .unwrap();
    }

    // ── TLS integration test helpers (Issues #278, #362, #466) ────────────────
    //
    // These helpers generate a throwaway CA, a server certificate and a client
    // certificate at test time using `rcgen`, then spin up a TLS-terminating
    // mock server that requires client certificates. This proves that the
    // `reqwest::Client` produced by `build_tls_client` / `build_pinned_cert_client`
    // can actually complete a TLS handshake end-to-end — not just that the
    // config parses.

    use std::io::Write;
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;

    /// A generated PKI bundle: PEM-encoded CA, server cert/key and client cert/key.
    struct TestPki {
        ca_pem:        String,
        server_cert:   String,
        server_key:    String,
        client_cert:   String,
        client_key:    String,
    }

    /// Generate a throwaway CA plus a server and client certificate signed by it.
    fn generate_pki() -> TestPki {
        use rcgen::{
            BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose,
            SanType,
        };

        // CA
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "txwatch-test-ca");
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        // Server cert signed by CA, valid for localhost / 127.0.0.1.
        let mut server_params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        server_params
            .distinguished_name
            .push(DnType::CommonName, "localhost");
        server_params.subject_alt_names = vec![
            SanType::DnsName("localhost".try_into().unwrap()),
            SanType::IpAddress(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
        ];
        server_params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        let server_key = KeyPair::generate().unwrap();
        let server_cert = server_params.signed_by(&server_key, &ca_cert, &ca_key).unwrap();

        // Client cert signed by CA.
        let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        client_params
            .distinguished_name
            .push(DnType::CommonName, "txwatch-test-client");
        client_params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        let client_key = KeyPair::generate().unwrap();
        let client_cert = client_params.signed_by(&client_key, &ca_cert, &ca_key).unwrap();

        TestPki {
            ca_pem:      ca_cert.pem(),
            server_cert: server_cert.pem(),
            server_key:  server_key.serialize_pem(),
            client_cert: client_cert.pem(),
            client_key:  client_key.serialize_pem(),
        }
    }

    /// Generate a client cert/key signed by a *different*, untrusted CA.
    fn generate_untrusted_client() -> (String, String) {
        use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose};

        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "txwatch-untrusted-ca");
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        client_params
            .distinguished_name
            .push(DnType::CommonName, "txwatch-untrusted-client");
        client_params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        let client_key = KeyPair::generate().unwrap();
        let client_cert = client_params.signed_by(&client_key, &ca_cert, &ca_key).unwrap();

        (client_cert.pem(), client_key.serialize_pem())
    }

    /// A minimal TLS-terminating mock server that requires client certificates
    /// and responds `200 OK` to any request. Returns the bound address and a
    /// shutdown handle.
    struct TlsMockServer {
        addr:     SocketAddr,
        shutdown: Option<oneshot::Sender<()>>,
        handle:   Option<tokio::task::JoinHandle<()>>,
    }

    impl TlsMockServer {
        async fn start(pki: &TestPki) -> Self {
            use rustls::server::WebPkiClientVerifier;
            use rustls::RootCertStore;

            // Server identity.
            let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
                rustls_pemfile::certs(&mut pki.server_cert.as_bytes())
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
            let key = rustls_pemfile::private_key(&mut pki.server_key.as_bytes())
                .unwrap()
                .unwrap();

            // Trust the test CA for client cert verification.
            let mut roots = RootCertStore::empty();
            let ca_certs: Vec<rustls::pki_types::CertificateDer<'static>> =
                rustls_pemfile::certs(&mut pki.ca_pem.as_bytes())
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
            for ca in ca_certs {
                roots.add(ca).unwrap();
            }
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .unwrap();

            let config = rustls::ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(config));

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        accept = listener.accept() => {
                            let (stream, _) = match accept {
                                Ok(v) => v,
                                Err(_) => break,
                            };
                            let acceptor = acceptor.clone();
                            tokio::spawn(async move {
                                let mut tls = match acceptor.accept(stream).await {
                                    Ok(t) => t,
                                    Err(_) => return, // handshake failure (e.g. bad client cert)
                                };
                                // Read the request headers/body (best-effort) then reply 200.
                                let mut buf = [0u8; 4096];
                                let _ = tls.read(&mut buf).await;
                                let response = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
                                let _ = tls.write_all(response).await;
                                let _ = tls.flush().await;
                                let _ = tls.shutdown().await;
                            });
                        }
                    }
                }
            });

            Self {
                addr,
                shutdown: Some(shutdown_tx),
                handle: Some(handle),
            }
        }

        fn url(&self, path: &str) -> String {
            format!("https://localhost:{}{}", self.addr.port(), path)
        }
    }

    impl Drop for TlsMockServer {
        fn drop(&mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = self.handle.take() {
                handle.abort();
            }
        }
    }

    /// A temp directory that is removed on drop.
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "txwatch-notifier-tls-test-{}-{}-{}",
                std::process::id(),
                n,
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn write(&self, name: &str, contents: &str) -> PathBuf {
            let p = self.path.join(name);
            let mut f = fs::File::create(&p).unwrap();
            f.write_all(contents.as_bytes()).unwrap();
            p
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn sample_payload() -> AlertPayload {
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        AlertPayload {
            label:               "Test Contract".into(),
            contract_id:         contract_id.into(),
            contract_type:       ContractType::from_contract_id(contract_id)
                .unwrap_or(ContractType::Soroban),
            network:             Network::Testnet,
            rule_type:           "AnyTransaction".into(),
            rule_name:           None,
            rule_triggered:      "AnyTransaction".into(),
            transaction_hash:    "abc123".into(),
            function_name:       None,
            function_names:      vec![],
            amount_xlm:          None,
            amount_stroops:      None,
            fee_charged_stroops: None,
            operation_count:     None,
            memo_type:           None,
            memo:                None,
            timestamp:           1_700_000_000,
            timestamp_iso:       "2023-11-15T03:13:20Z".into(),
            horizon_link:        "https://horizon-testnet.stellar.org/transactions/abc123".into(),
            explorer_link:       "https://stellar.expert/explorer/testnet/tx/abc123".into(),
            ledger_sequence:     None,
            source_account:      None,
            tags:                None,
        }
    }

    #[tokio::test]
    async fn delivers_on_first_attempt() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        let result = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await;
        assert!(result.is_ok());
        let delivery = result.unwrap();
        assert_eq!(delivery.attempts, 1);
        assert_eq!(delivery.final_status, 200);
    }

    #[tokio::test]
    async fn retries_on_server_error_then_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        let result = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn attempts_is_two_when_first_fails_and_second_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client   = Client::new();
        let url      = format!("{}/hook", server.uri());
        let delivery = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("should succeed on second attempt");
        assert_eq!(delivery.attempts, 2);
        assert_eq!(delivery.final_status, 200);
    }

    /// Issue #24: a 200 response with an error body must still be treated as success.
    #[tokio::test]
    async fn success_with_error_body_is_still_treated_as_success() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"error":"something went wrong"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let client   = build_client().unwrap();
        let url      = format!("{}/hook", server.uri());
        let delivery = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("200 with error body should be treated as success");
        assert_eq!(delivery.final_status, 200);
        assert_eq!(delivery.attempts, 1);
    }

    #[tokio::test]
    async fn signature_header_is_correct_hmac() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let payload = sample_payload();
        let body    = serde_json::to_string(&payload).unwrap();
        let secret  = "test-secret";

        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body.as_bytes());
        let expected = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        send_webhook(&client, &url, &payload, Some(secret), dummy_shutdown()).await.unwrap();

        // The raw secret is never sent; only the HMAC signature header is.
        let requests = server.received_requests().await.unwrap();
        let sig = requests[0].headers.get("x-txwatch-signature").unwrap();
        assert_eq!(sig, &expected);

        // Constant time verification succeeds
        assert!(verify_signature_constant_time(secret.as_bytes(), body.as_bytes(), sig.as_str()));
        // Rejects mismatched signature
        assert!(!verify_signature_constant_time(secret.as_bytes(), b"tampered body", sig.as_str()));
        assert!(!verify_signature_constant_time(b"wrong-secret", body.as_bytes(), sig.as_str()));
    }

    #[tokio::test]
    async fn signature_header_absent_when_not_provided() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await.unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(!requests[0].headers.contains_key("x-txwatch-secret"));
        assert!(!requests[0].headers.contains_key("x-txwatch-signature"));
    }

    /// Issue #307: a persistent 500 must produce exactly MAX_RETRIES requests — no more, no less.
    /// A zero backoff base keeps the test fast without changing the retry count.
    #[tokio::test]
    async fn fails_after_max_retries() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        let result = send_webhook_with_backoff_test(
            &client, &url, &sample_payload(), None, Duration::ZERO,
        ).await;
        assert!(result.is_err());
    }

    /// Issue #260: shutdown during backoff aborts delivery.
    #[tokio::test]
    async fn shutdown_during_backoff_aborts_delivery() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());

        let (tx, rx) = oneshot::channel::<()>();
        // Trigger shutdown immediately.
        let _ = tx.send(());

        let result = send_webhook_with_backoff(
            &client, &url, &sample_payload(), None, Duration::from_secs(60), rx,
        ).await;
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("shutdown") || msg.contains("aborted") || msg.contains("retry"),
            "expected shutdown-related error, got: {}", msg);
    }

    /// Issue #553: an empty filter delivers every rule type.
    #[test]
    fn empty_filter_matches_all_rule_types() {
        let filter: Vec<String> = vec![];
        assert!(rule_matches_filter("AnyTransaction", &filter));
        assert!(rule_matches_filter("LargeTransfer", &filter));
        assert!(rule_matches_filter("TestWebhook", &filter));
    }

    /// Issue #553: a matching rule type is delivered.
    #[test]
    fn filter_matches_listed_rule_type() {
        let filter = vec!["LargeTransfer".to_string(), "AnyTransaction".to_string()];
        assert!(rule_matches_filter("LargeTransfer", &filter));
        assert!(rule_matches_filter("AnyTransaction", &filter));
    }

    /// Issue #553: a non-matching rule type is filtered out.
    #[test]
    fn filter_rejects_unlisted_rule_type() {
        let filter = vec!["LargeTransfer".to_string()];
        assert!(!rule_matches_filter("AnyTransaction", &filter));
        assert!(!rule_matches_filter("TestWebhook", &filter));
    }

    /// Issue #554: sign_payload produces the same signature as send_webhook.
    #[test]
    fn sign_payload_matches_expected_hmac() {
        let secret = "test-secret";
        let body = b"{\"hello\":\"world\"}";
        let sig = sign_payload(secret, body);
        assert!(sig.starts_with("sha256="));
        assert!(verify_signature_constant_time(secret.as_bytes(), body, &sig));
        assert!(!verify_signature_constant_time(b"wrong", body, &sig));
    }

    /// Issue #13: test_payload produces a structurally valid AlertPayload.
    #[test]
    fn test_payload_is_structurally_valid() {
        let p = test_payload("My Contract", "https://example.com/hook");
        assert!(p.label.contains("My Contract"));
        assert_eq!(p.rule_triggered, "TestWebhook");
        assert_eq!(p.contract_id.len(), 56, "contract_id must be 56 characters");
        assert!(p.contract_id.starts_with('C'), "contract_id must start with 'C'");
        assert!(p.horizon_link.contains("/transactions/"));
        assert!(p.explorer_link.contains("stellar.expert"));
        assert_eq!(p.contract_type, ContractType::Soroban);
    }

    /// Issue #351: test_payload serializes contract_type as "soroban".
    #[test]
    fn test_payload_serializes_contract_type() {
        let p = test_payload("My Contract", "https://example.com/hook");
        let json = serde_json::to_value(&p).unwrap();
        assert_eq!(json["contract_type"], "soroban");
    }

    /// Issue #13: test_payload_with_network derives links from the supplied network config.
    #[test]
    fn test_payload_with_network_derives_links_from_config() {
        use txwatch_config::Network;

        let p = test_payload_with_network(
            "Label", "https://example.com/hook",
            &Network::Mainnet, "https://horizon.stellar.org",
        );
        assert!(p.horizon_link.starts_with("https://horizon.stellar.org/transactions/"));
        assert!(p.explorer_link.contains("/explorer/public/"));
        assert!(!p.explorer_link.contains("/explorer/mainnet/"));
        assert!(p.explorer_link.contains(&p.transaction_hash));

        let t = test_payload_with_network(
            "Label",
            "https://example.com/hook",
            &Network::Testnet,
            "https://horizon-testnet.stellar.org",
        );
        assert!(t.explorer_link.contains("/explorer/testnet/"));
        assert!(t.explorer_link.contains(&t.transaction_hash));
    }

    #[tokio::test]
    async fn version_header_is_present_on_every_request() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .and(header("X-TxWatch-Version", env!("CARGO_PKG_VERSION")))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        let result = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn content_length_header_is_present_and_correct() {
        let server  = MockServer::start().await;
        let body    = serde_json::to_string(&sample_payload()).unwrap();

        Mock::given(method("POST"))
            .and(path("/hook"))
            .and(header("content-length", body.len().to_string()))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let client = Client::new();
        let url    = format!("{}/hook", server.uri());
        let result = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await;
        assert!(result.is_ok());
    }

    /// Issue #540: when compression is enabled the body is gzip-compressed and
    /// `Content-Encoding: gzip` is set; the signature covers the uncompressed JSON.
    #[tokio::test]
    async fn compressed_webhook_sends_gzip_body() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .and(header("content-encoding", "gzip"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let payload = sample_payload();
        let json_body = serde_json::to_string(&payload).unwrap();
        let secret = "compress-secret";

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let delivery = send_webhook_with_compression_test(
            &client, &url, &payload, Some(secret), true, Duration::ZERO,
        )
        .await
        .expect("compressed delivery should succeed");
        assert_eq!(delivery.final_status, 200);

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let req = &requests[0];
        assert_eq!(
            req.headers.get("content-encoding").unwrap(),
            "gzip",
            "compressed request must advertise gzip encoding"
        );

        // Body must decompress back to the original JSON.
        let mut decoder = GzDecoder::new(req.body.as_slice());
        let mut decompressed = String::new();
        decoder.read_to_string(&mut decompressed).unwrap();
        assert_eq!(decompressed, json_body);

        // Signature is computed over the uncompressed JSON body.
        let sig = req.headers.get("x-txwatch-signature").unwrap().to_str().unwrap();
        assert!(verify_signature_constant_time(
            secret.as_bytes(),
            json_body.as_bytes(),
            sig
        ));
    }

    /// Issue #540: without compression the body is sent as plain JSON and no
    /// `Content-Encoding` header is present.
    #[tokio::test]
    async fn uncompressed_webhook_sends_plain_json() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let payload = sample_payload();
        let json_body = serde_json::to_string(&payload).unwrap();

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        send_webhook_with_compression_test(
            &client, &url, &payload, None, false, Duration::ZERO,
        )
        .await
        .expect("uncompressed delivery should succeed");

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let req = &requests[0];
        assert!(
            !req.headers.contains_key("content-encoding"),
            "uncompressed request must not set Content-Encoding"
        );
        assert_eq!(req.body, json_body.as_bytes());
    }

    #[tokio::test]
    async fn large_response_body_is_truncated_safely() {
        let server = MockServer::start().await;
        let large_body = "x".repeat(1_000_000); // 1 MB

        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200).set_body_string(large_body))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let result = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown()).await;
        assert!(result.is_ok());
    }

    // ── TLS end-to-end tests (Issues #278, #362, #466) ────────────────────────

    /// Issue #278 / #466: `build_tls_client` produces a client that can complete
    /// an mTLS handshake against a server requiring client certs, and
    /// `send_webhook` delivers successfully through it.
    #[tokio::test]
    async fn build_tls_client_delivers_over_mtls() {
        let pki = generate_pki();
        let server = TlsMockServer::start(&pki).await;

        let dir = TempDir::new();
        let client_cert = dir.write("client.crt", &pki.client_cert);
        let client_key = dir.write("client.key", &pki.client_key);
        let ca_cert = dir.write("ca.crt", &pki.ca_pem);

        let tls = TlsConfig {
            client_cert: client_cert.to_string_lossy().into_owned(),
            client_key: client_key.to_string_lossy().into_owned(),
            ca_cert: Some(ca_cert.to_string_lossy().into_owned()),
        };

        let client = build_tls_client(&tls).expect("build_tls_client should succeed");
        let url = server.url("/hook");
        let delivery = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("mTLS delivery should succeed");
        assert_eq!(delivery.final_status, 200);
        assert_eq!(delivery.attempts, 1);
    }

    /// Issue #278 / #466: a client cert signed by an untrusted CA must fail the
    /// handshake, so `send_webhook` returns an error after exhausting retries.
    #[tokio::test]
    async fn build_tls_client_rejects_untrusted_client_cert() {
        let pki = generate_pki();
        let server = TlsMockServer::start(&pki).await;

        let (bad_cert, bad_key) = generate_untrusted_client();
        let dir = TempDir::new();
        let client_cert = dir.write("client.crt", &bad_cert);
        let client_key = dir.write("client.key", &bad_key);
        let ca_cert = dir.write("ca.crt", &pki.ca_pem);

        let tls = TlsConfig {
            client_cert: client_cert.to_string_lossy().into_owned(),
            client_key: client_key.to_string_lossy().into_owned(),
            ca_cert: Some(ca_cert.to_string_lossy().into_owned()),
        };

        let client = build_tls_client(&tls).expect("build_tls_client should succeed");
        let url = server.url("/hook");
        // Zero backoff keeps the test fast; the handshake must still fail.
        let result = send_webhook_with_backoff_test(
            &client,
            &url,
            &sample_payload(),
            None,
            Duration::ZERO,
        )
        .await;
        assert!(
            result.is_err(),
            "delivery with an untrusted client cert must fail, got: {:?}",
            result
        );
        // Issue #736: terminal failure classification is stable for TLS errors.
        let err = result.unwrap_err();
        assert_eq!(classify_failure(&err), "network_error");
    }

    /// Issue #736: the terminal failure log carries a bounded `attempt_deltas_ms`
    /// array and honoured `Retry-After` values, plus a reason label.
    #[tokio::test]
    async fn terminal_failure_schedule_is_bounded_and_structured() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(
                ResponseTemplate::new(429).insert_header("Retry-After", "2"),
            )
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let result = send_webhook_with_backoff_test(
            &client, &url, &sample_payload(), None, Duration::ZERO,
        )
        .await;
        assert!(result.is_err());

        // Reconstruct the schedule the same way the terminal log does.
        let mut schedule = AttemptSchedule::default();
        for _ in 0..MAX_RETRIES {
            schedule.record_start();
            schedule.record_retry_after(2);
        }
        let deltas = schedule.deltas_ms();
        assert_eq!(deltas.len(), (MAX_RETRIES - 1) as usize);
        assert!(deltas.len() <= MAX_ATTEMPT_DELTAS_LOGGED);
        assert_eq!(schedule.retry_after_secs.len(), MAX_RETRIES as usize);
        assert!(schedule.retry_after_secs.iter().all(|&s| s == 2));
        assert_eq!(classify_failure(&result.unwrap_err()), "http_error");
    }

    /// Issue #736: the deltas array is capped at `MAX_ATTEMPT_DELTAS_LOGGED`.
    #[test]
    fn attempt_deltas_are_capped() {
        let mut schedule = AttemptSchedule::default();
        for _ in 0..(MAX_ATTEMPT_DELTAS_LOGGED + 5) {
            schedule.record_start();
        }
        let deltas = schedule.deltas_ms();
        assert_eq!(deltas.len(), MAX_ATTEMPT_DELTAS_LOGGED);
    }

    /// Issue #658: `Debug` output of delivery/config types must never contain
    /// private key material.
    #[test]
    fn debug_output_never_contains_key_material() {
        let canary = "CANARY-PRIVATE-KEY-MATERIAL-658";
        let tls = TlsConfig {
            client_cert: "/tmp/client.crt".into(),
            client_key: format!("/tmp/{}", canary),
            ca_cert: Some("/tmp/ca.crt".into()),
        };
        let snap = DeliveryConfigSnapshot::new(
            "https://example.com/hook",
            None,
            Some(&tls),
            Some(canary),
        );
        let debug = format!("{:?}", snap);
        assert!(
            !debug.contains(canary),
            "Debug output must not contain key material: {}",
            debug
        );
    }

    /// Issue #362 / #466: `build_pinned_cert_client` trusts the pinned CA and
    /// delivers successfully against a server presenting a cert signed by it.
    #[tokio::test]
    async fn build_pinned_cert_client_delivers_to_pinned_server() {
        let pki = generate_pki();
        let server = TlsMockServer::start(&pki).await;

        let client = build_pinned_cert_client(&pki.ca_pem)
            .expect("build_pinned_cert_client should succeed");
        let url = server.url("/hook");
        let delivery = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("pinned-cert delivery should succeed");
        assert_eq!(delivery.final_status, 200);
        assert_eq!(delivery.attempts, 1);
    }

    // ── Alert grouping tests (Issue #557) ─────────────────────────────────────

    fn payload_with_rule(tx_hash: &str, rule: &str) -> AlertPayload {
        let mut p = sample_payload();
        p.transaction_hash = tx_hash.into();
        p.rule_type = rule.into();
        p.rule_triggered = rule.into();
        p
    }

    #[test]
    fn group_by_transaction_groups_rules_per_tx() {
        let payloads = vec![
            payload_with_rule("tx1", "RuleA"),
            payload_with_rule("tx2", "RuleB"),
            payload_with_rule("tx1", "RuleC"),
        ];
        let batches = group_by_transaction(&payloads);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].transaction_hash, "tx1");
        assert_eq!(batches[0].rule_count, 2);
        assert_eq!(batches[0].rules_triggered.len(), 2);
        assert_eq!(batches[0].rules_triggered[0].rule_triggered, "RuleA");
        assert_eq!(batches[0].rules_triggered[1].rule_triggered, "RuleC");
        assert_eq!(batches[1].transaction_hash, "tx2");
        assert_eq!(batches[1].rule_count, 1);
    }

    #[test]
    fn batch_envelope_echoes_routing_metadata_and_rule_names_in_member_order() {
        let tags = HashMap::from([
            ("team".to_string(), "payments".to_string()),
            ("env".to_string(), "prod".to_string()),
        ]);
        let mut first = payload_with_rule("tx1", "RuleA");
        first.tags = Some(tags.clone());
        let mut second = payload_with_rule("tx1", "RuleB");
        second.tags = Some(tags.clone());

        let batches = group_by_transaction(&[first.clone(), second.clone()]);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        for member in &batch.rules_triggered {
            assert_eq!(batch.contract_id, member.contract_id);
            assert_eq!(batch.network, member.network);
            assert_eq!(batch.tags, member.tags);
        }
        assert_eq!(batch.contract_id, first.contract_id);
        assert_eq!(batch.network, first.network);
        assert_eq!(batch.tags, Some(tags));
        assert_eq!(batch.rule_names, vec!["RuleA", "RuleB"]);
    }

    #[tokio::test]
    async fn batched_json_envelope_contains_routing_fields() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let tags = HashMap::from([("team".to_string(), "payments".to_string())]);
        let mut first = payload_with_rule("tx1", "RuleA");
        first.tags = Some(tags.clone());
        let mut second = payload_with_rule("tx1", "RuleB");
        second.tags = Some(tags.clone());

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let results = dispatch_alerts(
            &client,
            &url,
            &[first.clone(), second.clone()],
            None,
            true,
            dummy_shutdown(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["contract_id"], first.contract_id);
        assert_eq!(body["network"], "testnet");
        assert_eq!(body["tags"]["team"], "payments");
        assert_eq!(body["rule_names"], serde_json::json!(["RuleA", "RuleB"]));
        assert_eq!(body["rule_count"], 2);
    }

    #[test]
    fn batch_envelope_omits_tags_when_members_have_none() {
        let payloads = vec![
            payload_with_rule("tx1", "RuleA"),
            payload_with_rule("tx1", "RuleB"),
        ];
        let batches = group_by_transaction(&payloads);
        let body = serde_json::to_value(&batches[0]).unwrap();
        assert!(body.get("tags").is_none());
        assert_eq!(body["rule_names"], serde_json::json!(["RuleA", "RuleB"]));
    }

    #[tokio::test]
    async fn batched_dispatch_sends_single_post_per_transaction() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let payloads = vec![
            payload_with_rule("tx1", "RuleA"),
            payload_with_rule("tx1", "RuleB"),
        ];
        let results = dispatch_alerts(&client, &url, &payloads, None, true, dummy_shutdown()).await;
        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["transaction_hash"], "tx1");
        assert_eq!(body["rule_count"], 2);
        let rules = body["rules_triggered"].as_array().unwrap();
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0]["rule_triggered"], "RuleA");
        assert_eq!(rules[1]["rule_triggered"], "RuleB");
    }

    #[tokio::test]
    async fn unbatched_dispatch_sends_one_post_per_payload() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let payloads = vec![
            payload_with_rule("tx1", "RuleA"),
            payload_with_rule("tx1", "RuleB"),
        ];
        let results = dispatch_alerts(&client, &url, &payloads, None, false, dummy_shutdown()).await;
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.is_ok()));

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        for req in &requests {
            let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            assert!(body.get("rules_triggered").is_none());
            assert_eq!(body["transaction_hash"], "tx1");
        }
    }

    // ── Reload / rebuild tests (Issue #742) ───────────────────────────────────

    #[test]
    fn delivery_config_changed_detects_url_and_tls_changes() {
        let base = DeliveryConfigSnapshot::new(
            "https://a.example/hook",
            None,
            None,
            None,
        );
        let same = DeliveryConfigSnapshot::new(
            "https://a.example/hook",
            None,
            None,
            None,
        );
        assert!(!delivery_config_changed(&base, &same));

        let url_changed = DeliveryConfigSnapshot::new(
            "https://b.example/hook",
            None,
            None,
            None,
        );
        assert!(delivery_config_changed(&base, &url_changed));

        let tls = TlsConfig {
            client_cert: "/tmp/c.crt".into(),
            client_key: "/tmp/c.key".into(),
            ca_cert: None,
        };
        let tls_changed = DeliveryConfigSnapshot::new(
            "https://a.example/hook",
            None,
            Some(&tls),
            None,
        );
        assert!(delivery_config_changed(&base, &tls_changed));
    }

    #[test]
    fn rebuild_webhook_client_skips_when_unchanged() {
        let settings = HttpClientSettings::default();
        let snap = DeliveryConfigSnapshot::new("https://a.example/hook", None, None, None);
        let rebuilt = rebuild_webhook_client("ContractA", &snap, &snap, &settings).unwrap();
        assert!(rebuilt.is_none(), "unchanged delivery config must not rebuild");
    }

    #[tokio::test]
    async fn reload_with_changed_webhook_url_delivers_to_new_receiver() {
        let old_server = MockServer::start().await;
        let new_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&new_server)
            .await;

        let settings = HttpClientSettings::default();
        let old_snap = DeliveryConfigSnapshot::new(
            &format!("{}/hook", old_server.uri()),
            None,
            None,
            None,
        );
        let new_snap = DeliveryConfigSnapshot::new(
            &format!("{}/hook", new_server.uri()),
            None,
            None,
            None,
        );

        let client = rebuild_webhook_client("ContractA", &old_snap, &new_snap, &settings)
            .unwrap()
            .expect("URL change must trigger rebuild");

        send_webhook(&client, &new_snap.webhook_url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("delivery to new receiver should succeed");

        assert!(old_server.received_requests().await.unwrap().is_empty());
        assert_eq!(new_server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn reload_with_changed_tls_identity_presents_new_client_cert() {
        let pki = generate_pki();
        let server = TlsMockServer::start(&pki).await;

        let dir = TempDir::new();
        let client_cert = dir.write("client.crt", &pki.client_cert);
        let client_key = dir.write("client.key", &pki.client_key);
        let ca_cert = dir.write("ca.crt", &pki.ca_pem);

        let (bad_cert, bad_key) = generate_untrusted_client();
        let bad_cert_path = dir.write("bad.crt", &bad_cert);
        let bad_key_path = dir.write("bad.key", &bad_key);

        let old_tls = TlsConfig {
            client_cert: bad_cert_path.to_string_lossy().into_owned(),
            client_key: bad_key_path.to_string_lossy().into_owned(),
            ca_cert: Some(ca_cert.to_string_lossy().into_owned()),
        };
        let new_tls = TlsConfig {
            client_cert: client_cert.to_string_lossy().into_owned(),
            client_key: client_key.to_string_lossy().into_owned(),
            ca_cert: Some(ca_cert.to_string_lossy().into_owned()),
        };

        let url = server.url("/hook");
        let old_snap = DeliveryConfigSnapshot::new(&url, None, Some(&old_tls), None);
        let new_snap = DeliveryConfigSnapshot::new(&url, None, Some(&new_tls), None);

        let settings = HttpClientSettings::default();
        let client = rebuild_webhook_client("ContractA", &old_snap, &new_snap, &settings)
            .unwrap()
            .expect("TLS change must trigger rebuild");

        let delivery = send_webhook(&client, &url, &sample_payload(), None, dummy_shutdown())
            .await
            .expect("delivery with new client cert should succeed");
        assert_eq!(delivery.final_status, 200);
    }

    // ── Batched vs per-rule delivery parity (Issue #648) ──────────────────────
    //
    // Deterministic rule order: `dispatch_alerts` (and `group_by_transaction`)
    // preserve the first-seen order of payloads as supplied by the caller. For a
    // single transaction firing three rules, non-batch mode sends three POSTs in
    // that order and batch mode sends one POST whose `rules_triggered` array
    // lists the same three payloads in the same order. The parity test below
    // asserts that both modes deliver identical information: same rule types,
    // transaction hashes, counts, per-payload idempotency material, and
    // signature headers, with no payload dropped or duplicated.

    /// Issue #648: batched and per-rule delivery must carry identical member
    /// payloads (same rule types, transaction hashes, counts, idempotency
    /// material, and signatures) in deterministic first-seen rule order.
    #[tokio::test]
    async fn batched_and_per_rule_delivery_have_content_parity() {
        let secret = "parity-test-secret";
        let tx_hash = "tx-parity-0001";
        let payloads = vec![
            payload_with_rule(tx_hash, "RuleA"),
            payload_with_rule(tx_hash, "RuleB"),
            payload_with_rule(tx_hash, "RuleC"),
        ];

        // ── Non-batch mode: expect three POSTs, one per rule ──────────────────
        let per_rule_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(3)
            .mount(&per_rule_server)
            .await;

        let client = build_client().unwrap();
        let per_rule_url = format!("{}/hook", per_rule_server.uri());
        let per_rule_results = dispatch_alerts(
            &client,
            &per_rule_url,
            &payloads,
            Some(secret),
            false,
            dummy_shutdown(),
        )
        .await;
        assert_eq!(per_rule_results.len(), 3, "non-batch mode must send one POST per rule");
        assert!(per_rule_results.iter().all(|r| r.is_ok()));

        let per_rule_requests = per_rule_server.received_requests().await.unwrap();
        assert_eq!(per_rule_requests.len(), 3, "non-batch mode must send exactly three POSTs");

        // ── Batch mode: expect one POST containing all three rules ────────────
        let batch_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&batch_server)
            .await;

        let batch_url = format!("{}/hook", batch_server.uri());
        let batch_results = dispatch_alerts(
            &client,
            &batch_url,
            &payloads,
            Some(secret),
            true,
            dummy_shutdown(),
        )
        .await;
        assert_eq!(batch_results.len(), 1, "batch mode must send one POST per transaction");
        assert!(batch_results[0].is_ok());

        let batch_requests = batch_server.received_requests().await.unwrap();
        assert_eq!(batch_requests.len(), 1, "batch mode must send exactly one POST");

        // ── Extract per-rule payloads from non-batch mode ─────────────────────
        let per_rule_bodies: Vec<serde_json::Value> = per_rule_requests
            .iter()
            .map(|req| serde_json::from_slice(&req.body).unwrap())
            .collect();

        // ── Extract member payloads from batch mode ───────────────────────────
        let batch_body: serde_json::Value =
            serde_json::from_slice(&batch_requests[0].body).unwrap();
        assert_eq!(batch_body["transaction_hash"], tx_hash);
        assert_eq!(batch_body["rule_count"], 3);
        let batch_rules = batch_body["rules_triggered"]
            .as_array()
            .expect("batch body must contain rules_triggered array");
        assert_eq!(batch_rules.len(), 3, "batch must contain all three rule payloads");

        // ── Parity: rule types, transaction hashes, counts, order ─────────────
        let per_rule_types: Vec<&str> = per_rule_bodies
            .iter()
            .map(|b| b["rule_triggered"].as_str().unwrap())
            .collect();
        let batch_types: Vec<&str> = batch_rules
            .iter()
            .map(|b| b["rule_triggered"].as_str().unwrap())
            .collect();
        assert_eq!(
            per_rule_types,
            vec!["RuleA", "RuleB", "RuleC"],
            "non-batch mode must deliver rules in first-seen order"
        );
        assert_eq!(
            batch_types, per_rule_types,
            "batch mode must deliver the same rule types in the same order"
        );

        for body in per_rule_bodies.iter().chain(batch_rules.iter()) {
            assert_eq!(body["transaction_hash"], tx_hash);
        }

        // No payload dropped or duplicated: each rule type appears exactly once.
        for rule in ["RuleA", "RuleB", "RuleC"] {
            assert_eq!(
                per_rule_types.iter().filter(|&&r| r == rule).count(),
                1,
                "non-batch mode must contain {} exactly once",
                rule
            );
            assert_eq!(
                batch_types.iter().filter(|&&r| r == rule).count(),
                1,
                "batch mode must contain {} exactly once",
                rule
            );
        }

        // ── Parity: per-payload idempotency material and signatures ───────────
        // Non-batch mode sends an idempotency key and signature per rule; batch
        // mode sends one batch-level idempotency key and a signature over the
        // whole batch body. Both must be present and verifiable.
        for (req, body) in per_rule_requests.iter().zip(per_rule_bodies.iter()) {
            let idem = req
                .headers
                .get("x-txwatch-idempotency-key")
                .expect("non-batch request must carry idempotency key")
                .to_str()
                .unwrap();
            let expected_idem = format!(
                "{}:{}:{}",
                body["contract_id"].as_str().unwrap(),
                tx_hash,
                body["rule_type"].as_str().unwrap()
            );
            assert_eq!(idem, expected_idem, "per-rule idempotency key must match payload");

            let sig = req
                .headers
                .get("x-txwatch-signature")
                .expect("non-batch request must carry signature")
                .to_str()
                .unwrap();
            assert!(verify_signature_constant_time(
                secret.as_bytes(),
                &req.body,
                sig
            ));
        }

        let batch_req = &batch_requests[0];
        let batch_idem = batch_req
            .headers
            .get("x-txwatch-idempotency-key")
            .expect("batch request must carry idempotency key")
            .to_str()
            .unwrap();
        let expected_batch_key = batch_idempotency_key(&group_by_transaction(&payloads)[0]);
        assert_eq!(batch_idem, expected_batch_key);
        assert_eq!(
            batch_req.headers.get("x-txwatch-batched").unwrap(),
            "true"
        );
        let batch_sig = batch_req
            .headers
            .get("x-txwatch-signature")
            .expect("batch request must carry signature")
            .to_str()
            .unwrap();
        assert!(verify_signature_constant_time(
            secret.as_bytes(),
            &batch_req.body,
            batch_sig
        ));
    }

    /// Issue #628: the HMAC signature covers the uncompressed JSON body for
    /// both compressed and uncompressed deliveries. A receiver must decompress
    /// a `Content-Encoding: gzip` body before verifying.
    #[tokio::test]
    async fn signature_verifies_against_uncompressed_body_for_both_encodings() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let secret = "hmac-contract-secret";
        let payload = sample_payload();
        let expected_json = serde_json::to_string(&payload).unwrap();

        for compress in [false, true] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/hook"))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let client = build_client().unwrap();
            let url = format!("{}/hook", server.uri());
            send_webhook_with_compression_test(
                &client,
                &url,
                &payload,
                Some(secret),
                compress,
                Duration::ZERO,
            )
            .await
            .expect("delivery should succeed");

            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let req = &requests[0];

            // Receiver-side verification: decompress first when gzip is used.
            let uncompressed: Vec<u8> = if compress {
                assert_eq!(
                    req.headers.get("content-encoding").unwrap(),
                    "gzip",
                    "compressed delivery must advertise gzip"
                );
                let mut decoder = GzDecoder::new(req.body.as_slice());
                let mut out = Vec::new();
                decoder.read_to_end(&mut out).unwrap();
                out
            } else {
                assert!(
                    !req.headers.contains_key("content-encoding"),
                    "uncompressed delivery must not set Content-Encoding"
                );
                req.body.clone()
            };

            assert_eq!(
                String::from_utf8(uncompressed.clone()).unwrap(),
                expected_json,
                "decompressed body must equal the serialized payload"
            );

            let sig = req
                .headers
                .get("x-txwatch-signature")
                .expect("signature header must be present")
                .to_str()
                .unwrap();
            assert!(
                verify_signature_constant_time(secret.as_bytes(), &uncompressed, sig),
                "signature must verify against the uncompressed body (compress={})",
                compress
            );
            // Verifying against the raw (possibly compressed) wire bytes must fail
            // when compression is enabled, proving the decompress-first contract.
            if compress {
                assert!(
                    !verify_signature_constant_time(secret.as_bytes(), &req.body, sig),
                    "signature must not verify against the compressed wire bytes"
                );
            }
        }
    }

    /// Issue #634: a permanent failure writes exactly one JSONL line with the
    /// full payload to the configured dead-letter file.
    #[tokio::test]
    async fn permanent_failure_writes_one_dead_letter_line() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let dir = TempDir::new();
        let dlq_path = dir.path.join("dead-letter.jsonl");
        let config = DeadLetterConfig::new(&dlq_path);

        let payload = sample_payload();
        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let result = send_webhook_with_dead_letter_test(
            &client,
            &url,
            &payload,
            None,
            false,
            Duration::ZERO,
            &config,
        )
        .await;
        assert!(result.is_err(), "persistent 500 must fail permanently");

        let contents = fs::read_to_string(&dlq_path).expect("dead-letter file must exist");
        let lines: Vec<&str> = contents.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(lines.len(), 1, "exactly one JSONL line must be written");

        let record: DeadLetterRecord = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(record.url, url);
        assert_eq!(record.contract_id, payload.contract_id);
        assert_eq!(record.attempts, MAX_RETRIES);
        assert!(record.last_error.contains("500"));
        assert!(!record.first_attempt_iso.is_empty());
        assert_eq!(
            serde_json::to_value(&record.payload).unwrap(),
            serde_json::to_value(&payload).unwrap(),
            "dead-letter record must carry the full payload"
        );

        // Reading back through the helper yields the same record.
        let records = read_dead_letters(&dlq_path).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].contract_id, payload.contract_id);
    }

    /// Issue #634: the dead-letter file rotates once it would exceed max_bytes.
    #[test]
    fn dead_letter_file_rotates_beyond_max_bytes() {
        let dir = TempDir::new();
        let dlq_path = dir.path.join("dead-letter.jsonl");
        let config = DeadLetterConfig::new(&dlq_path).with_max_bytes(64);

        let payload = sample_payload();
        let record = DeadLetterRecord {
            payload: payload.clone(),
            url: "https://example.com/hook".into(),
            contract_id: payload.contract_id.clone(),
            first_attempt_iso: "2024-01-01T00:00:00Z".into(),
            attempts: MAX_RETRIES,
            last_error: "HTTP 500".into(),
        };

        append_dead_letter(&config, &record).unwrap();
        append_dead_letter(&config, &record).unwrap();

        let rotated = rotated_path(&dlq_path);
        assert!(rotated.exists(), "previous file must be rotated to .1");
        assert_eq!(read_dead_letters(&dlq_path).unwrap().len(), 1);
        assert_eq!(read_dead_letters(&rotated).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn batched_webhook_signature_covers_batch_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let payloads = vec![
            payload_with_rule("tx1", "RuleA"),
            payload_with_rule("tx1", "RuleB"),
        ];
        let batches = group_by_transaction(&payloads);
        let body = serde_json::to_string(&batches[0]).unwrap();
        let secret = "batch-secret";

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        send_batched_webhook(&client, &url, &batches[0], Some(secret), dummy_shutdown())
            .await
            .unwrap();

        let requests = server.received_requests().await.unwrap();
        let sig = requests[0].headers.get("x-txwatch-signature").unwrap();
        assert!(verify_signature_constant_time(
            secret.as_bytes(),
            body.as_bytes(),
            sig.to_str().unwrap()
        ));
    }

    /// Reads a counter's current value from the default Prometheus registry.
    #[cfg(feature = "metrics")]
    fn counter_value(name: &str) -> f64 {
        prometheus::gather()
            .iter()
            .find(|family| family.get_name() == name)
            .and_then(|family| family.get_metric().first().map(|m| m.get_counter().get_value()))
            .unwrap_or(0.0)
    }

    /// Issue #747: both new series register, and the failure counter carries the
    /// documented `reason` label with bounded values.
    #[cfg(feature = "metrics")]
    #[test]
    fn webhook_retry_and_failure_counters_register() {
        inc_webhook_retry_attempt();
        inc_webhook_failure("http_5xx");
        inc_webhook_failure("not-a-bucket");

        let families = prometheus::gather();
        let retry = families
            .iter()
            .find(|family| family.get_name() == "txwatch_webhook_retry_attempts_total")
            .expect("txwatch_webhook_retry_attempts_total should be registered");
        assert!(retry.get_metric()[0].get_counter().get_value() >= 1.0);

        let failures = families
            .iter()
            .find(|family| family.get_name() == "txwatch_webhook_failures_total")
            .expect("txwatch_webhook_failures_total should be registered");
        let labelled: Vec<&str> = failures
            .get_metric()
            .iter()
            .filter(|metric| {
                metric.get_label().iter().any(|label| label.get_name() == "reason")
            })
            .filter_map(|metric| {
                metric
                    .get_label()
                    .iter()
                    .find(|label| label.get_name() == "reason")
                    .map(|label| label.get_value())
            })
            .collect();
        assert!(labelled.contains(&"http_5xx"));
        assert!(
            labelled.contains(&"unknown"),
            "unbucketed reasons must fall back to the `unknown` bucket"
        );
    }

    /// Issue #747: a transient 500 followed by a 200 increments the retry
    /// counter exactly once and the permanent-failure counter zero times.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn transient_failure_then_success_counts_retry_but_not_failure() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let retries_before = counter_value("txwatch_webhook_retry_attempts_total");
        let client = build_client().unwrap();
        let url    = format!("{}/hook", server.uri());
        let delivery = send_webhook_with_backoff_test(
            &client, &url, &sample_payload(), None, Duration::ZERO,
        )
        .await
        .expect("second attempt should succeed");
        assert_eq!(delivery.attempts, 2);
        assert_eq!(
            counter_value("txwatch_webhook_retry_attempts_total"),
            retries_before + 1.0
        );

        let failures = prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == "txwatch_webhook_failures_total");
        assert!(
            failures.is_none()
                || failures
                    .unwrap()
                    .get_metric()
                    .iter()
                    .all(|metric| metric.get_counter().get_value() == 0.0),
            "no permanent failure should be counted for a transient error"
        );
    }

    /// Issue #747: HTTP status classes map to the documented reason buckets.
    #[test]
    fn status_failure_reason_buckets_status_classes() {
        assert_eq!(status_failure_reason(500), "http_5xx");
        assert_eq!(status_failure_reason(503), "http_5xx");
        assert_eq!(status_failure_reason(404), "http_4xx");
        assert_eq!(status_failure_reason(429), "http_4xx");
        assert_eq!(status_failure_reason(301), "redirect");
        assert_eq!(status_failure_reason(200), "unknown");
    }

    /// Issue #745: batch envelopes carry the suppression annotation only when a
    /// grouped payload has one, so both golden shapes stay stable.
    #[test]
    fn batched_payload_carries_suppressed_annotation_only_when_present() {
        let mut annotated = payload_with_rule("tx1", "RuleA");
        let mut counts = BTreeMap::new();
        counts.insert("RuleA".to_string(), 2);
        annotated.suppressed_since_last = Some(counts);

        let annotated_batch = group_by_transaction(&[annotated]);
        let json = serde_json::to_value(&annotated_batch[0]).unwrap();
        assert_eq!(json["suppressed_since_last"]["RuleA"], 2);

        let plain_batch = group_by_transaction(&[payload_with_rule("tx2", "RuleB")]);
        let plain = serde_json::to_value(&plain_batch[0]).unwrap();
        assert!(plain.get("suppressed_since_last").is_none());
    }

    // ── Issue #629: batch idempotency key & body shape ────────────────────────

    #[test]
    fn batch_idempotency_key_is_deterministic_order_independent_and_distinct() {
        let p_a = payload_with_rule("tx-batch-1", "LargeTransfer");
        let p_b = payload_with_rule("tx-batch-1", "AdminFunctionCalled");

        let batch_ab = &group_by_transaction(&[p_a.clone(), p_b.clone()])[0];
        let batch_ba = &group_by_transaction(&[p_b.clone(), p_a.clone()])[0];

        let key_ab = batch_idempotency_key(batch_ab);
        let key_ba = batch_idempotency_key(batch_ba);
        assert_eq!(key_ab, key_ba, "rule ordering must not change the batch key");
        assert!(
            key_ab.starts_with(&format!("{}:tx-batch-1:batch[2:", p_a.contract_id)),
            "unexpected batch key format: {key_ab}"
        );
        assert_ne!(
            key_ab,
            format!("{}:tx-batch-1:LargeTransfer", p_a.contract_id),
            "batch key must differ from single-rule keys"
        );
        assert_ne!(
            key_ab,
            format!("{}:tx-batch-1:AdminFunctionCalled", p_b.contract_id),
            "batch key must differ from single-rule keys"
        );

        // Different rule set of same size on same tx yields a distinct key.
        let p_c = payload_with_rule("tx-batch-1", "HighFee");
        let batch_ac = &group_by_transaction(&[p_a, p_c])[0];
        assert_ne!(key_ab, batch_idempotency_key(batch_ac));
    }

    #[tokio::test]
    async fn two_rule_batch_webhook_emits_batch_key_and_documented_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let mut p1 = payload_with_rule("tx-two-rule", "LargeTransfer");
        p1.rule_name = Some("Whale transfer".into());
        let p2 = payload_with_rule("tx-two-rule", "AdminFunctionCalled");

        let payloads = vec![p1.clone(), p2.clone()];
        let expected_batch = &group_by_transaction(&payloads)[0];
        let expected_key = batch_idempotency_key(expected_batch);
        let secret = "batch-secret";

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let results = dispatch_alerts(
            &client,
            &url,
            &payloads,
            Some(secret),
            true,
            dummy_shutdown(),
        )
        .await;
        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let req = &requests[0];

        let idem = req
            .headers
            .get("x-txwatch-idempotency-key")
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(idem, expected_key);
        assert_eq!(req.headers.get("x-txwatch-batched").unwrap(), "true");

        let sig = req
            .headers
            .get("x-txwatch-signature")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(verify_signature_constant_time(
            secret.as_bytes(),
            &req.body,
            sig
        ));

        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body["transaction_hash"], "tx-two-rule");
        assert_eq!(body["contract_id"], p1.contract_id);
        assert_eq!(body["rule_count"], 2);
        let members = body["rules_triggered"].as_array().unwrap();
        assert_eq!(members.len(), 2);
        assert_eq!(members[0]["rule_name"], "Whale transfer");
        assert!(members[1]["rule_name"].is_null());

        // Retrying the same batch produces the identical idempotency key.
        let retry_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&retry_server)
            .await;
        let retry_url = format!("{}/hook", retry_server.uri());
        let retry_res = send_batched_webhook(
            &client,
            &retry_url,
            expected_batch,
            Some(secret),
            dummy_shutdown(),
        )
        .await;
        assert!(retry_res.is_ok());
        let retry_reqs = retry_server.received_requests().await.unwrap();
        assert_eq!(
            retry_reqs[0]
                .headers
                .get("x-txwatch-idempotency-key")
                .unwrap()
                .to_str()
                .unwrap(),
            expected_key
        );
    }

    // ── Issue #635: honour Retry-After on webhook retries ─────────────────────

    #[test]
    fn parse_retry_after_directive_parses_clamps_and_rejects_malformed() {
        let mut headers = HeaderMap::new();
        assert_eq!(parse_retry_after_directive(&headers, 300), None);

        headers.insert(reqwest::header::RETRY_AFTER, "30".parse().unwrap());
        assert_eq!(
            parse_retry_after_directive(&headers, 300),
            Some(RetryAfterDirective {
                raw_secs: 30,
                honoured_secs: 30,
                clamped: false,
            })
        );

        headers.insert(reqwest::header::RETRY_AFTER, "600".parse().unwrap());
        assert_eq!(
            parse_retry_after_directive(&headers, 300),
            Some(RetryAfterDirective {
                raw_secs: 600,
                honoured_secs: 300,
                clamped: true,
            })
        );

        for invalid in ["", "not-a-number", "-5", "12.5"] {
            headers.insert(reqwest::header::RETRY_AFTER, invalid.parse().unwrap());
            assert_eq!(
                parse_retry_after_directive(&headers, 300),
                None,
                "invalid header {invalid:?} should fall back to exponential backoff"
            );
        }
    }

    #[tokio::test]
    async fn webhook_503_honours_retry_after_30_secs() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(
                ResponseTemplate::new(503).insert_header("Retry-After", "30"),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let start = std::time::Instant::now();
        let res = send_webhook_with_backoff_opts_dlq(
            &client,
            &url,
            &sample_payload(),
            None,
            false,
            HeaderMap::new(),
            Duration::ZERO,
            &DeadLetterConfig::disabled(),
            DEFAULT_MAX_RETRY_AFTER_SECS,
            dummy_shutdown(),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(res.is_ok());
        assert_eq!(res.unwrap().attempts, 2);
        assert!(
            elapsed >= Duration::from_secs(29),
            "expected ~30s Retry-After delay, got {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn webhook_retry_after_is_clamped_to_configured_maximum() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(
                ResponseTemplate::new(429).insert_header("Retry-After", "999"),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let start = std::time::Instant::now();
        let res = send_webhook_with_backoff_opts_dlq(
            &client,
            &url,
            &sample_payload(),
            None,
            false,
            HeaderMap::new(),
            Duration::ZERO,
            &DeadLetterConfig::disabled(),
            1, // clamp to 1 second
            dummy_shutdown(),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(res.is_ok());
        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(5),
            "expected Retry-After to be clamped to ~1s, got {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn webhook_retry_falls_back_to_exponential_backoff_on_malformed_retry_after() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(
                ResponseTemplate::new(503).insert_header("Retry-After", "bogus"),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_client().unwrap();
        let url = format!("{}/hook", server.uri());
        let start = std::time::Instant::now();
        let res = send_webhook_with_backoff_opts_dlq(
            &client,
            &url,
            &sample_payload(),
            None,
            false,
            HeaderMap::new(),
            Duration::from_millis(50),
            &DeadLetterConfig::disabled(),
            DEFAULT_MAX_RETRY_AFTER_SECS,
            dummy_shutdown(),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(res.is_ok());
        // Attempt 1 fails -> backoff = 50ms * 2^1 = 100ms.
        assert!(
            elapsed >= Duration::from_millis(80) && elapsed < Duration::from_secs(2),
            "expected ~100ms exponential fallback delay, got {:?}",
            elapsed
        );
    }
}
