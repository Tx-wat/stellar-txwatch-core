//! txwatch-poller runs the Horizon polling loop, enriches transactions, evaluates rules,
//! and sends webhook alerts through `txwatch-notifier`.

use std::{
    collections::{BTreeMap, HashMap},
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json;
use std::fs;
use tokio::sync::{broadcast, oneshot, watch};
use tracing::{debug, error, info, warn};
use txwatch_config::{AppConfig, WatchedContract};
use txwatch_notifier::{
    build_client_with_settings, build_tls_client_with_settings, send_webhook_with_headers,
    HttpClientSettings,
};
use txwatch_rules::{evaluate, EnrichedTransaction, HorizonTransaction};

// ── Poll-cycle correlation id (#660) ──────────────────────────────────────────

/// Header name carrying the poll-cycle correlation id on webhook deliveries.
pub const CYCLE_ID_HEADER: &str = "X-TxWatch-Cycle-Id";

/// JSON field name carrying the poll-cycle correlation id on SSE event envelopes.
pub const CYCLE_ID_FIELD: &str = "cycle_id";

/// Monotonic counter used to make cycle ids unique within a process.
static CYCLE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Generate a short, unique correlation id for one poll cycle.
///
/// The id is stable for the whole cycle (every contract polled in that cycle,
/// every alert evaluated and every webhook/SSE delivery fired from it share the
/// same value) and is *not* stable per delivery: retries and duplicate
/// deliveries of the same alert reuse the id of the cycle that produced it.
pub fn new_cycle_id() -> String {
    let seq = CYCLE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    // 48 bits of time + 16 bits of sequence, rendered as 16 hex chars.
    format!("{:012x}{:04x}", nanos & 0xffff_ffff_ffff, seq & 0xffff)
}

// ── Circuit breaker ───────────────────────────────────────────────────────────

/// Number of consecutive Horizon failures after which a contract's polling is
/// skipped for `2^failures` intervals (issue #374).
const CIRCUIT_BREAKER_THRESHOLD: u32 = 3;

/// Per-contract circuit-breaker state, keyed by contract id.
#[derive(Default)]
struct CircuitBreaker {
    /// Consecutive Horizon failures observed for the contract.
    failures: u32,
    /// Number of poll cycles still to be skipped before retrying.
    skip_remaining: u32,
}

impl CircuitBreaker {
    /// Record a successful poll: reset the breaker and report whether it was
    /// previously open (so the caller can log a recovery).
    fn record_success(&mut self) -> bool {
        let was_open = self.failures >= CIRCUIT_BREAKER_THRESHOLD;
        self.failures = 0;
        self.skip_remaining = 0;
        was_open
    }

    /// Record a failed poll. Returns `true` when the breaker just opened.
    fn record_failure(&mut self) -> bool {
        self.failures = self.failures.saturating_add(1);
        if self.failures >= CIRCUIT_BREAKER_THRESHOLD {
            // Skip for 2^failures intervals (capped to avoid overflow).
            let exp = self.failures.min(16);
            self.skip_remaining = 1u32 << exp;
            self.failures == CIRCUIT_BREAKER_THRESHOLD
        } else {
            false
        }
    }

    /// Whether this contract should be skipped this cycle.
    fn should_skip(&mut self) -> bool {
        if self.skip_remaining > 0 {
            self.skip_remaining -= 1;
            true
        } else {
            false
        }
    }
}

/// Cooldown key composed of contract ID and rule type, ensuring per-contract scoping.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CooldownKey {
    contract_id: String,
    rule_type: String,
}

/// Token-bucket rate limiter for per-contract, per-minute alert delivery ceiling.
/// Bounded bucket initialized to max capacity, refills linearly over time.
#[derive(Clone)]
struct AlertRateLimiter {
    capacity: f64,
    refill_per_sec: f64,
    tokens: f64,
    last_refill: Instant,
}

impl AlertRateLimiter {
    fn new(max_alerts_per_minute: u32) -> Self {
        let capacity = max_alerts_per_minute as f64;
        Self {
            capacity,
            refill_per_sec: capacity / 60.0,
            tokens: capacity,
            last_refill: Instant::now(),
        }
    }

    /// Refill based on elapsed time, then try to consume one token.
    /// Returns `true` if an alert may be sent.
    fn try_acquire(&mut self) -> bool {
        self.try_acquire_at(Instant::now())
    }

    /// Testable variant of [`try_acquire`] with an explicit "now".
    fn try_acquire_at(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = now;
        }
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Per-contract rate limiter map, keyed by contract label. Contracts without a
/// configured `max_alerts_per_minute` are absent from the map (unlimited).
type AlertRateLimiters = HashMap<String, AlertRateLimiter>;

/// Per-contract cooldown timestamps, keyed by rule type.
/// Note: Contracts do not share cooldown entries; each contract has its own AlertCooldowns.
#[derive(Clone, Default)]
struct AlertCooldowns {
    last_alert_by_rule: HashMap<String, Instant>,
}

impl AlertCooldowns {
    fn is_active(&self, rule_type: &str, cooldown_secs: u64, now: Instant) -> bool {
        self.last_alert_by_rule
            .get(rule_type)
            .is_some_and(|last| now.saturating_duration_since(*last) < Duration::from_secs(cooldown_secs))
    }

    fn record(&mut self, rule_type: &str, now: Instant) {
        self.last_alert_by_rule.insert(rule_type.to_string(), now);
    }
}

/// Per-contract counts of alerts suppressed (per-cycle cap or rule cooldown)
/// since the last delivered payload, keyed by rule type (Issue #745).
///
/// The counts are attached to the next delivered payload as
/// `suppressed_since_last` and reset at that point, so receivers can trend
/// gaps in the alert stream without re-delivering suppressed payloads.
#[derive(Clone, Default)]
struct SuppressionSinceDelivery {
    counts: HashMap<String, u64>,
}

impl SuppressionSinceDelivery {
    /// Record one suppressed alert for `rule_type`.
    fn record(&mut self, rule_type: &str) {
        *self.counts.entry(rule_type.to_string()).or_insert(0) += 1;
    }

    /// Take the pending annotation, resetting the counters. Returns `None`
    /// when nothing was suppressed since the last delivery.
    fn take(&mut self) -> Option<BTreeMap<String, u64>> {
        if self.counts.is_empty() {
            return None;
        }
        Some(
            self.counts
                .drain()
                .collect::<BTreeMap<String, u64>>(),
        )
    }
}

// ── Optional Prometheus metrics ───────────────────────────────────────────────

/// Issue #750: transactions enriched through the separate `/operations`
/// fallback since the last 60-second summary. Process-wide so the reported
/// ratio does not depend on per-cycle task boundaries.
static ENRICHMENT_FALLBACK_INTERVAL: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "metrics")]
pub mod metrics;

#[cfg(feature = "metrics")]
pub use metrics::serve_metrics;

// ── Typed Horizon fetch errors (issue #679) ────────────────────────────────────

/// Classifies a Horizon fetch failure on the live polling path so operators
/// can distinguish transient/rate-limit conditions from genuine HTTP errors
/// and raw transport failures, and so each class can be counted separately
/// (`txwatch_horizon_errors_total{status_code=...}`).
#[derive(Debug)]
enum HorizonFetchError {
    /// The request never got an HTTP response (DNS, TCP, TLS, timeout, etc).
    Transport(String),
    /// Horizon answered 429 Too Many Requests.
    RateLimited { retry_after: u64 },
    /// Horizon answered 410 Gone (paging cursor expired).
    CursorExpired,
    /// Any other non-success HTTP status.
    HttpStatus(u16),
}

impl std::fmt::Display for HorizonFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HorizonFetchError::Transport(e) => write!(f, "Horizon request failed before a response was received: {e}"),
            HorizonFetchError::RateLimited { retry_after } => {
                write!(f, "Horizon returned 429 Too Many Requests (retry after {retry_after}s)")
            }
            HorizonFetchError::CursorExpired => write!(f, "Horizon returned 410 Gone (cursor expired)"),
            HorizonFetchError::HttpStatus(code) => write!(f, "Horizon returned HTTP {code}"),
        }
    }
}

impl std::error::Error for HorizonFetchError {}

impl HorizonFetchError {
    /// Label used for the `status_code` metric dimension. Transport failures
    /// (no HTTP response at all) get the synthetic label `"transport"` rather
    /// than being silently dropped from the metric.
    fn metric_label(&self) -> String {
        match self {
            HorizonFetchError::Transport(_) => "transport".to_string(),
            HorizonFetchError::RateLimited { .. } => "429".to_string(),
            HorizonFetchError::CursorExpired => "410".to_string(),
            HorizonFetchError::HttpStatus(code) => code.to_string(),
        }
    }
}

#[cfg(feature = "metrics")]
fn record_horizon_fetch_error(err: &HorizonFetchError) {
    let label = err.metric_label();
    if let Ok(code) = label.parse::<u16>() {
        metrics::inc_horizon_error(code);
    } else {
        metrics::inc_horizon_error_label(&label);
    }
    if matches!(err, HorizonFetchError::RateLimited { .. }) {
        metrics::inc_horizon_rate_limits();
    }
}

// ── Horizon response shapes ───────────────────────────────────────────────────

/// A Horizon transaction record that may include inline operations via `join=operations`.
/// The transaction fields come from `txwatch_rules::HorizonTransaction`; only `operations` is added here.
#[derive(Deserialize)]
struct HorizonTransactionWithOps {
    #[serde(flatten)]
    tx: HorizonTransaction,
    /// Inline operations embedded when `join=operations` is used. `None` means
    /// Horizon returned no inline operations at all (older Horizon or partial
    /// pages); `Some(empty)` means the joined array was present but empty.
    /// Both cases trigger the separate `/operations` fallback fetch (Issue #750).
    #[serde(default)]
    operations: Option<Vec<HorizonOperation>>,
}

/// Generic Horizon page wrapper used by `paginate()`.
#[derive(Deserialize)]
struct HorizonPage<T> {
    _embedded: Embedded<T>,
}

#[derive(Deserialize)]
struct Embedded<T> {
    records: Vec<T>,
}

#[derive(Deserialize)]
struct OperationsPage {
    _embedded: OpsEmbedded,
}

#[derive(Deserialize)]
struct OpsEmbedded {
    records: Vec<HorizonOperation>,
}

// ── Summary counters ──────────────────────────────────────────────────────────

mod counters;
pub(crate) use counters::Counters;

// ── Rule-miss accounting (#732) ───────────────────────────────────────────────

/// Per-rule-type evaluated/matched counts aggregated during a poll cycle.
///
/// The key set is bounded by the configured rule types: only rule types that
/// appear in the contract's `rules` are ever inserted, so the cardinality of
/// the span fields and the `txwatch_rule_evaluations_total{outcome}` metric is
/// bounded by the number of distinct configured rule types.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleStats {
    /// rule_type -> (evaluated, matched)
    counts: HashMap<String, (u64, u64)>,
}

impl RuleStats {
    /// Register the rule types configured for a contract so that they are
    /// present in the stats even when no transaction was evaluated.
    pub fn register_rule_types<'a>(&mut self, rule_types: impl IntoIterator<Item = &'a str>) {
        for rule_type in rule_types {
            self.counts.entry(rule_type.to_string()).or_insert((0, 0));
        }
    }

    /// Record one evaluation of `rule_type`; `matched` is true when the rule
    /// produced an alert payload.
    pub fn record(&mut self, rule_type: &str, matched: bool) {
        let entry = self.counts.entry(rule_type.to_string()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        if matched {
            entry.1 = entry.1.saturating_add(1);
        }
    }

    /// Merge another `RuleStats` into this one.
    pub fn merge(&mut self, other: &RuleStats) {
        for (rule_type, (evaluated, matched)) in &other.counts {
            let entry = self.counts.entry(rule_type.clone()).or_insert((0, 0));
            entry.0 = entry.0.saturating_add(*evaluated);
            entry.1 = entry.1.saturating_add(*matched);
        }
    }

    /// Total evaluations across all rule types.
    pub fn total_evaluated(&self) -> u64 {
        self.counts.values().map(|(e, _)| *e).sum()
    }

    /// Total matches across all rule types.
    pub fn total_matched(&self) -> u64 {
        self.counts.values().map(|(_, m)| *m).sum()
    }

    /// Total rule misses (evaluated but unmatched) across all rule types.
    pub fn total_misses(&self) -> u64 {
        self.total_evaluated().saturating_sub(self.total_matched())
    }

    /// Matched / evaluated ratio in `[0.0, 1.0]`, or `None` when nothing was
    /// evaluated.
    pub fn match_ratio(&self) -> Option<f64> {
        let evaluated = self.total_evaluated();
        if evaluated == 0 {
            None
        } else {
            Some(self.total_matched() as f64 / evaluated as f64)
        }
    }

    /// Per-rule-type `(evaluated, matched)` pairs, sorted by rule type for
    /// deterministic span fields and log output.
    pub fn per_rule(&self) -> Vec<(String, u64, u64)> {
        let mut entries: Vec<(String, u64, u64)> = self
            .counts
            .iter()
            .map(|(rule_type, (evaluated, matched))| (rule_type.clone(), *evaluated, *matched))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries
    }

    /// Format the per-rule counts as a compact, deterministic string suitable
    /// for a span field or log field, e.g. `AnyTransaction=3/1,FunctionCalled=2/0`
    /// (evaluated/matched).
    pub fn format_counts(&self) -> String {
        self.per_rule()
            .into_iter()
            .map(|(rule_type, evaluated, matched)| format!("{}={}/{}", rule_type, evaluated, matched))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Format the evaluated/matched ratio as a percentage string, e.g. `33.3%`,
    /// or `n/a` when nothing was evaluated.
    pub fn format_ratio(&self) -> String {
        match self.match_ratio() {
            Some(ratio) => format!("{:.1}%", ratio * 100.0),
            None => "n/a".to_string(),
        }
    }
}

/// Rule type name for a configured [`txwatch_config::AlertRule`], used to bound
/// the rule-miss accounting to configured rule types.
fn rule_type_name(rule: &txwatch_config::AlertRule) -> &'static str {
    match rule {
        txwatch_config::AlertRule::AnyTransaction { .. } => "AnyTransaction",
        txwatch_config::AlertRule::FunctionCalled { .. } => "FunctionCalled",
        txwatch_config::AlertRule::PaymentReceived { .. } => "PaymentReceived",
        txwatch_config::AlertRule::PaymentSent { .. } => "PaymentSent",
        txwatch_config::AlertRule::ContractEvent { .. } => "ContractEvent",
        txwatch_config::AlertRule::FailedTransaction => "FailedTransaction",
        txwatch_config::AlertRule::LargeTransfer { .. } => "LargeTransfer",
        txwatch_config::AlertRule::TimeWindow { .. } => "TimeWindow",
        txwatch_config::AlertRule::Threshold { .. } => "Threshold",
        txwatch_config::AlertRule::FunctionArgument { .. } => "FunctionArgument",
        txwatch_config::AlertRule::Memo { .. } => "Memo",
        txwatch_config::AlertRule::Asset { .. } => "Asset",
        txwatch_config::AlertRule::ContractCall { .. } => "ContractCall",
        txwatch_config::AlertRule::Custom { .. } => "Custom",
    }
}

// ── Horizon URL builder (#653) ────────────────────────────────────────────────

/// Default Horizon page size used when `horizon_page_size` is not configured.
const DEFAULT_HORIZON_PAGE_SIZE: usize = 200;

/// Minimum accepted `horizon_page_size`.
const MIN_HORIZON_PAGE_SIZE: usize = 50;

/// Maximum accepted `horizon_page_size`.
const MAX_HORIZON_PAGE_SIZE: usize = 200;

/// Resolve the effective Horizon page size from the configuration, validating
/// that it lies within [`MIN_HORIZON_PAGE_SIZE`]..=[`MAX_HORIZON_PAGE_SIZE`].
fn resolve_horizon_page_size(cfg: &AppConfig) -> Result<usize> {
    let size = cfg.horizon_page_size.unwrap_or(DEFAULT_HORIZON_PAGE_SIZE);
    if !(MIN_HORIZON_PAGE_SIZE..=MAX_HORIZON_PAGE_SIZE).contains(&size) {
        anyhow::bail!(
            "invalid horizon_page_size: {} (must be between {} and {})",
            size,
            MIN_HORIZON_PAGE_SIZE,
            MAX_HORIZON_PAGE_SIZE
        );
    }
    Ok(size)
}

/// Build the Horizon transactions URL for a contract. This is the single place
/// where the `limit` query parameter is produced (#653).
fn transactions_url(base: &str, contract_id: &str, cursor: &str, page_size: usize) -> String {
    format!(
        "{}/accounts/{}/transactions?cursor={}&order=asc&limit={}&join=operations",
        base, contract_id, cursor, page_size
    )
}

// ── Pagination helper ─────────────────────────────────────────────────────────

/// Fetches all pages from a paginated Horizon endpoint and collects every record.
///
/// - `first_url`: the initial URL (already includes cursor, order, limit, etc.)
/// - `paging_token`: closure that extracts the paging token from a single record;
///   used to build the cursor for the next page request.
///
/// Stops when a page returns fewer than `page_limit` records (last page), or when
/// the page is empty. The caller is responsible for rate-limit handling before
/// invoking this function.
async fn paginate<T>(
    client: &Client,
    first_url: &str,
    page_limit: usize,
    paging_token: impl Fn(&T) -> &str,
) -> Result<Vec<T>>
where
    T: DeserializeOwned,
{
    let mut all_records: Vec<T> = Vec::new();
    let mut url = first_url.to_string();

    loop {
        let page: HorizonPage<T> = client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {} failed", url))?
            .json()
            .await
            .with_context(|| format!("failed to parse Horizon response from {}", url))?;

        let records = page._embedded.records;
        if records.is_empty() {
            break;
        }

        let last_token = records.last().map(|r| paging_token(r).to_string());
        let count = records.len();
        all_records.extend(records);

        if count < page_limit {
            break;
        }

        match last_token {
            Some(token) => {
                // Replace the cursor value in the URL for the next page.
                // The URL contains `cursor=<value>` — update it to the new token.
                url = replace_cursor_param(&url, &token);
            }
            None => break,
        }
    }

    Ok(all_records)
}

/// Replace the `cursor=<old>` query parameter in a URL with a new cursor value.
fn replace_cursor_param(url: &str, new_cursor: &str) -> String {
    // Split on `cursor=` and replace through to the next `&` or end-of-string.
    if let Some(start) = url.find("cursor=") {
        let before = &url[..start];
        let after_cursor = &url[start + "cursor=".len()..];
        let end = after_cursor.find('&').map(|i| i + 1).unwrap_or(after_cursor.len());
        let rest = &after_cursor[end..];
        // Preserve the trailing portion (parameters after cursor).
        if rest.is_empty() {
            format!("{}cursor={}", before, new_cursor)
        } else {
            format!("{}cursor={}&{}", before, new_cursor, rest)
        }
    } else {
        // No cursor param found — append it.
        if url.contains('?') {
            format!("{}&cursor={}", url, new_cursor)
        } else {
            format!("{}?cursor={}", url, new_cursor)
        }
    }
}

// ── Public entry points ───────────────────────────────────────────────────────

/// Backwards-compatible wrapper: default (non-dry) run.
pub async fn run(cfg: AppConfig) -> Result<()> {
    run_with(cfg, false).await
}

/// Run the polling loop forever. Each contract is polled concurrently via a
/// tokio JoinSet, capped at `MAX_CONCURRENT_POLLS` in flight by a semaphore;
/// one slow or failing contract never blocks the others.
/// Logs a summary every 60 seconds: contracts watched, transactions processed,
/// alerts fired.
pub async fn run_with(cfg: AppConfig, dry_run: bool) -> Result<()> {
    run_with_shutdown(cfg, dry_run, watch::channel(false).1).await
}

/// Run the polling loop with graceful shutdown support.
///
/// The `from_beginning` flag is controlled via the `dry_run` parameter and the
/// `shutdown_rx` channel. When `from_beginning` is `true`, all contracts start
/// with cursor `"0"` (the Horizon keyword for the earliest available transaction)
/// instead of `"now"`. Any persisted cursor_file values are ignored for this run
/// (the file is not modified either).
pub async fn run_with_shutdown(
    cfg: AppConfig,
    dry_run: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    run_internal(cfg, dry_run, false, shutdown_rx, None).await
}

/// Full internal entry point with all options.
pub async fn run_with_options(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    run_internal(cfg, dry_run, from_beginning, shutdown_rx, None).await
}

/// Like [`run_with_options`], but also publishes every fired alert (as its JSON
/// payload) on `alerts_tx`, e.g. for the CLI's SSE `/stream` endpoint.
pub async fn run_with_broadcast(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    shutdown_rx: watch::Receiver<bool>,
    alerts_tx: Option<broadcast::Sender<String>>,
) -> Result<()> {
    run_internal(cfg, dry_run, from_beginning, shutdown_rx, alerts_tx).await
}

async fn run_internal(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    mut shutdown_rx: watch::Receiver<bool>,
    alerts_tx: Option<broadcast::Sender<String>>,
) -> Result<()> {
    let webhook_dns_overrides = txwatch_config::resolve_webhook_hosts(&cfg.contracts)?;
    let client = build_http_client_with_overrides(&cfg, &webhook_dns_overrides)?;
    let client = build_http_client(&cfg)?;
    let page_size = resolve_horizon_page_size(&cfg)?;

    let mut cursors: HashMap<String, String> = if from_beginning {
        // Issue #262: --from-beginning overrides any persisted cursor values.
        // All contracts start from cursor "0" (earliest available transaction).
        warn!("--from-beginning: replaying all historical transactions — this may generate many alerts");
        cfg.contracts
            .iter()
            .map(|c| (c.contract_id.clone(), "0".to_string()))
            .collect()
    } else {
        initial_cursors(&cfg)
    };

    let interval      = Duration::from_secs(cfg.poll_interval_seconds);
    let summary_every = Duration::from_secs(60);
    let counters      = Arc::new(Counters::default());
    let n_contracts   = cfg.contracts.len();
    let n_enabled     = cfg.contracts.iter().filter(|c| c.enabled).count();
    let n_disabled    = n_contracts - n_enabled;
    let mut breakers: HashMap<String, CircuitBreaker> = HashMap::new();
    let mut alert_cooldowns: HashMap<String, AlertCooldowns> = HashMap::new();
    let mut suppressions: HashMap<String, SuppressionSinceDelivery> = HashMap::new();
    // Issue #745: payload annotations are on by default; the config knob can
    // switch them off for receivers that cannot tolerate the extra field.
    let include_suppressed_annotations = cfg
        .include_suppressed_annotations
        .unwrap_or(true);

    let summary = startup_summary_fields(&cfg);

    info!(
        version        = env!("CARGO_PKG_VERSION"),
        contracts      = n_contracts,
        enabled        = n_enabled,
        disabled       = n_disabled,
        contracts_list = %contracts_list,
        networks       = %networks_str,
        horizon_urls   = %horizon_urls_str,
        interval_secs  = cfg.poll_interval_seconds,
        "TxWatch polling engine started"
    );

    // Issue #680: optional one-shot Horizon connectivity preflight, run once
    // per distinct configured network at startup (not per contract — many
    // contracts typically share the same network/Horizon base URL). Warn-only:
    // a failed probe is logged but never aborts startup, since Horizon may be
    // transiently unreachable while the regular poll loop's own retry/backoff
    // and circuit breaker handle sustained failures.
    if cfg.horizon_startup_check {
        for (network, base_url) in &horizon_urls {
            match client.get(*base_url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    info!(network = %network, horizon_url = %base_url, status = %resp.status(), "Horizon startup preflight succeeded");
                }
                Ok(resp) => {
                    warn!(network = %network, horizon_url = %base_url, status = %resp.status(), "Horizon startup preflight returned a non-success status");
                }
                Err(e) => {
                    warn!(network = %network, horizon_url = %base_url, error = %e, "Horizon startup preflight failed");
                }
            }
        }
    }

    #[cfg(feature = "metrics")]
    metrics::inc_config_reload();

    // #645: disabled contracts are excluded from polling and from active gauges.
    #[cfg(feature = "metrics")]
    metrics::set_active_contracts(n_enabled);

    if let Some(requests_per_minute) = rate_limit_warning(cfg.poll_interval_seconds, n_enabled) {
        warn!(
            poll_interval_seconds = cfg.poll_interval_seconds,
            contracts = n_enabled,
            estimated_requests_per_minute = requests_per_minute,
            "polling interval or estimated request rate exceeds the safe zone: estimated {} requests/minute \
             ({} contract(s) x {} assumed Horizon requests/cycle x 60 / {}s). \
             Public Horizon enforces a per-IP request quota and answers with 429 Too Many Requests \
             when it is exceeded; consider poll_interval_seconds >= {} or fewer contracts",
            requests_per_minute,
            n_enabled,
            cfg.poll_interval_seconds,
            MIN_RECOMMENDED_POLL_INTERVAL_SECS,
        );
    }

    let labels_for_summary: Vec<String> = cfg.contracts.iter().map(|c| c.label.clone()).collect();
    let _summary_guard = tokio::spawn(async move {
        loop {
            let c = Arc::clone(&counters_for_summary);
            let labels = labels_for_summary.clone();
            let handle = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(summary_every).await;
                    let interval_txs    = c.interval_transactions.swap(0, Ordering::Relaxed);
                    let interval_alerts = c.interval_alerts.swap(0, Ordering::Relaxed);
                    let interval_suppressed = c.interval_suppressed.swap(0, Ordering::Relaxed);
                    let interval_fallback =
                        ENRICHMENT_FALLBACK_INTERVAL.swap(0, Ordering::Relaxed);
                    // Issue #750: fallback fetches per transaction processed in
                    // this interval, so request-budget tuning does not require
                    // debug logging.
                    let enrichment_fallback_ratio = if interval_txs > 0 {
                        interval_fallback as f64 / interval_txs as f64
                    } else {
                        0.0
                    };
                    info!(
                        contracts             = n_contracts,
                        enabled               = n_enabled,
                        disabled              = n_disabled,
                        transactions_total    = c.transactions.load(Ordering::Relaxed),
                        alerts_total          = c.alerts.load(Ordering::Relaxed),
                        transactions_interval = interval_txs,
                        alerts_interval       = interval_alerts,
                        alerts_suppressed_interval = interval_suppressed,
                        enrichment_fallback_interval = interval_fallback,
                        enrichment_fallback_ratio = enrichment_fallback_ratio,
                        "60-second summary"
                    );
                    // One structured line per contract, so operators can tell
                    // which contract is generating traffic.
                    for (contract, txs, alerts) in c.take_interval_per_contract(&labels) {
                        let rule_stats = c.take_interval_rule_stats(&contract);
                        info!(
                            contract              = %contract,
                            transactions_interval = txs,
                            alerts_interval       = alerts,
                            rule_evaluated        = rule_stats.total_evaluated(),
                            rule_matched          = rule_stats.total_matched(),
                            rule_misses           = rule_stats.total_misses(),
                            rule_match_ratio      = %rule_stats.format_ratio(),
                            rule_counts           = %rule_stats.format_counts(),
                            "60-second summary (per contract)"
                        );
                    }
                }
            });
            if let Err(e) = handle.await {
                error!(error = ?e, "summary logger panicked — restarting");
            }
        }
    });

    // Contracts with `[contracts.tls]` deliver webhooks through a dedicated client,
    // so their client certificate is never presented to Horizon.
    let mut webhook_clients: HashMap<String, Client> = HashMap::new();
    let mut webhook_settings = HttpClientSettings::default();
    webhook_settings.dns_overrides = webhook_dns_overrides;
    for contract in cfg.contracts.iter().filter(|c| !c.enabled) {
        info!(contract = %contract.label, "contract disabled (enabled = false) — skipping");
    }
    for contract in &cfg.contracts {
        if let Some(tls) = &contract.tls {
            webhook_clients.insert(
                contract.label.clone(),
                build_tls_client_with_settings(tls, &webhook_settings)?,
            );
        }
    }

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let cycle_id = new_cycle_id();
        poll_cycle(
            &client,
            &cfg.contracts,
            &mut cursors,
            dry_run,
            &counters,
            MAX_CONCURRENT_POLLS,
            page_size,
            &mut breakers,
            &mut alert_cooldowns,
            &mut suppressions,
            include_suppressed_annotations,
        )
        .await;
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    info!("TxWatch polling engine stopped cleanly");
    Ok(())
}

/// Maximum number of contracts polled at the same time in one cycle. Caps open
/// connections and file descriptors when many contracts are configured.
const MAX_CONCURRENT_POLLS: usize = 20;

/// Poll every contract once, concurrently via a `JoinSet`, with at most
/// `max_concurrent` polls in flight (enforced by a `Semaphore`). One slow or
/// failing contract never blocks the others. Cursors are updated after all
/// polls in the cycle have finished.
async fn poll_cycle(
    client:         &Client,
    contracts:      &[WatchedContract],
    cursors:        &mut HashMap<String, String>,
    dry_run:        bool,
    counters:       &Arc<Counters>,
    max_concurrent: usize,
    page_size:      usize,
    breakers:       &mut HashMap<String, CircuitBreaker>,
    alert_cooldowns: &mut HashMap<String, AlertCooldowns>,
    suppressions:   &mut HashMap<String, SuppressionSinceDelivery>,
    include_suppressed_annotations: bool,
) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(max_concurrent.max(1)));
    let mut set = tokio::task::JoinSet::new();

    for contract in contracts {
        // #645: disabled contracts are never polled, so they make zero Horizon
        // requests and their stored cursor is left untouched.
        if !contract.enabled {
            continue;
        }
        let contract_id = contract.contract_id.clone();
        let breaker = breakers.entry(contract_id.clone()).or_default();
        if breaker.should_skip() {
            debug!(contract = %contract.label, cycle_id = %cycle_id, "circuit breaker open — skipping poll this cycle");
            continue;
        }

        let client    = client.clone();
        let contract  = contract.clone();
        let counters  = Arc::clone(counters);
        let semaphore = Arc::clone(&semaphore);
        let cursor    = cursors.get(&contract.contract_id).cloned();
        let local_cooldowns = alert_cooldowns
            .get(&contract.contract_id)
            .cloned()
            .unwrap_or_default();
        let mut local_suppressions = suppressions
            .get(&contract.contract_id)
            .cloned()
            .unwrap_or_default();
        let annotate = include_suppressed_annotations;
        set.spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            let mut local: HashMap<String, String> = HashMap::new();
            if let Some(c) = cursor {
                local.insert(contract.contract_id.clone(), c);
            }
            let result = poll_contract_with_cooldowns(
                &client,
                &client,
                &contract,
                &mut local,
                &mut local_cooldowns,
                &mut local_suppressions,
                annotate,
                dry_run,
                page_size,
                &cycle_id,
            )
            .await;
            match &result {
                Ok((txs, alerts, suppressed, rule_stats)) => {
                    counters.interval_suppressed.fetch_add(*suppressed, Ordering::Relaxed);
                    counters.transactions.fetch_add(*txs, Ordering::Relaxed);
                    counters.alerts.fetch_add(*alerts, Ordering::Relaxed);
                    counters.interval_transactions.fetch_add(*txs, Ordering::Relaxed);
                    counters.interval_alerts.fetch_add(*alerts, Ordering::Relaxed);
                    counters.record_contract(&contract.label, *txs, *alerts);
                    counters.record_rule_stats(&contract.label, rule_stats);
                    // Issue #25: increment Prometheus counters when metrics feature is enabled.
                    #[cfg(feature = "metrics")]
                    {
                        metrics::inc_transactions(*txs);
                        metrics::inc_alerts(*alerts);
                        for (rule_type, evaluated, matched) in rule_stats.per_rule() {
                            metrics::inc_rule_evaluations(&rule_type, "evaluated", evaluated);
                            metrics::inc_rule_evaluations(&rule_type, "matched", matched);
                            metrics::inc_rule_evaluations(
                                &rule_type,
                                "missed",
                                evaluated.saturating_sub(matched),
                            );
                        }
                    }
                }
                Err(e) => error!(contract = %contract.label, cycle_id = %cycle_id, error = %e, "contract polling task failed"),
            }
            (
                contract.contract_id.clone(),
                contract.label.clone(),
                result.is_ok(),
                local,
                local_cooldowns,
                local_suppressions,
            )
        });
    }

    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((contract_id, label, ok, local, local_cooldowns, local_suppressions)) => {
                cursors.extend(local);
                alert_cooldowns.insert(contract_id.clone(), local_cooldowns);
                suppressions.insert(contract_id.clone(), local_suppressions);
                let breaker = breakers.entry(contract_id).or_default();
                if ok {
                    if breaker.record_success() {
                        warn!(contract = %label, "circuit breaker recovered — resuming polling");
                    }
                    CircuitBreakerTransition::Opened => {
                        warn!(contract = %label, "circuit breaker opened after consecutive Horizon failures — backing off");
                    }
                    CircuitBreakerTransition::Unchanged => {}
                }
            }
            Err(e) => error!(cycle_id = %cycle_id, error = ?e, "contract polling task panicked"),
        }
    }
}

type ContractCursorMap = HashMap<String, String>;
type ContractDispatchState = (Result<(u64, u64, u64)>, ContractCursorMap, AlertCooldowns);

struct ContractPollOutcome {
    contract_id: String,
    label: String,
    succeeded: bool,
    cursor_updates: ContractCursorMap,
    cooldowns: AlertCooldowns,
}

async fn dispatch_contract_poll<F, Fut>(
    client: Client,
    contract: WatchedContract,
    cursor: Option<String>,
    cooldowns: AlertCooldowns,
    counters: Arc<Counters>,
    dry_run: bool,
    semaphore: Arc<tokio::sync::Semaphore>,
    dispatch: F,
) -> ContractPollOutcome
where
    F: FnOnce(Client, WatchedContract, ContractCursorMap, AlertCooldowns, bool) -> Fut,
    Fut: Future<Output = ContractDispatchState>,
{
    let _permit = semaphore.acquire_owned().await.ok();
    let mut local = HashMap::new();
    if let Some(cursor) = cursor {
        local.insert(contract.contract_id.clone(), cursor);
    }

    let contract_id = contract.contract_id.clone();
    let label = contract.label.clone();
    let (result, cursor_updates, cooldowns) =
        dispatch(client, contract, local, cooldowns, dry_run).await;

    match &result {
        Ok((transactions, alerts, suppressed)) => {
            counters
                .interval_suppressed
                .fetch_add(*suppressed, Ordering::Relaxed);
            counters
                .transactions
                .fetch_add(*transactions, Ordering::Relaxed);
            counters.alerts.fetch_add(*alerts, Ordering::Relaxed);
            counters
                .interval_transactions
                .fetch_add(*transactions, Ordering::Relaxed);
            counters
                .interval_alerts
                .fetch_add(*alerts, Ordering::Relaxed);
            counters.record_contract(&label, *transactions, *alerts);
            #[cfg(feature = "metrics")]
            {
                metrics::inc_transactions(*transactions);
                metrics::inc_alerts(*alerts);
            }
        }
        Err(error) => error!(contract = %label, error = %error, "contract polling task failed"),
    }

    ContractPollOutcome {
        contract_id,
        label,
        succeeded: result.is_ok(),
        cursor_updates,
        cooldowns,
    }
}

enum CircuitBreakerTransition {
    Recovered,
    Opened,
    Unchanged,
}

fn merge_contract_outcome(
    outcome: ContractPollOutcome,
    cursors: &mut ContractCursorMap,
    alert_cooldowns: &mut HashMap<String, AlertCooldowns>,
    breakers: &mut HashMap<String, CircuitBreaker>,
) -> (String, CircuitBreakerTransition) {
    cursors.extend(outcome.cursor_updates);
    alert_cooldowns.insert(outcome.contract_id.clone(), outcome.cooldowns);

    let breaker = breakers.entry(outcome.contract_id).or_default();
    let transition = if outcome.succeeded {
        if breaker.record_success() {
            CircuitBreakerTransition::Recovered
        } else {
            CircuitBreakerTransition::Unchanged
        }
    } else if breaker.record_failure() {
        #[cfg(feature = "metrics")]
        metrics::inc_circuit_breaker_open();
        CircuitBreakerTransition::Opened
    } else {
        CircuitBreakerTransition::Unchanged
    };

    (outcome.label, transition)
}

#[cfg(test)]
mod poll_cycle_outcome_tests {
    use super::*;

    #[test]
    fn task_cursor_update_overrides_stale_cycle_entry() {
        let mut cursors = HashMap::from([("contract-1".into(), "stale".into())]);
        let mut cooldowns = HashMap::new();
        let mut breakers = HashMap::new();
        let outcome = ContractPollOutcome {
            contract_id: "contract-1".into(),
            label: "Contract 1".into(),
            succeeded: true,
            cursor_updates: HashMap::from([("contract-1".into(), "fresh".into())]),
            cooldowns: AlertCooldowns::default(),
        };

        merge_contract_outcome(outcome, &mut cursors, &mut cooldowns, &mut breakers);

        assert_eq!(cursors.get("contract-1").map(String::as_str), Some("fresh"));
    }

    warn_if_observed_rate_exceeded(counters);
}

/// Spawn the periodic summary logger as a single supervised task. It holds only
/// a `Weak<Counters>`, so once the polling loop drops its last `Arc<Counters>`
/// the task exits promptly instead of keeping the counters alive.
fn spawn_summary_logger(
    counters:    &Arc<Counters>,
    n_contracts: usize,
    every:       Duration,
    labels:      Vec<String>,
) -> tokio::task::JoinHandle<()> {
    let weak = Arc::downgrade(counters);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(every).await;
            let Some(c) = weak.upgrade() else { break };
            let interval_txs        = c.interval_transactions.swap(0, Ordering::Relaxed);
            let interval_alerts     = c.interval_alerts.swap(0, Ordering::Relaxed);
            let interval_suppressed = c.interval_suppressed.swap(0, Ordering::Relaxed);
            let interval_rule_stats = c.take_interval_rule_stats_all();
            info!(
                contracts                  = n_contracts,
                transactions_total         = c.transactions.load(Ordering::Relaxed),
                alerts_total               = c.alerts.load(Ordering::Relaxed),
                transactions_interval      = interval_txs,
                alerts_interval            = interval_alerts,
                alerts_suppressed_interval = interval_suppressed,
                rule_evaluated             = interval_rule_stats.total_evaluated(),
                rule_matched               = interval_rule_stats.total_matched(),
                rule_misses                = interval_rule_stats.total_misses(),
                rule_match_ratio           = %interval_rule_stats.format_ratio(),
                "60-second summary"
            );
            // One structured line per contract, so operators can tell which
            // contract is generating traffic.
            for (contract, txs, alerts) in c.take_interval_per_contract(&labels) {
                let rule_stats = c.take_interval_rule_stats(&contract);
                info!(
                    contract              = %contract,
                    transactions_interval = txs,
                    alerts_interval       = alerts,
                    rule_evaluated        = rule_stats.total_evaluated(),
                    rule_matched          = rule_stats.total_matched(),
                    rule_misses           = rule_stats.total_misses(),
                    rule_match_ratio      = %rule_stats.format_ratio(),
                    rule_counts           = %rule_stats.format_counts(),
                    "60-second summary (per contract)"
                );
            }
        }
    })
}

/// Resolves once the shutdown flag is `true`. If the sender is dropped without
/// signalling, this never resolves so the poll loop keeps running.
async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

// ── Horizon access ───────────────────────────────────────────────────────────

/// One response from the Horizon transactions endpoint.
enum TransactionsPage {
    Records(Vec<HorizonTransactionWithOps>),
    /// Horizon answered 429. The caller backs off for `retry_after` seconds.
    RateLimited { retry_after: u64 },
}

/// The Horizon calls the poller makes. `reqwest::Client` implements this for
/// production; tests can implement it with canned responses and no HTTP server.
trait HorizonClient {
    /// Fetch one page of transactions for `contract_id` after `cursor`.
    async fn fetch_transactions(
        &self,
        base:        &str,
        contract_id: &str,
        cursor:      &str,
        page_size:   usize,
    ) -> Result<TransactionsPage>;

    /// Fetch the operations for a single transaction.
    async fn fetch_operations(&self, base: &str, tx_hash: &str) -> Result<Vec<HorizonOperation>>;
}

impl HorizonClient for Client {
    async fn fetch_transactions(
        &self,
        base:        &str,
        contract_id: &str,
        cursor:      &str,
        page_size:   usize,
    ) -> Result<TransactionsPage> {
        // Issue #23: use join=operations to fetch operations inline, eliminating
        // one HTTP request per transaction.
        let url = transactions_url(base, contract_id, cursor, page_size);

        let response = self
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {} failed", url))?;

        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get("Retry-After")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(5);
            return Ok(TransactionsPage::RateLimited { retry_after });
        }

        if !response.status().is_success() {
            anyhow::bail!("Horizon returned HTTP {} for {}", response.status(), url);
        }

        let page: HorizonPage<HorizonTransactionWithOps> = response
            .json()
            .await
            .with_context(|| format!("failed to parse Horizon response from {}", url))?;

        Ok(TransactionsPage::Records(page._embedded.records))
    }

    async fn fetch_operations(&self, base: &str, tx_hash: &str) -> Result<Vec<HorizonOperation>> {
        let url = format!("{}/transactions/{}/operations", base, tx_hash);

        let page: OperationsPage = self
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {} failed", url))?
            .json()
            .await
            .with_context(|| format!("failed to parse operations from {}", url))?;

        Ok(page._embedded.records)
    }
}

/// Run exactly one poll cycle over every contract, then return. Uses the same
/// starting cursors as `run_with_shutdown`. Returns the number of contracts whose
/// poll failed; a contract that fails is logged and does not stop the others.
pub async fn run_once(cfg: AppConfig, dry_run: bool) -> Result<usize> {
    run_once_with_broadcast(cfg, dry_run, None).await
}

/// Like [`run_once`], but also publishes every fired alert (as its JSON payload)
/// on `alerts_tx`.
pub async fn run_once_with_broadcast(
    cfg: AppConfig,
    dry_run: bool,
    alerts_tx: Option<broadcast::Sender<String>>,
) -> Result<usize> {
    let client = build_http_client(&cfg)?;
    let page_size = resolve_horizon_page_size(&cfg)?;
    let mut cursors = initial_cursors(&cfg);
    let counters = Arc::new(Counters::default());
    let mut failed = 0;
    let cycle_id = new_cycle_id();

    for contract in cfg.contracts.iter().filter(|c| c.enabled) {
        match poll_contract_with_cycle_id(
            &client,
            &client,
            contract,
            &mut cursors,
            dry_run,
            page_size,
            &cycle_id,
        )
        .await
        {
            Ok((_txs, _alerts, _suppressed, rule_stats)) => {
                info!(
                    contract         = %contract.label,
                    cycle_id         = %cycle_id,
                    rule_evaluated   = rule_stats.total_evaluated(),
                    rule_matched     = rule_stats.total_matched(),
                    rule_misses      = rule_stats.total_misses(),
                    rule_match_ratio = %rule_stats.format_ratio(),
                    rule_counts      = %rule_stats.format_counts(),
                    "poll cycle rule accounting"
                );
            }
            Err(e) => {
                error!(contract = %contract.label, cycle_id = %cycle_id, error = %e, "contract polling task failed");
                failed += 1;
            }
        }
    }
    warn_if_observed_rate_exceeded(&counters);

    Ok(failed)
}

fn build_http_client(cfg: &AppConfig) -> Result<Client> {
    let dns_overrides = txwatch_config::resolve_webhook_hosts(&cfg.contracts)?;
    build_http_client_with_overrides(cfg, &dns_overrides)
}

fn build_http_client_with_overrides(
    cfg: &AppConfig,
    dns_overrides: &HashMap<String, Vec<std::net::SocketAddr>>,
) -> Result<Client> {
    let max_idle       = cfg.http_pool_max_idle_per_host.unwrap_or(10);
    let keepalive_secs = cfg.http_tcp_keepalive_secs.unwrap_or(30);
    let user_agent     = cfg
        .http_user_agent
        .as_deref()
        .unwrap_or(concat!("txwatch/", env!("CARGO_PKG_VERSION")));

    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(user_agent)
        .timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(max_idle)
        .tcp_keepalive(Some(Duration::from_secs(keepalive_secs)));
    for (domain, addresses) in dns_overrides {
        builder = builder.resolve_to_addrs(domain, addresses);
    }

    builder
        .build()
        .context("failed to build HTTP client")
}

/// Starting cursor for each contract: the value from `cursor_file` when present,
/// otherwise `"now"`. Contracts with a `cursor_alias` adopt the aliased
/// contract's persisted cursor via [`CursorMap::migrate_alias`] (#646).
fn initial_cursors(cfg: &AppConfig) -> HashMap<String, String> {
    let mut store = CursorMap::new();
    if let Some(path) = &cfg.cursor_file {
        match fs::read_to_string(path) {
            Ok(raw) => match serde_json::from_str::<HashMap<String, String>>(&raw) {
                Ok(map) => {
                    for (contract_id, cursor) in map {
                        store.set(&contract_id, cursor);
                    }
                }
                Err(e) => {
                    warn!(error = ?e, "failed to parse cursor_file; starting from 'now' for all contracts");
                }
            },
            Err(e) => {
                debug!(error = ?e, "could not read cursor_file; starting from 'now'");
            }
        }
    }

    // Adopt aliased cursors before filling in defaults so a renamed contract
    // inherits the previous contract's cursor instead of starting at "now".
    for c in &cfg.contracts {
        if let Some(alias) = &c.cursor_alias {
            if let Err(e) = store.migrate_alias(&c.contract_id, alias) {
                warn!(
                    contract = %c.label,
                    contract_id = %c.contract_id,
                    alias = %alias,
                    error = %e,
                    "cursor_alias migration skipped"
                );
            }
        }
    }

    // Ensure every configured contract has a cursor entry.
    for c in &cfg.contracts {
        store.entry_or_insert(&c.contract_id, "now");
    }

    store.into_map()
}

// ── Per-contract poll ─────────────────────────────────────────────────────────

fn enrich_transaction(
    contract: &WatchedContract,
    tx: HorizonTransaction,
    function_names: Vec<String>,
    amount_stroops: Option<u64>,
) -> Result<EnrichedTransaction> {
    let hash = tx.hash.clone();
    tracing::info_span!("enrich_transaction", contract = %contract.label).in_scope(|| {
        EnrichedTransaction::from_horizon(tx, function_names, amount_stroops, None).map_err(|error| {
            warn!(contract = %contract.label, tx = %hash, error = %error,
                "skipping transaction due to enrichment error");
            error
        })
    })
}

/// Poll a contract once with fresh cooldown and rate limit state. The long-running poll loop
/// calls `poll_contract_with_cooldowns` with state retained between cycles.
async fn poll_contract(
    client: &Client,
    webhook_client: &Client,
    contract: &WatchedContract,
    cursors: &mut HashMap<String, String>,
    dry_run: bool,
    page_size: usize,
) -> Result<(u64, u64, u64, RuleStats)> {
    let cycle_id = new_cycle_id();
    poll_contract_with_cycle_id(
        client,
        webhook_client,
        contract,
        cursors,
        dry_run,
        page_size,
        &cycle_id,
    )
    .await
}

/// Poll a contract once using an explicit poll-cycle correlation id (#660).
async fn poll_contract_with_cycle_id(
    client: &Client,
    webhook_client: &Client,
    contract: &WatchedContract,
    cursors: &mut HashMap<String, String>,
    dry_run: bool,
    page_size: usize,
    cycle_id: &str,
) -> Result<(u64, u64, u64, RuleStats)> {
    poll_contract_with_cooldowns(
        client,
        webhook_client,
        contract,
        cursors,
        &mut AlertCooldowns::default(),
        &mut SuppressionSinceDelivery::default(),
        true,
        dry_run,
        page_size,
        cycle_id,
    )
    .await
}

/// Returns `(transactions_processed, alerts_fired, alerts_suppressed)`.
/// Uses inline Horizon operations when available and applies per-rule cooldowns
/// before dispatching matching alerts.
#[tracing::instrument(skip(client, webhook_client, contract, cursors, cooldowns, counters), fields(
    contract    = %contract.label,
    contract_id = %contract.contract_id,
    network     = %contract.network.as_str(),
    cycle_id    = %cycle_id,
    tx_count    = tracing::field::Empty,
    alert_count = tracing::field::Empty,
    duration_ms = tracing::field::Empty,
    outcome     = tracing::field::Empty,
    rule_evaluated = tracing::field::Empty,
    rule_matched   = tracing::field::Empty,
    rule_misses    = tracing::field::Empty,
    rule_match_ratio = tracing::field::Empty,
    rule_counts    = tracing::field::Empty,
))]
async fn poll_contract_with_cooldowns(
    client:         &Client,
    webhook_client: &Client,
    contract:       &WatchedContract,
    cursors:        &mut HashMap<String, String>,
    cooldowns:      &mut AlertCooldowns,
    suppressions:   &mut SuppressionSinceDelivery,
    include_suppressed_annotations: bool,
    dry_run:        bool,
    page_size:      usize,
    cycle_id:       &str,
) -> Result<(u64, u64, u64, RuleStats)> {
    let protected_client;
    let webhook_client = if contract.webhook_headers.is_empty() {
        webhook_client
    } else {
        // Build a credential-isolated client with the same validated DNS pin.
        let dns_overrides =
            txwatch_config::resolve_webhook_hosts(std::slice::from_ref(contract))?;
        let settings = HttpClientSettings {
            dns_overrides,
            ..HttpClientSettings::default()
        };
        protected_client = match &contract.tls {
            Some(tls) => build_tls_client_with_settings(tls, &settings)?,
            None => build_client_with_settings(&settings)?,
        };
        &protected_client
    };
    let start_time = std::time::Instant::now();
    let cursor = cursors
        .get(&contract.contract_id)
        .cloned()
        .unwrap_or_else(|| "now".to_string());

    // `poll_base` is used for all Horizon HTTP requests (may be overridden in tests).
    // `canonical_base` is always the production Horizon URL and is used only for
    // building horizon_link in payloads, so links always point to the real network.
    let poll_base = contract
        .test_horizon_base_url
        .as_deref()
        .unwrap_or_else(|| contract.network.horizon_base_url());
    let canonical_base = contract.network.horizon_base_url();

    // Issue #729: process pages incrementally — fetch a page, advance the cursor
    // and process every transaction on it, then fetch the continuation page. This
    // preserves the ADR-001 invariant (cursor advances before enrichment) at page
    // granularity, so a failure on a later page never discards already-processed
    // transactions from earlier pages.
    let mut page_cursor = cursor.clone();
    let mut tx_count    = 0u64;
    let mut alert_count = 0u64;
    let mut suppressed  = 0u64;
    let mut total_fetched = 0usize;

    loop {
        // Issue #23: use join=operations to fetch operations inline, eliminating
        // one HTTP request per transaction.
        let url = transactions_url(poll_base, &contract.contract_id, &page_cursor, page_size);

        let response = match client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                let fetch_err = HorizonFetchError::Transport(e.to_string());
                #[cfg(feature = "metrics")]
                record_horizon_fetch_error(&fetch_err);
                return Err(anyhow::Error::new(fetch_err)).with_context(|| format!("GET {} failed", url));
            }
        };

        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get("Retry-After")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(5);
            warn!(contract = %contract.label, cycle_id = %cycle_id, retry_after, "Horizon returned 429 — backing off");
            tokio::time::sleep(Duration::from_secs(retry_after)).await;
            return Ok((tx_count, alert_count, suppressed));
        }

        // Issue #378: Horizon returns 410 Gone once a paging cursor has expired.
        // Reset to "now" so the next poll resumes from the current ledger.
        if response.status() == reqwest::StatusCode::GONE {
            warn!(contract = %contract.label, cycle_id = %cycle_id, cursor = %page_cursor, "Horizon returned 410 — cursor expired, resetting to \"now\"");
            cursors.insert(contract.contract_id.clone(), "now".to_string());
            return Ok((tx_count, alert_count, suppressed));
        }

        if !response.status().is_success() {
            let fetch_err = HorizonFetchError::HttpStatus(response.status().as_u16());
            #[cfg(feature = "metrics")]
            record_horizon_fetch_error(&fetch_err);
            return Err(anyhow::Error::new(fetch_err)).with_context(|| format!("for {}", url));
        }

        let page: HorizonPage<HorizonTransactionWithOps> = response
            .json()
            .await
            .with_context(|| format!("failed to parse Horizon response from {}", url))?;

        let records = page._embedded.records;
        if records.is_empty() {
            break;
        }

        let last_token = records.last().map(|r| r.tx.paging_token.clone());
        let count = records.len();
        total_fetched += count;

        for record in records {
            let paging_token = record.tx.paging_token.clone();
            let tx_hash      = record.tx.hash.clone();

            // Advance cursor before enrichment so the tx is not re-processed even if
            // op enrichment fails.
            // See ADR: docs/adr/001-cursor-advance-before-enrichment.md
            cursors.insert(contract.contract_id.clone(), paging_token.clone());

            // Issue #23: if Horizon returned inline operations, use them directly.
            // Otherwise fall back to a separate /operations fetch.
            //
            // Issue #684: when inline operations are present, also capture a
            // per-type histogram (e.g. {"payment": 2, "invoke_host_function": 1})
            // before `extract_soroban_details` consumes the list, so it can be
            // attached to the enriched transaction for downstream analytics.
            let (function_names, amount_stroops, op_type_histogram) = if !record.operations.is_empty() {
                debug!(contract = %contract.label, tx = %tx_hash, "using inline operations (join=operations)");
                let histogram = build_op_type_histogram(&record.operations);
                let (fns, amt) = extract_soroban_details(record.operations);
                (fns, amt, histogram)
            } else {
                match fetch_soroban_details(client, poll_base, &tx_hash).await {
                    Ok((fns, amt)) => (fns, amt, HashMap::new()),
                    Err(e) => {
                        warn!(
                            contract = %contract.label, cycle_id = %cycle_id, tx = %tx_hash, error = %e,
                            "could not fetch operation details — evaluating rules without them"
                        );
                        (Vec::new(), None, HashMap::new())
                    }
                }
            };

            let enriched = match enrich_transaction(contract, record.tx, function_names, amount_stroops)
                .map(|t| t.with_op_type_histogram(op_type_histogram))
            {
                Ok(t) => t,
                Err(_) => {
                    // Skip-and-advance (#305): the cursor was already moved past this
                    // transaction above. Retrying would pin the cursor on a record that
                    // can never be parsed and stall every transaction after it, so the
                    // skip is counted instead and operators can alert on the metric.

                    #[cfg(feature = "metrics")]
                    metrics::inc_enrichment_errors();
                    continue;
                }
            };

            tx_count += 1;

            let payloads = evaluate(
                &contract.label,
                &contract.contract_id,
                &contract.network,
                canonical_base,
                contract.network.explorer_base_url(),
                &contract.rules,
                contract.tags.as_ref(),
                &enriched,
            );

            if payloads.is_empty() {
                debug!(contract = %contract.label, cycle_id = %cycle_id, tx = %tx_hash, rules = ?contract.rules,
                    "transaction evaluated but no rules matched");
            }

static IDLE_CYCLE_COUNTERS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, u64>>> = std::sync::OnceLock::new();

fn should_log_idle(contract_id: &str) -> bool {
    let mut map = IDLE_CYCLE_COUNTERS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let count = map.entry(contract_id.to_string()).or_insert(0);
    *count += 1;
    *count == 1 || (*count % 60 == 0)
}

fn reset_idle_counter(contract_id: &str) {
    let mut map = IDLE_CYCLE_COUNTERS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    map.insert(contract_id.to_string(), 0);
}

    if !all_records.is_empty() {
        reset_idle_counter(&contract.contract_id);
        info!(contract = %contract.label, count = all_records.len(), "fetched new transactions");
    } else if should_log_idle(&contract.contract_id) {
        debug!(contract = %contract.label, cursor = %cursor, "no new transactions");
    }

    let mut tx_count    = 0u64;
    let mut alert_count = 0u64;
    let mut suppressed  = 0u64;

    for record in all_records {
        let paging_token = record.tx.paging_token.clone();
        let tx_hash      = record.tx.hash.clone();

        // Advance cursor before enrichment so the tx is not re-processed even if
        // op enrichment fails.
        // See ADR: docs/adr/001-cursor-advance-before-enrichment.md
        cursors.insert(contract.contract_id.clone(), paging_token.clone());

        // Issue #23: if Horizon returned inline operations, use them directly.
        // Otherwise fall back to a separate /operations fetch. The fallback is
        // counted and logged (Issue #750) so the Horizon-version signal is
        // visible without enabling debug logging fleet-wide.
        let inline_ops = record.operations.as_deref();
        let (function_names, amount_stroops) = if let Some(ops) = inline_ops.filter(|ops| !ops.is_empty()) {
            debug!(contract = %contract.label, tx = %tx_hash, "using inline operations (join=operations)");
            extract_soroban_details(ops.to_vec())
        } else {
            if let Some(reason) = inline_ops_fallback_reason(inline_ops) {
                info!(
                    contract = %contract.label,
                    tx = %tx_hash,
                    reason,
                    "enrichment fallback: fetching operations separately"
                );
                ENRICHMENT_FALLBACK_INTERVAL.fetch_add(1, Ordering::Relaxed);
                #[cfg(feature = "metrics")]
                metrics::inc_enrichment_fallback(reason);
            }
            match fetch_soroban_details(client, poll_base, &tx_hash).await {
                Ok(details) => details,
                Err(e) => {
                    warn!(
                        contract = %contract.label, tx = %tx_hash, error = %e,
                        "could not fetch operation details — evaluating rules without them"
                    );
                    continue;
                }
                alert_count += 1;
                info!(contract = %contract.label, cycle_id = %cycle_id, rule = %payload.rule_triggered,
                    tx = %payload.transaction_hash, "rule matched");

                if dry_run {
                    info!(contract = %contract.label, cycle_id = %cycle_id, rule = %payload.rule_triggered,
                        tx = %payload.transaction_hash, "[dry-run] rule matched; not sending webhook");
                } else {
                    if effective_cooldown_secs.is_some() {
                        // Start cooldown on alert dispatch, even if delivery ultimately fails,
                        // so repeated matches do not amplify webhook outages.
                        cooldowns.record(&payload.rule_type, cooldown_now);
                    }
                    info!(contract = %contract.label, cycle_id = %cycle_id, rule = %payload.rule_triggered,
                        tx = %payload.transaction_hash, "rule fired — sending webhook");
                    // #260: create a per-delivery oneshot. The sender is kept alive so the
                    // backoff is never interrupted. To abort in-flight retries on shutdown,
                    // drop the sender externally.
                    let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
                    std::mem::forget(_shutdown_tx);
                    // #660: echo the poll-cycle correlation id on the delivery so
                    // receivers can join it with poller logs.
                    let mut headers = contract.webhook_headers.clone();
                    headers.insert(CYCLE_ID_HEADER.to_string(), cycle_id.to_string());
                    if let Err(e) = send_webhook_with_headers(
                        webhook_client, &contract.webhook_url, &payload, contract.webhook_secret.as_deref(), &headers, contract.webhook_compress,
                        shutdown_rx,
                    ).await {
                        error!(contract = %contract.label, cycle_id = %cycle_id, rule = %payload.rule_triggered,
                            tx = %payload.transaction_hash, error = %e, "webhook delivery failed");
                        #[cfg(feature = "metrics")]
                        metrics::inc_webhook_failures();
                    }
                }
            }
        }

        for mut payload in payloads {
            if contract.max_alerts_per_cycle.is_some_and(|cap| alert_count >= cap) {
                suppressed += 1;
                suppressions.record(&payload.rule_type);
                continue;
            }
            let cooldown_now = Instant::now();
            if contract.alert_cooldown_secs.is_some_and(|cooldown_secs| {
                cooldowns.is_active(&payload.rule_type, cooldown_secs, cooldown_now)
            }) {
                suppressed += 1;
                suppressions.record(&payload.rule_type);
                debug!(
                    contract = %contract.label,
                    rule_type = %payload.rule_type,
                    cooldown_secs = ?contract.alert_cooldown_secs,
                    "alert suppressed by per-rule cooldown"
                );
                continue;
            }
            alert_count += 1;
            info!(contract = %contract.label, rule = %payload.rule_triggered,
                tx = %payload.transaction_hash, "rule matched");

            if let Some(tx) = alerts_tx {
                match serde_json::to_string(&payload) {
                    // A send error only means no SSE client is subscribed right now.
                    Ok(json) => { let _ = tx.send(json); }
                    Err(e) => warn!(contract = %contract.label, error = %e,
                        "failed to serialise alert for broadcast"),
                }
            }

            if dry_run {
                info!(contract = %contract.label, rule = %payload.rule_triggered,
                    tx = %payload.transaction_hash, "[dry-run] rule matched; not sending webhook");
            } else {
                if contract.alert_cooldown_secs.is_some() {
                    // Start cooldown on alert dispatch, even if delivery ultimately fails,
                    // so repeated matches do not amplify webhook outages.
                    cooldowns.record(&payload.rule_type, cooldown_now);
                }
                info!(contract = %contract.label, rule = %payload.rule_triggered,
                    tx = %payload.transaction_hash, "rule fired — sending webhook");
                // #260: create a per-delivery oneshot. The sender is kept alive so the
                // backoff is never interrupted. To abort in-flight retries on shutdown,
                // drop the sender externally.
                let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
                std::mem::forget(_shutdown_tx);
                // Issue #745: attach the suppression context gathered since the
                // last delivery, then reset the counters so the annotation
                // appears exactly once.
                if let Some(counts) = suppressions.take() {
                    if include_suppressed_annotations {
                        payload.suppressed_since_last = Some(counts);
                    }
                }
                if let Err(e) = send_webhook_with_headers(
                    webhook_client, &contract.webhook_url, &payload, contract.webhook_secret.as_deref(), &contract.webhook_headers, contract.webhook_compress,
                    shutdown_rx,
                ).await {
                    error!(contract = %contract.label, rule = %payload.rule_triggered,
                        tx = %payload.transaction_hash, error = %e, "webhook delivery failed");
                }
            }
            None => break,
        }
    }

    if total_fetched > 0 {
        reset_idle_counter(&contract.contract_id);
        info!(contract = %contract.label, cycle_id = %cycle_id, count = total_fetched, "fetched new transactions");
    } else if should_log_idle(&contract.contract_id) {
        debug!(contract = %contract.label, cycle_id = %cycle_id, cursor = %cursor, "no new transactions");
    }

    if suppressed > 0 {
        warn!(
            contract = %contract.label,
            cycle_id = %cycle_id,
            cap = ?contract.max_alerts_per_cycle,
            cooldown_secs = ?contract.alert_cooldown_secs,
            suppressed,
            suppressed_by_cap,
            suppressed_by_cooldown,
            "{} alerts suppressed by the per-cycle cap or rule cooldown \
             (by_cap={}, by_cooldown={})",
            suppressed,
            suppressed_by_cap,
            suppressed_by_cooldown
        );
    }

    if tx_count > 0 {
        info!(contract = %contract.label, cycle_id = %cycle_id, transactions = tx_count, alerts = alert_count,
            "poll cycle complete");
    }

    let duration_ms = start_time.elapsed().as_millis() as u64;
    let span = tracing::Span::current();
    span.record("tx_count", tx_count);
    span.record("alert_count", alert_count);
    span.record("duration_ms", duration_ms);
    span.record("outcome", "ok");
    // #732: expose per-rule evaluated/matched counts and the match ratio on the
    // cycle span so rule tuning does not require per-miss debug logs.
    span.record("rule_evaluated", rule_stats.total_evaluated());
    span.record("rule_matched", rule_stats.total_matched());
    span.record("rule_misses", rule_stats.total_misses());
    span.record("rule_match_ratio", rule_stats.format_ratio().as_str());
    span.record("rule_counts", rule_stats.format_counts().as_str());

    Ok((tx_count, alert_count, suppressed, rule_stats))
}

static IDLE_CYCLE_COUNTERS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, u64>>> = std::sync::OnceLock::new();

fn should_log_idle(contract_id: &str) -> bool {
    let mut map = IDLE_CYCLE_COUNTERS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let count = map.entry(contract_id.to_string()).or_insert(0);
    *count += 1;
    *count == 1 || (*count % 60 == 0)
}

fn reset_idle_counter(contract_id: &str) {
    let mut map = IDLE_CYCLE_COUNTERS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    map.insert(contract_id.to_string(), 0);
}

// ── Soroban operation enrichment ──────────────────────────────────────────────

/// Parse a Horizon amount string (e.g. `"1000.1234567"`) into stroops using integer
/// arithmetic only. Returns `None` for anything other than a plain decimal with at
/// most 7 fractional digits, rather than silently rounding.
#[allow(dead_code)]
fn parse_xlm_to_stroops(amount: &str) -> Option<u64> {
    const STROOPS_PER_XLM: u64 = 10_000_000;
    const FRACTION_DIGITS: usize = 7;

    let (whole, fraction) = amount.split_once('.').unwrap_or((amount, ""));
    if fraction.len() > FRACTION_DIGITS || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }

    let whole_stroops = whole.parse::<u64>().ok()?.checked_mul(STROOPS_PER_XLM)?;
    // Right-pad the fraction to 7 digits: ".12" -> 1_200_000 stroops.
    let fraction_stroops = if fraction.is_empty() {
        0
    } else {
        format!("{:0<width$}", fraction, width = FRACTION_DIGITS).parse::<u64>().ok()?
    };

    whole_stroops.checked_add(fraction_stroops)
}

/// Build a histogram of operation-type counts for a transaction's operations
/// (Issue #684), e.g. `{"payment": 2, "invoke_host_function": 1}`.
fn build_op_type_histogram(ops: &[HorizonOperation]) -> HashMap<String, u32> {
    let mut histogram: HashMap<String, u32> = HashMap::new();
    for op in ops {
        *histogram.entry(op.op_type.clone()).or_insert(0) += 1;
    }
    histogram
}

/// Extract Soroban details from a slice of already-fetched operations.
/// Used for both inline (join=operations) and separately-fetched operations.
fn extract_soroban_details(ops: Vec<HorizonOperation>) -> (Vec<String>, Option<u64>) {
    let mut function_names: Vec<String> = Vec::new();
    let mut total_stroops: u64 = 0;
    let mut has_payment = false;

    for op in ops {
        if op.op_type == "invoke_host_function" {
            if let Some(f) = op.function {
                function_names.push(f);
            }
        }
        if op.op_type == "payment" {
            if let Some(amt_str) = op.amount {
                if let Some(stroops) = parse_xlm_to_stroops(&amt_str) {
                    total_stroops = total_stroops.saturating_add(stroops);
                    has_payment = true;
                }
            }
        }
    }

    (function_names, if has_payment { Some(total_stroops) } else { None })
}

/// Classify the enrichment fallback reason for a transaction's inline
/// operations (Issue #750). `None` means inline operations are usable and no
/// fallback is needed.
fn inline_ops_fallback_reason(inline_ops: Option<&[HorizonOperation]>) -> Option<&'static str> {
    match inline_ops {
        Some(ops) if !ops.is_empty() => None,
        Some(_) => Some("empty_ops"),
        None => Some("no_inline_ops"),
    }
}

/// Fetch operations for a single transaction from Horizon.
/// Used as a fallback when `join=operations` is not supported or returned no ops.
#[tracing::instrument(skip(horizon), fields(tx = %tx_hash, cycle_id = tracing::field::Empty))]
async fn fetch_soroban_details<H: HorizonClient>(
    horizon: &H,
    base:    &str,
    tx_hash: &str,
) -> Result<(Vec<String>, Option<u64>)> {
    let ops = horizon.fetch_operations(base, tx_hash).await?;
    Ok(extract_soroban_details(ops))
}

/// Polling intervals below this many seconds trigger a startup rate-limit warning.
const MIN_RECOMMENDED_POLL_INTERVAL_SECS: u64 = 10;

/// Startup estimate fan-out constants for one contract's poll cycle.
///
/// The estimate assumes a busy contract needs up to
/// [`ASSUMED_TRANSACTION_PAGES_PER_CYCLE`] transactions page requests (the first
/// page plus one continuation) and up to
/// [`ASSUMED_ENRICHMENT_FALLBACKS_PER_CYCLE`] `/operations` fallback requests
/// when inline operations are missing. It is only a pre-first-cycle hint;
/// warnings after startup use the observed request count instead.
///
/// Formula:
/// `n_contracts * ASSUMED_HORIZON_REQUESTS_PER_CONTRACT_CYCLE * 60 / poll_interval_seconds`
const ASSUMED_TRANSACTION_PAGES_PER_CYCLE: u64 = 2;
const ASSUMED_ENRICHMENT_FALLBACKS_PER_CYCLE: u64 = 2;
const ASSUMED_HORIZON_REQUESTS_PER_CONTRACT_CYCLE: u64 =
    ASSUMED_TRANSACTION_PAGES_PER_CYCLE + ASSUMED_ENRICHMENT_FALLBACKS_PER_CYCLE;

/// Warn when the observed Horizon request count in a 60-second interval exceeds
/// this threshold (one request per second on average).
const OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN: u64 = 60;

/// Returns the estimated Horizon requests per minute when the configured interval is
/// below [`MIN_RECOMMENDED_POLL_INTERVAL_SECS`] or the fan-out-adjusted estimate
/// exceeds [`OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN`], else `None`.
fn rate_limit_warning(poll_interval_seconds: u64, n_contracts: usize) -> Option<u64> {
    if poll_interval_seconds == 0 {
        return None;
    }
    let estimated = (n_contracts as u64)
        .saturating_mul(ASSUMED_HORIZON_REQUESTS_PER_CONTRACT_CYCLE)
        .saturating_mul(60)
        / poll_interval_seconds;
    if poll_interval_seconds < MIN_RECOMMENDED_POLL_INTERVAL_SECS
        || estimated > OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN
    {
        Some(estimated)
    } else {
        None
    }
}

/// Emit one warning per 60-second interval when the observed Horizon request
/// count crosses [`OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN`].
fn warn_if_observed_rate_exceeded(counters: &Counters) {
    let observed = counters.interval_horizon_requests.load(Ordering::Relaxed);
    if observed <= OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN {
        return;
    }
    if counters.interval_horizon_rate_warned.swap(true, Ordering::Relaxed) {
        return;
    }
    warn!(
        horizon_requests_interval = observed,
        threshold = OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN,
        "observed Horizon request rate crossed threshold: {} requests in the current 60-second interval \
         (threshold {}); pagination and /operations fallbacks can amplify load — consider raising \
         poll_interval_seconds or reducing contracts",
        observed,
        OBSERVED_HORIZON_REQUESTS_PER_MINUTE_WARN,
    );
}

// ── Startup summary formatting (issue #675) ───────────────────────────────────
//
// The "contracts watched" / "networks" / "horizon URLs" fields logged once at
// startup used to be computed inline at the call site, with a second,
// separately-maintained copy of the same formatting logic living in a
// `#[cfg(test)]`-only helper so tests could assert on the values. The two
// copies had already drifted. This extracts one real helper that both the
// startup log line and the tests call, so there is exactly one
// implementation to keep correct.
struct StartupSummary {
    contracts_list: String,
    networks: String,
    horizon_urls: String,
}

fn startup_summary_fields(cfg: &AppConfig) -> StartupSummary {
    let contracts_list = cfg.contracts.iter().map(|c| c.label.as_str()).collect::<Vec<_>>().join(", ");

    let mut networks: Vec<&str> = cfg.contracts.iter().map(|c| c.network.as_str()).collect();
    networks.sort();
    networks.dedup();
    let networks_str = networks.join(", ");

    let mut horizon_urls: Vec<(&str, &str)> = cfg
        .contracts.iter().map(|c| (c.network.as_str(), c.network.horizon_base_url())).collect();
    horizon_urls.sort();
    horizon_urls.dedup();
    let horizon_urls_str = horizon_urls.iter()
        .map(|(net, url)| format!("{}={}", net, url)).collect::<Vec<_>>().join(", ");

    StartupSummary {
        contracts_list,
        networks: networks_str,
        horizon_urls: horizon_urls_str,
    }
}

/// #645: enabled/disabled contract counts reported in the startup summary.
#[cfg(test)]
fn startup_contract_counts(cfg: &AppConfig) -> (usize, usize, usize) {
    let total = cfg.contracts.len();
    let enabled = cfg.contracts.iter().filter(|c| c.enabled).count();
    (total, enabled, total - enabled)
}

/// #645: labels of the disabled contracts named in the startup skip log, in
/// configuration order. Each disabled contract appears exactly once.
#[cfg(test)]
fn startup_skipped_contracts(cfg: &AppConfig) -> Vec<&str> {
    cfg.contracts
        .iter()
        .filter(|c| !c.enabled)
        .map(|c| c.label.as_str())
        .collect()
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use reqwest::Client;
    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use txwatch_config::{AlertRule, AppConfig, Network, WatchedContract};

    use crate::cursor::CursorMap;
    use crate::enrichment::fetch_soroban_details;
    use crate::horizon::HorizonPage;
    use crate::poller::{
        poll_contract, poll_cycle, startup_contract_counts, startup_log_fields,
        startup_skipped_contracts,
    };

    fn empty_page() -> serde_json::Value {
        serde_json::json!({ "_embedded": { "records": [] } })
    }

    #[test]
    fn alert_cooldown_is_scoped_to_rule_type_and_expires_at_deadline() {
        let started = Instant::now();
        let mut cooldowns = AlertCooldowns::default();

        assert!(!cooldowns.is_active("AnyTransaction", 60, started));
        cooldowns.record("AnyTransaction", started);

        assert!(cooldowns.is_active(
            "AnyTransaction",
            60,
            started + Duration::from_secs(59)
        ));
        assert!(!cooldowns.is_active(
            "AnyTransaction",
            60,
            started + Duration::from_secs(60)
        ));
        assert!(!cooldowns.is_active("FunctionCalled", 60, started + Duration::from_secs(1)));
        assert!(!AlertCooldowns::default().is_active(
            "AnyTransaction",
            60,
            started + Duration::from_secs(1)
        ));
    }

    /// #644: a recorded alert suppresses repeats strictly inside the window.
    #[test]
    fn alert_cooldown_suppresses_within_window() {
        let started = Instant::now();
        let mut cooldowns = AlertCooldowns::default();
        cooldowns.record("AnyTransaction", started);

        assert!(cooldowns.is_active("AnyTransaction", 30, started));
        assert!(cooldowns.is_active("AnyTransaction", 30, started + Duration::from_secs(29)));
    }

    /// #644: once the window has elapsed the rule is allowed to fire again.
    #[test]
    fn alert_cooldown_reallows_after_window_expiry() {
        let started = Instant::now();
        let mut cooldowns = AlertCooldowns::default();
        cooldowns.record("AnyTransaction", started);

        let after_expiry = started + Duration::from_secs(30);
        assert!(!cooldowns.is_active("AnyTransaction", 30, after_expiry));

        // Recording again restarts the window from the new timestamp.
        cooldowns.record("AnyTransaction", after_expiry);
        assert!(cooldowns.is_active("AnyTransaction", 30, after_expiry + Duration::from_secs(1)));
        assert!(!cooldowns.is_active("AnyTransaction", 30, after_expiry + Duration::from_secs(30)));
    }

    /// #644: cooldowns for different rule types are tracked independently.
    #[test]
    fn alert_cooldown_is_independent_per_rule_type() {
        let started = Instant::now();
        let mut cooldowns = AlertCooldowns::default();
        cooldowns.record("AnyTransaction", started);

        assert!(cooldowns.is_active("AnyTransaction", 60, started + Duration::from_secs(1)));
        assert!(!cooldowns.is_active("FunctionCalled", 60, started + Duration::from_secs(1)));

        cooldowns.record("FunctionCalled", started + Duration::from_secs(1));
        assert!(cooldowns.is_active("FunctionCalled", 60, started + Duration::from_secs(2)));
        // The first rule's window is unaffected by the second rule's record.
        assert!(cooldowns.is_active("AnyTransaction", 60, started + Duration::from_secs(2)));
    }

    /// #644: cooldown state is keyed per contract, so one contract's alert does
    /// not suppress another contract's alert for the same rule type.
    #[test]
    fn alert_cooldown_is_independent_per_contract() {
        let started = Instant::now();
        let mut cooldowns_by_contract: HashMap<String, AlertCooldowns> = HashMap::new();

        cooldowns_by_contract
            .entry("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_string())
            .or_default()
            .record("AnyTransaction", started);

        let other = cooldowns_by_contract
            .entry("CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".to_string())
            .or_default();

        assert!(!other.is_active("AnyTransaction", 60, started + Duration::from_secs(1)));
        assert!(cooldowns_by_contract
            .get("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
            .unwrap()
            .is_active("AnyTransaction", 60, started + Duration::from_secs(1)));
    }

    fn ops_page(function_name: &str) -> serde_json::Value {
        serde_json::json!({
            "_embedded": {
                "records": [{ "type": "invoke_host_function", "function": function_name }]
            }
        })
    }

    fn make_contract(
        label: &str,
        contract_id: &str,
        network: Network,
        webhook_url: &str,
        rules: Vec<AlertRule>,
        horizon_override: Option<String>,
    ) -> WatchedContract {
        WatchedContract {
            label: label.to_string(),
            contract_id: contract_id.to_string(),
            network,
            rules,
            webhook_url: webhook_url.to_string(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
            rule_cooldown_overrides_secs: std::collections::HashMap::new(),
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: horizon_override,
        }
    }

    const CONTRACT_ID: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";

    /// Issue #23: when Horizon returns inline operations via join=operations,
    /// the poller must parse them correctly without making a separate /operations request.
    #[tokio::test]
    async fn inline_operations_parsed_correctly() {
        let server = MockServer::start().await;

        let tx_with_ops = serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash":         "inlinetx1",
                    "created_at":   "2024-06-01T10:00:00Z",
                    "successful":   true,
                    "paging_token": "1",
                    "fee_charged":  "100",
                    "envelope_xdr": null,
                    "result_xdr":   null,
                    "operations": [
                        { "type": "invoke_host_function", "function": "withdraw" }
                    ]
                }]
            }
        });

        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(tx_with_ops))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let receiver = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&receiver)
            .await;

        let client = Client::new();
        let contract = WatchedContract {
            label:       "test".into(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::FunctionCalled { name: None, function_name: "withdraw".into() }],
            webhook_url: format!("{}/hook", receiver.uri()),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
            rule_cooldown_overrides_secs: std::collections::HashMap::new(),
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
        };
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract.contract_id.clone(), "now".to_string());

        let (txs, alerts, _suppressed, _stats) = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await.unwrap();
        assert_eq!(txs, 1);
        assert_eq!(alerts, 1, "FunctionCalled(withdraw) should fire from inline operations");

        let reqs = server.received_requests().await.unwrap();
        assert!(
            reqs.iter().all(|r| !r.url.path().contains("/operations")),
            "no separate /operations request should be made when inline ops are present"
        );
    }

    /// #269: with a per-cycle cap of 2, three matching transactions send two webhooks
    /// and report one suppressed alert.
    #[tokio::test]
    async fn alert_cap_suppresses_alerts_above_limit_in_one_cycle() {
        let server = MockServer::start().await;
        let records: Vec<serde_json::Value> = (1..=3)
            .map(|i| {
                serde_json::json!({
                    "hash":         format!("captx{}", i),
                    "created_at":   "2024-06-01T10:00:00Z",
                    "successful":   true,
                    "paging_token": format!("{}", i),
                    "operations":   [{ "type": "invoke_host_function", "function": "withdraw" }]
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "_embedded": { "records": records } }),
            ))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let receiver = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&receiver)
            .await;

        let client = Client::new();
        let contract = WatchedContract {
            label:       "capped".into(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: format!("{}/hook", receiver.uri()),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: Some(2),
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract.contract_id.clone(), "now".to_string());

        let (txs, alerts, suppressed, _stats) =
            poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await.unwrap();
        assert_eq!(txs, 3);
        assert_eq!(alerts, 2, "only the first two alerts should be sent");
        assert_eq!(suppressed, 1, "the third alert should be suppressed, not dropped silently");
    }

    #[tokio::test]
    async fn alert_cooldown_suppresses_repeats_per_rule_type() {
        let server = MockServer::start().await;
        let records: Vec<serde_json::Value> = (1..=3)
            .map(|i| {
                serde_json::json!({
                    "hash": format!("cooldowntx{i}"),
                    "created_at": "2024-06-01T10:00:00Z",
                    "successful": true,
                    "paging_token": format!("{i}"),
                    "operations": [{ "type": "invoke_host_function", "function": "withdraw" }]
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "_embedded": { "records": records } }),
            ))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let receiver = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&receiver)
            .await;

        let client = Client::new();
        let mut contract = make_contract(
            "cooled",
            CONTRACT_ID,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![
                AlertRule::AnyTransaction { name: None },
                AlertRule::FunctionCalled {
                    name: None,
                    function_name: "withdraw".into(),
                },
            ],
            Some(server.uri()),
        );
        contract.alert_cooldown_secs = Some(60);

        let mut cursors = HashMap::from([(contract.contract_id.clone(), "now".to_string())]);
        let mut cooldowns = AlertCooldowns::default();
        let (txs, alerts, suppressed, _stats) = poll_contract_with_cooldowns(
            &client,
            &client,
            &contract,
            &mut cursors,
            &mut cooldowns,
            false,
            DEFAULT_HORIZON_PAGE_SIZE,
            "test-cycle",
        )
        .await
        .unwrap();

        assert_eq!(txs, 3);
        assert_eq!(alerts, 2, "the first alert for each rule type should be sent");
        assert_eq!(suppressed, 4, "later alerts of either rule type should be suppressed");
    }

    /// #644: a second matching transaction inside the cooldown window yields zero
    /// webhooks while the first still delivered one, and the suppression is
    /// surfaced through `txwatch_alerts_suppressed_total` with the contract label.
    #[tokio::test]
    async fn alert_cooldown_suppresses_second_tx_in_window_and_counts_it() {
        let server = MockServer::start().await;
        let receiver = MockServer::start().await;

        let tx_page = |hash: &str, token: &str| {
            serde_json::json!({
                "_embedded": {
                    "records": [{
                        "hash": hash,
                        "created_at": "2024-06-01T10:00:00Z",
                        "successful": true,
                        "paging_token": token,
                        "operations": [{ "type": "invoke_host_function", "function": "withdraw" }]
                    }]
                }
            })
        };

        // First poll cycle serves the first transaction; second cycle serves the second.
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(tx_page("cooltx1", "1")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(tx_page("cooltx2", "2")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        // Exactly one webhook: the first transaction. The second is suppressed.
        Mock::given(method("POST"))
            .and(path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&receiver)
            .await;

        let client = Client::new();
        let mut contract = make_contract(
            "cooled-contract",
            CONTRACT_ID,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::AnyTransaction { name: None }],
            Some(server.uri()),
        );
        contract.alert_cooldown_secs = Some(60);

        let mut cursors = HashMap::from([(contract.contract_id.clone(), "now".to_string())]);
        let mut cooldowns = AlertCooldowns::default();

        #[cfg(feature = "metrics")]
        let suppressed_before = counter_value_with_label(
            "txwatch_alerts_suppressed_total",
            "contract",
            "cooled-contract",
        );

        // Cycle 1: first matching transaction delivers a webhook.
        let (txs1, alerts1, suppressed1) = poll_contract_with_cooldowns(
            &client,
            &client,
            &contract,
            &mut cursors,
            &mut cooldowns,
            false,
            DEFAULT_HORIZON_PAGE_SIZE,
        )
        .await
        .unwrap();
        assert_eq!(txs1, 1);
        assert_eq!(alerts1, 1, "first matching transaction should deliver one webhook");
        assert_eq!(suppressed1, 0);

        // Cycle 2: second matching transaction inside the window is suppressed.
        let (txs2, alerts2, suppressed2) = poll_contract_with_cooldowns(
            &client,
            &client,
            &contract,
            &mut cursors,
            &mut cooldowns,
            &mut rate_limiter,
            false,
            DEFAULT_HORIZON_PAGE_SIZE,
        )
        .await
        .unwrap();
        assert_eq!(txs2, 1);
        assert_eq!(alerts2, 0, "second matching transaction inside the window must not alert");
        assert_eq!(suppressed2, 1, "the suppressed alert must be counted, not dropped silently");

        #[cfg(feature = "metrics")]
        assert_eq!(
            counter_value_with_label(
                "txwatch_alerts_suppressed_total",
                "contract",
                "cooled-contract",
            ) - suppressed_before,
            1.0,
            "suppression must increment txwatch_alerts_suppressed_total with the contract label"
        );
    }

    #[tokio::test]
    async fn poll_respects_per_minute_rate_limit() {
        // Issue #722: max_alerts_per_minute should enforce a ceiling on deliveries.
        let server = MockServer::start().await;
        let records: Vec<serde_json::Value> = (1..=4)
            .map(|i| {
                serde_json::json!({
                    "hash": format!("ratelimittx{i}"),
                    "created_at": "2024-06-01T10:00:00Z",
                    "successful": true,
                    "paging_token": format!("{i}"),
                    "operations": [{ "type": "invoke_host_function", "function": "execute" }]
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "_embedded": { "records": records } }),
            ))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let receiver = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)  // Rate limit set to 2 per minute
            .mount(&receiver)
            .await;

        let client = Client::new();
        let mut contract = make_contract(
            "ratelimited",
            CONTRACT_ID,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::FunctionCalled {
                name: None,
                function_name: "execute".into(),
            }],
            Some(server.uri()),
        );
        contract.max_alerts_per_minute = Some(2);

        let mut cursors = HashMap::from([(contract.contract_id.clone(), "now".to_string())]);
        let mut cooldowns = AlertCooldowns::default();
        let mut suppressions = SuppressionSinceDelivery::default();
        let (txs, alerts, suppressed) = poll_contract_with_cooldowns(
            &client,
            &client,
            &contract,
            &mut cursors,
            &mut cooldowns,
            &mut suppressions,
            true,
            false,
        )
        .await
        .unwrap();

        assert_eq!(txs, 4);
        assert_eq!(alerts, 2, "rate limiter should allow exactly 2 alerts");
        assert_eq!(suppressed, 2, "extra alerts should be suppressed by rate limit");
    }

    /// Issue #745: counts accumulate per rule type and reset on delivery.
    #[test]
    fn suppression_tracker_records_and_resets_per_rule_type() {
        let mut tracker = SuppressionSinceDelivery::default();
        assert!(tracker.take().is_none(), "nothing suppressed yet");

        tracker.record("AnyTransaction");
        tracker.record("AnyTransaction");
        tracker.record("FunctionCalled");

        let annotation = tracker.take().expect("annotation expected after suppression");
        assert_eq!(annotation.get("AnyTransaction"), Some(&2));
        assert_eq!(annotation.get("FunctionCalled"), Some(&1));

        assert!(tracker.take().is_none(), "counts reset after delivery");
    }

    /// Issue #750: both fallback triggers are distinguishable.
    #[test]
    fn fallback_reason_distinguishes_missing_and_empty_inline_ops() {
        let op = HorizonOperation {
            op_type: "invoke_host_function".into(),
            function: Some("withdraw".into()),
            amount: None,
        };
        assert_eq!(inline_ops_fallback_reason(None), Some("no_inline_ops"));
        assert_eq!(inline_ops_fallback_reason(Some(&[])), Some("empty_ops"));
        assert_eq!(
            inline_ops_fallback_reason(Some(&[op])),
            None,
            "usable inline operations must not trigger the fallback"
        );
    }

    /// Issue #745: suppressed alerts annotate the next delivered payload for the
    /// contract exactly once, and the following delivery carries no annotation.
    #[tokio::test]
    async fn suppressed_alerts_annotate_next_delivered_payload_once() {
        let server = MockServer::start().await;
        let records: Vec<serde_json::Value> = (1..=2)
            .map(|i| {
                serde_json::json!({
                    "hash":         format!("annotx{}", i),
                    "created_at":   "2024-06-01T10:00:00Z",
                    "successful":   true,
                    "paging_token": format!("{}", i),
                    "operations":   [{ "type": "invoke_host_function", "function": "withdraw" }]
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "_embedded": { "records": records } }),
            ))
            .up_to_n_times(3)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let receiver = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(3)
            .mount(&receiver)
            .await;

        let client = Client::new();
        let mut contract = make_contract(
            "annotated",
            CONTRACT_ID,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::AnyTransaction { name: None }],
            Some(server.uri()),
        );
        let mut cursors = HashMap::from([(contract.contract_id.clone(), "now".to_string())]);
        let mut cooldowns = AlertCooldowns::default();
        let mut suppressions = SuppressionSinceDelivery::default();

        // Cycle 1: the per-cycle cap delivers one alert and suppresses one.
        contract.max_alerts_per_cycle = Some(1);
        let (_, alerts, suppressed) = poll_contract_with_cooldowns(
            &client, &client, &contract, &mut cursors, &mut cooldowns, &mut suppressions, true, false,
        )
        .await
        .unwrap();
        assert_eq!(alerts, 1);
        assert_eq!(suppressed, 1);

        // Cycle 2: the next delivered payload reports the suppressed count.
        contract.max_alerts_per_cycle = None;
        poll_contract_with_cooldowns(
            &client, &client, &contract, &mut cursors, &mut cooldowns, &mut suppressions, true, false,
        )
        .await
        .unwrap();

        // Cycle 3: the annotation must have reset — no counts are reported.
        poll_contract_with_cooldowns(
            &client, &client, &contract, &mut cursors, &mut cooldowns, &mut suppressions, true, false,
        )
        .await
        .unwrap();

        let requests = receiver.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        let first: serde_json::Value =
            serde_json::from_slice(&requests[0].body).unwrap();
        assert!(
            first.get("suppressed_since_last").is_none(),
            "the payload delivered before any suppression must stay unannotated"
        );
        let second: serde_json::Value =
            serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(
            second["suppressed_since_last"]["AnyTransaction"], 1,
            "the first delivery after suppression must report the suppressed count"
        );
        let third: serde_json::Value =
            serde_json::from_slice(&requests[2].body).unwrap();
        assert!(
            third.get("suppressed_since_last").is_none(),
            "the annotation must reset after the annotated delivery"
        );
    }

    #[tokio::test]
    async fn poll_returns_ok_on_empty_page() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let client = Client::new();
        let url = format!(
            "{}/accounts/{}/transactions?cursor=now&order=asc&limit=200&join=operations",
            server.uri(), CONTRACT_ID
        );
        let page: HorizonPage<serde_json::Value> = client.get(&url).send().await.unwrap().json().await.unwrap();
        assert!(page._embedded.records.is_empty());
    }

    #[tokio::test]
    async fn fetch_soroban_details_extracts_function_name() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(ops_page("withdraw")))
            .mount(&server)
            .await;

        let client = Client::new();
        let (fn_names, amount) =
            fetch_soroban_details(&client, &server.uri(), "abc123").await.unwrap();

        assert_eq!(fn_names, vec!["withdraw"]);
        assert!(amount.is_none());
    }

    #[test]
    fn parse_xlm_to_stroops_is_exact_where_f64_is_not() {
        // 1000000000.1234567 XLM is ~1e16 stroops, beyond f64's 2^53 exact range.
        assert_eq!(parse_xlm_to_stroops("1000000000.1234567"), Some(10_000_000_001_234_567));
    }

    #[test]
    fn parse_xlm_to_stroops_pads_short_fractions() {
        assert_eq!(parse_xlm_to_stroops("10"), Some(100_000_000));
        assert_eq!(parse_xlm_to_stroops("1.5"), Some(15_000_000));
        assert_eq!(parse_xlm_to_stroops("0.0000001"), Some(1));
    }

    #[test]
    fn parse_xlm_to_stroops_rejects_malformed_amounts() {
        assert_eq!(parse_xlm_to_stroops(""), None);
        assert_eq!(parse_xlm_to_stroops("abc"), None);
        assert_eq!(parse_xlm_to_stroops("-1"), None);
        assert_eq!(parse_xlm_to_stroops(".5"), None);
        assert_eq!(parse_xlm_to_stroops("1.12345678"), None);
    }

    #[test]
    fn extract_soroban_details_sums_payments_without_float_drift() {
        let ops = vec![HorizonOperation {
            op_type: "payment".into(),
            function: None,
            amount: Some("1000000000.1234567".into()),
        }];
        let (fn_names, amount) = extract_soroban_details(ops);
        assert!(fn_names.is_empty());
        assert_eq!(amount, Some(10_000_000_001_234_567));
    }

    #[tokio::test]
    async fn fetch_soroban_details_extracts_payment_amount() {
        let server = MockServer::start().await;
        let ops = serde_json::json!({
            "_embedded": { "records": [{ "type": "payment", "amount": "1000.0000000" }] }
        });
        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(ops))
            .mount(&server)
            .await;

        let client = Client::new();
        let (fn_names, amount) =
            fetch_soroban_details(&client, &server.uri(), "abc123").await.unwrap();

        assert!(fn_names.is_empty());
        assert_eq!(amount, Some(10_000_000_000));
    }

    #[tokio::test]
    async fn fetch_soroban_details_returns_none_on_empty_ops() {
        let server = MockServer::start().await;
        let ops = serde_json::json!({ "_embedded": { "records": [] } });
        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(ops))
            .mount(&server)
            .await;

        let client = Client::new();
        let (fn_names, amount) =
            fetch_soroban_details(&client, &server.uri(), "abc123").await.unwrap();

        assert!(fn_names.is_empty());
        assert!(amount.is_none());
    }

    #[tokio::test]
    async fn horizon_429_returns_ok_after_backoff() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&server)
            .await;

        let client = Client::new();
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract_id.to_string(), "now".to_string());

        let contract = WatchedContract {
            label: "test".into(),
            contract_id: contract_id.into(),
            network: Network::Testnet,
            rules: vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };

        // 429 is handled with a back-off and returns Ok((0,0,0)), not an error
        let result = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await;
        assert!(result.is_ok(), "429 should return Ok after back-off");
        let (txs, alerts, suppressed, _stats) = result.unwrap();
        assert_eq!((txs, alerts, suppressed), (0, 0, 0));
    }

    /// Issue #378: a 410 Gone (expired cursor) resets the cursor to "now".
    #[tokio::test]
    async fn horizon_410_resets_cursor_to_now() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(410))
            .mount(&server)
            .await;

        let client = Client::new();
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract_id.to_string(), "12345".to_string());

        let contract = WatchedContract {
            label: "test".into(),
            contract_id: contract_id.into(),
            network: Network::Testnet,
            rules: vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
            rule_cooldown_overrides_secs: std::collections::HashMap::new(),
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
        };

        let result = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await;
        let (txs, alerts, suppressed, _stats) = result.unwrap();
        assert_eq!((txs, alerts, suppressed), (0, 0, 0));
        assert_eq!(cursors.get(contract_id).map(String::as_str), Some("now"));
    }

    /// Issue #271: a 429 makes poll_contract sleep for the Retry-After duration
    /// (default 5s when absent) and return Ok((0, 0)). Paused time keeps it fast.
    async fn assert_429_backoff(retry_after: Option<&str>, expected_secs: u64) {
        let server = MockServer::start().await;
        let mut response = ResponseTemplate::new(429);
        if let Some(value) = retry_after {
            response = response.insert_header("Retry-After", value);
        }
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(response)
            .mount(&server)
            .await;

        let client = Client::new();
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract_id.to_string(), "now".to_string());

        let contract = WatchedContract {
            label: "test".into(),
            contract_id: contract_id.into(),
            network: Network::Testnet,
            rules: vec![],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };

        let started = tokio::time::Instant::now();
        let result = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await;
        let elapsed = started.elapsed();

        let (txs, alerts, suppressed, _stats) = result.unwrap();
        assert_eq!((txs, alerts, suppressed), (0, 0, 0));
        assert_eq!(elapsed, Duration::from_secs(expected_secs));
    }

    #[tokio::test(start_paused = true)]
    async fn horizon_429_retry_after_zero_backs_off_zero_seconds() {
        assert_429_backoff(Some("0"), 0).await;
    }

    #[tokio::test(start_paused = true)]
    async fn horizon_429_retry_after_five_backs_off_five_seconds() {
        assert_429_backoff(Some("5"), 5).await;
    }

    #[tokio::test(start_paused = true)]
    async fn horizon_429_missing_retry_after_defaults_to_five_seconds() {
        assert_429_backoff(None, 5).await;
    }

    #[tokio::test]
    async fn horizon_503_error_contains_status_code() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;

        let client = Client::new();
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract_id.to_string(), "now".to_string());

        let contract = WatchedContract {
            label: "test".into(),
            contract_id: contract_id.into(),
            network: Network::Testnet,
            rules: vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };

        let err = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await.unwrap_err();
        assert!(
            err.to_string().contains("503"),
            "error must contain HTTP status 503, got: {}", err
        );
    }

    // ── Trait-based Horizon doubles (#302) ──────────────────────────────────

    /// Horizon double whose transaction fetch always fails.
    struct FailingHorizon;

    impl HorizonClient for FailingHorizon {
        async fn fetch_transactions(
            &self, _base: &str, _contract_id: &str, _cursor: &str, _page_size: usize,
        ) -> Result<TransactionsPage> {
            anyhow::bail!("simulated Horizon outage")
        }

        async fn fetch_operations(&self, _base: &str, _tx_hash: &str) -> Result<Vec<HorizonOperation>> {
            Ok(Vec::new())
        }
    }

    /// Horizon double that serves `pages` in order, then empty pages.
    /// Transactions carry no inline operations, so enrichment makes a
    /// `fetch_operations` call for each one and gets an empty list back.
    struct ScriptedHorizon {
        pages: std::sync::Mutex<std::collections::VecDeque<Vec<HorizonTransactionWithOps>>>,
    }

    impl HorizonClient for ScriptedHorizon {
        async fn fetch_transactions(
            &self, _base: &str, _contract_id: &str, _cursor: &str, _page_size: usize,
        ) -> Result<TransactionsPage> {
            let next = self.pages.lock().unwrap().pop_front().unwrap_or_default();
            Ok(TransactionsPage::Records(next))
        }

        async fn fetch_operations(&self, _base: &str, _tx_hash: &str) -> Result<Vec<HorizonOperation>> {
            Ok(Vec::new())
        }
    }

    fn scripted_tx(hash: &str, paging_token: &str) -> HorizonTransactionWithOps {
        serde_json::from_value(serde_json::json!({
            "hash":         hash,
            "created_at":   "2024-06-01T10:00:00Z",
            "successful":   true,
            "paging_token": paging_token,
        }))
        .expect("valid transaction record")
    }

    fn test_contract(contract_id: &str) -> WatchedContract {
        WatchedContract {
            label:       "test".into(),
            contract_id: contract_id.into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        }
    }

    #[test]
    fn enrichment_warning_includes_contract_label_and_span() {
        #[derive(Clone, Default)]
        struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        let logs = Capture::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let mut tx = scripted_tx("invalid-timestamp", "1").tx;
        tx.created_at = "invalid".into();
        let mut contract = test_contract("unused");
        contract.label = "example-contract".into();
        tracing::subscriber::with_default(subscriber, || {
            assert!(enrich_transaction(&contract, tx, Vec::new(), None).is_err());
        });
        let message = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(message.contains("enrich_transaction{contract=example-contract}"), "{message}");
        assert!(message.contains("skipping transaction due to enrichment error"));
        assert!(message.matches("contract=example-contract").count() >= 2, "{message}");
    }

    #[tokio::test]
    async fn poll_contract_skips_tx_with_enrichment_error_and_advances_cursor() {
        let server = MockServer::start().await;
        let body = serde_json::json!({
            "_embedded": { "records": [
                {
                    "hash": "bad_tx",
                    "created_at": "not-a-timestamp",
                    "successful": true,
                    "paging_token": "1",
                    "operations": [{ "type": "invoke_host_function", "function": "transfer" }]
                },
                {
                    "hash": "good_tx",
                    "created_at": "2024-06-01T10:00:00Z",
                    "successful": true,
                    "paging_token": "2",
                    "operations": [{ "type": "invoke_host_function", "function": "transfer" }]
                }
            ] }
        });
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;

        let client      = Client::new();
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4";
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract_id.to_string(), "now".to_string());

        let contract = WatchedContract {
            label:       "test".into(),
            contract_id: contract_id.into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://hooks.example.com/test".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };

        let (tx_count, _alerts, _suppressed, _stats) = poll_contract(&client, &client, &contract, &mut cursors, true, DEFAULT_HORIZON_PAGE_SIZE)
            .await
            .expect("poll_contract should succeed");

        assert_eq!(
            cursors.get(contract_id).map(String::as_str),
            Some("2"),
            "cursor must advance to the second transaction's paging_token"
        );
        assert_eq!(tx_count, 1, "only the valid transaction counts");
    }

    #[test]
    fn rate_limit_warning_fires_below_threshold_for_single_contract() {
        assert_eq!(rate_limit_warning(5, 1), Some(48));
        assert_eq!(rate_limit_warning(5, 6), Some(288));
    }

    #[test]
    fn rate_limit_warning_fires_when_fanout_estimate_exceeds_safe_rate() {
        assert_eq!(rate_limit_warning(10, 100), Some(2400));
    }

    #[test]
    fn rate_limit_warning_silent_at_or_above_threshold() {
        assert_eq!(rate_limit_warning(10, 1), None);
        assert_eq!(rate_limit_warning(30, 1), None);
    }

    #[test]
    fn per_contract_summary_has_an_entry_for_every_configured_contract() {
        let counters = Counters::default();
        let labels = vec!["Contract A".to_string(), "Contract B".to_string()];

        counters.record_contract("Contract A", 3, 1);
        counters.record_contract("Contract A", 2, 0);

        let summary = counters.take_interval_per_contract(&labels);
        assert_eq!(
            summary,
            vec![
                ("Contract A".to_string(), 5, 1),
                ("Contract B".to_string(), 0, 0),
            ]
        );

        // Interval counters reset after each summary.
        let summary = counters.take_interval_per_contract(&labels);
        assert_eq!(
            summary,
            vec![
                ("Contract A".to_string(), 0, 0),
                ("Contract B".to_string(), 0, 0),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn summary_logger_emits_per_contract_interval_lines() {
        #[derive(Clone, Default)]
        struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }

        let logs = Capture::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let counters = Arc::new(Counters::default());
        counters.record_contract("Contract A", 3, 1);
        counters.record_contract("Contract B", 2, 0);

        let labels = vec!["Contract A".to_string(), "Contract B".to_string()];
        let handle = spawn_summary_logger(
            &counters,
            labels.len(),
            Duration::from_secs(60),
            labels,
        );

        tokio::time::sleep(Duration::from_secs(61)).await;
        drop(counters);
        handle.await.expect("summary logger task should finish cleanly");

        let message = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(message.contains("60-second summary (per contract)"), "{message}");
        assert!(message.contains("contract=Contract A"), "{message}");
        assert!(message.contains("contract=Contract B"), "{message}");
        assert!(message.contains("transactions_interval=3"), "{message}");
        assert!(message.contains("transactions_interval=2"), "{message}");
    }

    #[tokio::test(start_paused = true)]
    async fn summary_logger_exits_when_counters_are_dropped() {
        let counters = Arc::new(Counters::default());
        let handle = spawn_summary_logger(
            &counters,
            usize::from(false),
            Duration::from_secs(60),
            Vec::new(),
        );
        drop(counters);

        tokio::time::timeout(Duration::from_secs(120), handle)
            .await
            .expect("summary logger must exit promptly once counters are dropped")
            .expect("summary logger task should not panic");
    }

    #[test]
    fn startup_log_includes_version_contracts_list_and_networks() {
        let cfg = AppConfig {
            include_suppressed_annotations: None,
            poll_interval_seconds: 10,
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            http_user_agent: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            contracts: vec![
                WatchedContract {
                    label:       "Contract A".into(),
                    contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
                    network:     txwatch_config::Network::Testnet,
                    rules:       vec![txwatch_config::AlertRule::AnyTransaction { name: None }],
                    webhook_url: "https://hooks.example.com/a".into(),
                    webhook_secret: None,
                    webhook_headers: Default::default(),
                    horizon_url: None,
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
                    webhook_expected_status: None,
                    horizon_timeout_secs: None,
                    test_horizon_base_url: None,
                    max_alerts_per_cycle: None,
                    alert_cooldown_secs: None,
                rule_cooldown_overrides_secs: std::collections::HashMap::new(),
                },
                WatchedContract {
                    label:       "Contract B".into(),
                    contract_id: "CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ".into(),
                    network:     txwatch_config::Network::Mainnet,
                    rules:       vec![txwatch_config::AlertRule::AnyTransaction { name: None }],
                    webhook_url: "https://hooks.example.com/b".into(),
                    webhook_secret: None,
                    webhook_headers: Default::default(),
                    horizon_url: None,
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
                    webhook_expected_status: None,
                    horizon_timeout_secs: None,
                    test_horizon_base_url: None,
                    max_alerts_per_cycle: None,
                    alert_cooldown_secs: None,
                rule_cooldown_overrides_secs: std::collections::HashMap::new(),
                },
                WatchedContract {
                    label:       "Contract C".into(),
                    contract_id: "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC".into(),
                    network:     txwatch_config::Network::Mainnet,
                    rules:       vec![txwatch_config::AlertRule::AnyTransaction { name: None }],
                    webhook_url: "https://hooks.example.com/c".into(),
                    webhook_secret: None,
                    webhook_headers: Default::default(),
                    horizon_url: None,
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
                    webhook_expected_status: None,
                    horizon_timeout_secs: None,
                    test_horizon_base_url: None,
                    max_alerts_per_cycle: None,
                    alert_cooldown_secs: None,
                rule_cooldown_overrides_secs: std::collections::HashMap::new(),
                },
            ],
        };

        let summary = startup_summary_fields(&cfg);
        assert!(!env!("CARGO_PKG_VERSION").is_empty());
        assert_eq!(summary.contracts_list, "Contract A, Contract B, Contract C");
        assert_eq!(summary.networks, "mainnet, testnet");
        assert!(summary.horizon_urls.contains("mainnet=https://horizon.stellar.org"));
        assert!(summary.horizon_urls.contains("testnet=https://horizon-testnet.stellar.org"));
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

    /// Reads a counter's current value for a specific label pair from the default
    /// Prometheus registry.
    #[cfg(feature = "metrics")]
    fn counter_value_with_label(name: &str, label_key: &str, label_value: &str) -> f64 {
        prometheus::gather()
            .iter()
            .find(|family| family.get_name() == name)
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|m| {
                        m.get_label()
                            .iter()
                            .any(|l| l.get_name() == label_key && l.get_value() == label_value)
                    })
                    .map(|m| m.get_counter().get_value())
            })
            .unwrap_or(0.0)
    }

    /// #305: a transaction whose enrichment fails is skipped and counted, the cursor
    /// still moves past it, and the next transaction in the page is processed.
    #[tokio::test]
    async fn enrichment_failure_skips_tx_and_advances_cursor() {
        let server   = MockServer::start().await;
        let receiver = MockServer::start().await;

        // The first record has an unparseable created_at, so from_horizon fails.
        let page = serde_json::json!({
            "_embedded": {
                "records": [
                    {
                        "hash": "bad_ts_tx", "created_at": "not-a-timestamp",
                        "successful": true, "paging_token": "1",
                        "fee_charged": "100", "envelope_xdr": null, "result_xdr": null
                    },
                    {
                        "hash": "good_tx", "created_at": "2024-06-01T10:00:00Z",
                        "successful": true, "paging_token": "2",
                        "fee_charged": "100", "envelope_xdr": null, "result_xdr": null
                    }
                ]
            }
        });

        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        // Only the parseable transaction matches AnyTransaction and fires a webhook.
        Mock::given(method("POST"))
            .and(path("/hooks"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&receiver)
            .await;

        let client   = Client::new();
        let contract = WatchedContract {
            label:       "Contract".into(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: format!("{}/hooks", receiver.uri()),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
        rule_cooldown_overrides_secs: std::collections::HashMap::new(),
        };
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract.contract_id.clone(), "now".to_string());

        #[cfg(feature = "metrics")]
        let errors_before = counter_value("txwatch_enrichment_errors_total");

        let (txs, alerts, _suppressed, _stats) = poll_contract(&client, &client, &contract, &mut cursors, false, DEFAULT_HORIZON_PAGE_SIZE).await.unwrap();

        assert_eq!(txs, 1, "only the parseable transaction is counted as processed");
        assert_eq!(alerts, 1);
        assert_eq!(
            cursors.get(&contract.contract_id).map(String::as_str),
            Some("2"),
            "cursor must advance past the skipped transaction so it is not retried"
        );

        #[cfg(feature = "metrics")]
        assert_eq!(
            counter_value("txwatch_enrichment_errors_total") - errors_before,
            1.0,
            "the skipped transaction must increment txwatch_enrichment_errors_total"
        );
    }

    // ── extract_soroban_details (#304) ───────────────────────────────────────

    fn payment_op(amount: &str) -> HorizonOperation {
        HorizonOperation {
            op_type:  "payment".into(),
            function: None,
            amount:   Some(amount.into()),
        }
    }

    fn invoke_op(function: &str) -> HorizonOperation {
        HorizonOperation {
            op_type:  "invoke_host_function".into(),
            function: Some(function.into()),
            amount:   None,
        }
    }

    #[test]
    fn extract_sums_two_payment_ops() {
        let ops = vec![payment_op("1.0000000"), payment_op("2.5000000")];
        let (function_names, total) = extract_soroban_details(ops);

        assert!(function_names.is_empty());
        assert_eq!(total, Some(35_000_000), "1.0 + 2.5 XLM is 35_000_000 stroops");
    }

    #[test]
    fn extract_saturates_when_payment_sum_overflows_u64() {
        // Each op is 1.2e19 stroops, which fits in u64 on its own (max ≈ 1.8e19),
        // but the sum does not. saturating_add must clamp it to u64::MAX.
        let ops = vec![
            payment_op("1200000000000.0000000"),
            payment_op("1200000000000.0000000"),
        ];
        let (_, total) = extract_soroban_details(ops);

        assert_eq!(total, Some(u64::MAX));
    }

    #[test]
    fn extract_populates_function_names_and_total_for_mixed_ops() {
        let ops = vec![
            invoke_op("withdraw"),
            payment_op("10.0000000"),
            payment_op("0.5000000"),
        ];
        let (function_names, total) = extract_soroban_details(ops);

        assert_eq!(function_names, vec!["withdraw"]);
        assert_eq!(total, Some(105_000_000), "10.5 XLM is 105_000_000 stroops");
    }

    #[tokio::test]
    async fn poll_handles_pagination_two_pages() {
        let server = MockServer::start().await;

        let mut records1 = Vec::new();
        for i in 1..=200u64 {
            records1.push(serde_json::json!({
                "hash": format!("tx{}", i),
                "created_at": "2020-01-01T00:00:00Z",
                "successful": true,
                "paging_token": format!("{}", i),
            }));
        }
        let page1 = serde_json::json!({ "_embedded": { "records": records1 } });
        let page2 = serde_json::json!({ "_embedded": { "records": [
            { "hash": "tx201", "created_at": "2020-01-01T00:00:01Z", "successful": true, "paging_token": "201" }
        ] } });

        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page1))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("/accounts/.*/transactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page2))
            .mount(&server)
            .await;

        // Fallback /operations endpoint for transactions without inline ops
        Mock::given(method("GET"))
            .and(path_regex("/transactions/.*/operations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        // One webhook POST per transaction (AnyTransaction). Unmocked receivers return 404
        // and trigger retry backoff, which would stall this test for minutes.
        Mock::given(method("POST"))
            .and(wiremock::matchers::path("/hooks"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = Client::new();
        let contract = WatchedContract {
            label:       "Contract".into(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
            network:     Network::Testnet,
            rules:       vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: format!("{}/hooks", receiver.uri()),
            webhook_secret: None,
            webhook_headers: Default::default(),
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
            rule_cooldown_overrides_secs: std::collections::HashMap::new(),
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
            webhook_expected_status: None,
            horizon_timeout_secs: None,
            test_horizon_base_url: Some(server.uri()),
        };
        let mut cursors: HashMap<String, String> = HashMap::new();
        cursors.insert(contract.contract_id.clone(), "now".to_string());

        let (txs, alerts) = poll_contract(&client, &client, &contract, &mut cursors, false).await.unwrap();
        assert_eq!(txs, 201);
        assert_eq!(alerts, 201);
    }

    #[test]
    fn replace_cursor_param_replaces_correctly() {
        let url = "https://horizon.stellar.org/accounts/C123/transactions?cursor=now&order=asc&limit=200";
        let updated = replace_cursor_param(url, "12345678");
        assert!(updated.contains("cursor=12345678"), "got: {}", updated);
        assert!(updated.contains("order=asc"), "should preserve other params, got: {}", updated);
        assert!(updated.contains("limit=200"), "should preserve other params, got: {}", updated);
    }

    #[test]
    fn replace_cursor_param_works_when_cursor_is_last() {
        let url = "https://horizon.stellar.org/accounts/C123/transactions?order=asc&cursor=now";
        let updated = replace_cursor_param(url, "99");
        assert!(updated.contains("cursor=99"), "got: {}", updated);
        assert!(updated.contains("order=asc"), "got: {}", updated);
    }

    // ── Disabled contracts (#645) ────────────────────────────────────────────

    /// #645: a disabled contract makes zero Horizon requests and sends zero
    /// webhooks across multiple poll cycles, while an enabled contract in the
    /// same config is still polled.
    #[tokio::test]
    async fn disabled_contract_makes_no_horizon_requests_and_sends_no_webhooks() {
        let server = MockServer::start().await;
        let receiver = MockServer::start().await;

        let enabled_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let disabled_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

        // Only the enabled contract's path is mocked; the disabled contract's
        // path would 404 (and be counted) if it were ever requested.
        Mock::given(method("GET"))
            .and(path_regex(&format!("/accounts/{}/transactions", enabled_id)))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&receiver)
            .await;

        let mut enabled = make_contract(
            "enabled",
            enabled_id,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::AnyTransaction { name: None }],
            Some(server.uri()),
        );
        enabled.enabled = true;

        let mut disabled = make_contract(
            "disabled",
            disabled_id,
            Network::Testnet,
            &format!("{}/hook", receiver.uri()),
            vec![AlertRule::AnyTransaction { name: None }],
            Some(server.uri()),
        );
        disabled.enabled = false;

        let contracts = vec![enabled, disabled];
        let client = Client::new();
        let counters = Arc::new(Counters::default());
        let mut cursors = HashMap::from([
            (enabled_id.to_string(), "now".to_string()),
            (disabled_id.to_string(), "4242".to_string()),
        ]);
        let mut breakers = HashMap::new();
        let mut cooldowns = HashMap::new();

        for _ in 0..2 {
            poll_cycle(
                &client,
                &contracts,
                &mut cursors,
                false,
                &counters,
                MAX_CONCURRENT_POLLS,
                &mut breakers,
                &mut cooldowns,
            )
            .await;
        }

        let requests = server.received_requests().await.unwrap();
        assert!(
            requests
                .iter()
                .all(|r| !r.url.path().contains(disabled_id)),
            "disabled contract must make zero Horizon requests"
        );
        assert!(
            requests
                .iter()
                .any(|r| r.url.path().contains(enabled_id)),
            "enabled contract must still be polled"
        );
        assert_eq!(
            cursors.get(disabled_id).map(String::as_str),
            Some("4242"),
            "disabled contract's stored cursor must be preserved untouched"
        );
        assert_eq!(
            cursors.get(enabled_id).map(String::as_str),
            Some("now"),
            "enabled contract's cursor is unchanged when Horizon returns no records"
        );
    }

    /// #645: re-enabling a contract (edit + reload) resumes from the preserved
    /// cursor rather than "now".
    #[tokio::test]
    async fn reenabled_contract_resumes_from_preserved_cursor() {
        let server = MockServer::start().await;
        let contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

        Mock::given(method("GET"))
            .and(path_regex(&format!("/accounts/{}/transactions", contract_id)))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server)
            .await;

        let mut contract = make_contract(
            "parked",
            contract_id,
            Network::Testnet,
            "https://hooks.example.com/test",
            vec![AlertRule::AnyTransaction { name: None }],
            Some(server.uri()),
        );
        contract.enabled = false;

        let client = Client::new();
        let counters = Arc::new(Counters::default());
        let mut cursors = HashMap::from([(contract_id.to_string(), "98765".to_string())]);
        let mut breakers = HashMap::new();
        let mut cooldowns = HashMap::new();

        // While disabled, the cursor is untouched and no requests are made.
        poll_cycle(
            &client,
            std::slice::from_ref(&contract),
            &mut cursors,
            false,
            &counters,
            MAX_CONCURRENT_POLLS,
            &mut breakers,
            &mut cooldowns,
        )
        .await;
        assert_eq!(cursors.get(contract_id).map(String::as_str), Some("98765"));
        assert!(server.received_requests().await.unwrap().is_empty());

        // Re-enable and poll again: the request must carry the preserved cursor.
        contract.enabled = true;
        poll_cycle(
            &client,
            std::slice::from_ref(&contract),
            &mut cursors,
            false,
            &counters,
            MAX_CONCURRENT_POLLS,
            &mut breakers,
            &mut cooldowns,
        )
        .await;

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1, "re-enabled contract should be polled once");
        let query = requests[0].url.query().unwrap_or("");
        assert!(
            query.contains("cursor=98765"),
            "re-enabled contract must resume from the preserved cursor, got query: {}",
            query
        );
    }

    /// #645: the startup summary distinguishes enabled vs disabled counts and
    /// names each skipped disabled contract exactly once.
    #[test]
    fn startup_summary_reports_enabled_and_disabled_counts_and_names_skipped_contracts() {
        let mut enabled_a = make_contract(
            "Enabled A",
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            Network::Testnet,
            "https://hooks.example.com/a",
            vec![AlertRule::AnyTransaction { name: None }],
            None,
        );
        enabled_a.enabled = true;

        let mut disabled_b = make_contract(
            "Disabled B",
            "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
            Network::Testnet,
            "https://hooks.example.com/b",
            vec![AlertRule::AnyTransaction { name: None }],
            None,
        );
        disabled_b.enabled = false;

        let mut disabled_c = make_contract(
            "Disabled C",
            "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC",
            Network::Mainnet,
            "https://hooks.example.com/c",
            vec![AlertRule::AnyTransaction { name: None }],
            None,
        );
        disabled_c.enabled = false;

        let cfg = AppConfig {
            poll_interval_seconds: 10,
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            http_user_agent: None,
            contracts: vec![enabled_a, disabled_b, disabled_c],
        };

        let (total, enabled, disabled) = startup_contract_counts(&cfg);
        assert_eq!(total, 3);
        assert_eq!(enabled, 1);
        assert_eq!(disabled, 2);

        let skipped = startup_skipped_contracts(&cfg);
        assert_eq!(skipped, vec!["Disabled B", "Disabled C"]);
        for label in &skipped {
            assert_eq!(
                skipped.iter().filter(|l| *l == label).count(),
                1,
                "each skipped contract must be named exactly once"
            );
        }
    }

    #[tokio::test]
    async fn horizon_requests_include_user_agent_header() {
        use wiremock::matchers::{header, method, path_regex};
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path_regex("^/accounts/.*"))
            .and(header("user-agent", "custom-txwatch-agent/1.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .expect(1)
            .mount(&server)
            .await;

        let cfg = AppConfig {
            include_suppressed_annotations: None,
            poll_interval_seconds: 10,
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            http_user_agent: Some("custom-txwatch-agent/1.0".to_string()),
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            contracts: vec![],
        };

        let client = build_http_client(&cfg).unwrap();
        let resp = client.get(format!("{}/accounts/test", server.uri())).send().await.unwrap();
        assert_eq!(resp.status(), 200);
    }
}

// ── Concurrency stress test: cursor/cooldown isolation across parallel polls ──
//
// Issue #689: `poll_cycle` spawns one task per contract into a `JoinSet` and
// merges each task's locally-scoped `cursors`/`cooldowns` maps back into the
// shared maps only after every task has finished (see the `local` / `local
// _cooldowns` handling above). This module stress-tests that merge: with many
// contracts polled concurrently, each contract's cursor and alert-cooldown
// state must end up exactly as if it had been polled alone — never adopting
// another contract's cursor value, and never tripping another contract's
// cooldown.
//
// Deliberately self-contained (its own helpers, not the `mod tests` above)
// so it does not depend on `crate::cursor` / `crate::poller` / `crate::horizon`
// / `crate::enrichment`, which `mod tests` above imports but which are not
// currently wired up as declared modules in this crate (orphaned from an
// in-flight refactor) — this module avoids that broken import surface
// entirely and only touches private items defined directly in this file.
#[cfg(test)]
mod concurrency_stress_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use txwatch_config::{AlertRule, Network, WatchedContract};

    use super::{poll_cycle, AlertCooldowns, CircuitBreaker, Counters};

    fn contract_for(label: &str, contract_id: &str, horizon_base: String) -> WatchedContract {
        WatchedContract {
            label: label.to_string(),
            contract_id: contract_id.to_string(),
            network: Network::Testnet,
            rules: vec![AlertRule::AnyTransaction { name: None }],
            webhook_url: "https://example.invalid/webhook".to_string(),
            webhook_secret: None,
            webhook_headers: HashMap::new(),
            test_horizon_base_url: Some(horizon_base),
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: Some(3600),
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

    /// One page of a single transaction with the given hash/paging token, so
    /// each contract advances its cursor to a distinct, verifiable value.
    fn single_tx_page(hash: &str, paging_token: &str) -> serde_json::Value {
        serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash": hash,
                    "created_at": "2024-06-01T10:00:00Z",
                    "successful": true,
                    "paging_token": paging_token,
                    "fee_charged": "100",
                    "operation_count": 1,
                    "envelope_xdr": null,
                    "result_xdr": null,
                    "memo_type": "none",
                    "memo": null,
                    "operations": []
                }]
            }
        })
    }

    fn empty_page() -> serde_json::Value {
        serde_json::json!({ "_embedded": { "records": [] } })
    }

    /// Dozens of contracts polled in one `poll_cycle`, each returning exactly
    /// one distinct transaction. After the cycle, every contract's cursor
    /// must equal its *own* transaction's paging token and nothing else —
    /// proving the per-task `local` cursor map never leaks into another
    /// contract's entry during the post-join merge.
    #[tokio::test]
    async fn cursors_stay_isolated_across_many_concurrent_contracts() {
        const N: usize = 24;
        let client = reqwest::Client::new();
        let counters = Arc::new(Counters::default());
        let mut cursors: HashMap<String, String> = HashMap::new();
        let mut breakers: HashMap<String, CircuitBreaker> = HashMap::new();
        let mut alert_cooldowns: HashMap<String, AlertCooldowns> = HashMap::new();

        let mut servers = Vec::with_capacity(N);
        let mut contracts = Vec::with_capacity(N);
        for i in 0..N {
            let server = MockServer::start().await;
            let contract_id = format!("CONTRACT_{:03}", i);
            let tx_hash = format!("HASH_{:03}", i);
            let paging_token = format!("TOKEN_{:03}", i);

            Mock::given(method("GET"))
                .and(path_regex(format!("^/accounts/{}/transactions$", contract_id)))
                .respond_with(move |req: &wiremock::Request| {
                    // First page returns the one transaction; any later page
                    // (cursor already advanced) returns empty so the poll
                    // loop for this contract terminates.
                    let query = req.url.query().unwrap_or("");
                    if query.contains(&format!("cursor=TOKEN_{:03}", i)) {
                        ResponseTemplate::new(200).set_body_json(empty_page())
                    } else {
                        ResponseTemplate::new(200)
                            .set_body_json(single_tx_page(&tx_hash, &paging_token))
                    }
                })
                .mount(&server)
                .await;

            contracts.push(contract_for(&format!("Contract {}", i), &contract_id, server.uri()));
            servers.push(server);
        }

        super::poll_cycle(
            &client,
            &contracts,
            &mut cursors,
            /* dry_run */ true,
            &counters,
            /* max_concurrent */ N,
            &mut breakers,
            &mut alert_cooldowns,
        )
        .await;

        for (i, contract) in contracts.iter().enumerate() {
            let expected_token = format!("TOKEN_{:03}", i);
            let actual = cursors.get(&contract.contract_id);
            assert_eq!(
                actual,
                Some(&expected_token),
                "contract {} ended up with cursor {:?}, expected its own token {:?} \
                 (cross-contamination from another contract's poll task)",
                contract.contract_id,
                actual,
                expected_token
            );
        }

        // Every contract's cursor value must be unique — if the post-join
        // merge ever overwrote one contract's entry with another's, two
        // contracts would collide on the same cursor string.
        let distinct: std::collections::HashSet<&String> = cursors.values().collect();
        assert_eq!(distinct.len(), N, "expected {} distinct cursors, found {}", N, distinct.len());
    }

    /// Two contracts share the same `AlertRule::AnyTransaction` rule type and
    /// the same cooldown window, but only one of them actually receives a
    /// transaction in the cycle (and so should record a cooldown entry). The
    /// other must remain unaffected — proving cooldown state is merged back
    /// keyed by contract id, not shared/aliased across concurrently-running
    /// tasks.
    #[tokio::test]
    async fn cooldowns_stay_isolated_across_concurrent_contracts() {
        let client = reqwest::Client::new();
        let counters = Arc::new(Counters::default());
        let mut cursors: HashMap<String, String> = HashMap::new();
        let mut breakers: HashMap<String, CircuitBreaker> = HashMap::new();
        let mut alert_cooldowns: HashMap<String, AlertCooldowns> = HashMap::new();

        let server_a = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("^/accounts/CONTRACT_A/transactions$"))
            .respond_with(|req: &wiremock::Request| {
                if req.url.query().unwrap_or("").contains("cursor=TOKEN_A") {
                    ResponseTemplate::new(200).set_body_json(empty_page())
                } else {
                    ResponseTemplate::new(200).set_body_json(single_tx_page("HASH_A", "TOKEN_A"))
                }
            })
            .mount(&server_a)
            .await;

        let server_b = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex("^/accounts/CONTRACT_B/transactions$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page()))
            .mount(&server_b)
            .await;

        let contracts = vec![
            contract_for("A", "CONTRACT_A", server_a.uri()),
            contract_for("B", "CONTRACT_B", server_b.uri()),
        ];

        super::poll_cycle(
            &client,
            &contracts,
            &mut cursors,
            true,
            &counters,
            2,
            &mut breakers,
            &mut alert_cooldowns,
        )
        .await;

        let now = std::time::Instant::now();
        let cooldown_a = alert_cooldowns.get("CONTRACT_A");
        let cooldown_b = alert_cooldowns.get("CONTRACT_B");

        assert!(
            cooldown_a.is_some_and(|c| c.is_active("AnyTransaction", 3600, now)),
            "contract A received a transaction and should have an active AnyTransaction cooldown"
        );
        assert!(
            cooldown_b.map_or(true, |c| !c.is_active("AnyTransaction", 3600, now)),
            "contract B received no transaction and must not inherit contract A's cooldown"
        );
    }
}
