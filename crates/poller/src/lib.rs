//! txwatch-poller runs the Horizon polling loop, enriches transactions, evaluates rules,
//! and sends webhook alerts through `txwatch-notifier`.

use std::{
    collections::HashMap,
    sync::atomic::Ordering,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json;
use std::fs;
use tokio::sync::{oneshot, watch};
use tracing::{debug, error, info, warn};
use txwatch_config::{AppConfig, WatchedContract};
use txwatch_notifier::{build_tls_client, send_webhook_with_headers};
use txwatch_rules::{
    evaluate, extract_soroban_details, EnrichedTransaction, HorizonOperation, HorizonTransaction,
    PaymentLeg,
};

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

/// Per-contract cooldown timestamps, keyed by alert rule type.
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

// ── Cursor store ──────────────────────────────────────────────────────────────

mod cursor;
pub use cursor::{ContractState, CursorMap};

// ── Optional Prometheus metrics ───────────────────────────────────────────────

#[cfg(feature = "metrics")]
pub mod metrics;

#[cfg(feature = "metrics")]
pub use metrics::serve_metrics;

// ── Horizon response shapes ───────────────────────────────────────────────────

/// A Horizon transaction record that may include inline operations via `join=operations`.
/// The transaction fields come from `txwatch_rules::HorizonTransaction`; only `operations` is added here.
#[derive(Deserialize)]
struct HorizonTransactionWithOps {
    #[serde(flatten)]
    tx: HorizonTransaction,
    /// Inline operations embedded when `join=operations` is used.
    #[serde(default)]
    operations: Vec<HorizonOperation>,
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
        txwatch_config::AlertRule::AnyTransaction => "AnyTransaction",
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
    run_internal(cfg, dry_run, false, shutdown_rx).await
}

/// Full internal entry point with all options.
pub async fn run_with_options(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    run_internal(cfg, dry_run, from_beginning, shutdown_rx).await
}

async fn run_internal(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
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
    let mut breakers: HashMap<String, CircuitBreaker> = HashMap::new();
    let mut alert_cooldowns: HashMap<String, AlertCooldowns> = HashMap::new();

    let contracts_list = cfg.contracts.iter().map(|c| c.label.as_str()).collect::<Vec<_>>().join(", ");
    let mut networks: Vec<&str> = cfg.contracts.iter().map(|c| c.network.as_str()).collect();
    networks.sort(); networks.dedup();
    let networks_str = networks.join(", ");

    let mut horizon_urls: Vec<(&str, &str)> = cfg
        .contracts.iter().map(|c| (c.network.as_str(), c.network.horizon_base_url())).collect();
    horizon_urls.sort(); horizon_urls.dedup();
    let horizon_urls_str = horizon_urls.iter()
        .map(|(net, url)| format!("{}={}", net, url)).collect::<Vec<_>>().join(", ");

    info!(
        version        = env!("CARGO_PKG_VERSION"),
        contracts      = n_contracts,
        contracts_list = %contracts_list,
        networks       = %networks_str,
        horizon_urls   = %horizon_urls_str,
        interval_secs  = cfg.poll_interval_seconds,
        "TxWatch polling engine started"
    );

    #[cfg(feature = "metrics")]
    metrics::inc_config_reload();

    if let Some(requests_per_minute) = rate_limit_warning(cfg.poll_interval_seconds, cfg.contracts.len()) {
        warn!(
            poll_interval_seconds = cfg.poll_interval_seconds,
            contracts = cfg.contracts.len(),
            estimated_requests_per_minute = requests_per_minute,
            "polling interval is below {}s: estimated {} requests/minute ({} contract(s) x 60 / {}s). \
             Public Horizon enforces a per-IP request quota and answers with 429 Too Many Requests \
             when it is exceeded; consider poll_interval_seconds >= {}",
            MIN_RECOMMENDED_POLL_INTERVAL_SECS,
            requests_per_minute,
            cfg.contracts.len(),
            cfg.poll_interval_seconds,
            MIN_RECOMMENDED_POLL_INTERVAL_SECS,
        );
    }

    let counters_for_summary = Arc::clone(&counters);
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
                    info!(
                        contracts             = n_contracts,
                        transactions_total    = c.transactions.load(Ordering::Relaxed),
                        alerts_total          = c.alerts.load(Ordering::Relaxed),
                        transactions_interval = interval_txs,
                        alerts_interval       = interval_alerts,
                        alerts_suppressed_interval = interval_suppressed,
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
    for contract in cfg.contracts.iter().filter(|c| !c.enabled) {
        info!(contract = %contract.label, "contract disabled (enabled = false) — skipping");
    }
    for contract in &cfg.contracts {
        if let Some(tls) = &contract.tls {
            webhook_clients.insert(contract.label.clone(), build_tls_client(tls)?);
        }
    }

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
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
) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(max_concurrent.max(1)));
    let mut set = tokio::task::JoinSet::new();

    for contract in contracts {
        if !contract.enabled {
            continue;
        }
        let contract_id = contract.contract_id.clone();
        let breaker = breakers.entry(contract_id.clone()).or_default();
        if breaker.should_skip() {
            debug!(contract = %contract.label, "circuit breaker open — skipping poll this cycle");
            continue;
        }

        let client    = client.clone();
        let contract  = contract.clone();
        let counters  = Arc::clone(counters);
        let semaphore = Arc::clone(&semaphore);
        let cursor    = cursors.get(&contract.contract_id).cloned();
        let mut local_cooldowns = alert_cooldowns
            .get(&contract.contract_id)
            .cloned()
            .unwrap_or_default();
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
                dry_run,
                page_size,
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
                Err(e) => error!(error = %e, "contract polling task failed"),
            }
            (
                contract.contract_id.clone(),
                contract.label.clone(),
                result.is_ok(),
                local,
                local_cooldowns,
            )
        });
    }

    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((contract_id, label, ok, local, local_cooldowns)) => {
                cursors.extend(local);
                alert_cooldowns.insert(contract_id.clone(), local_cooldowns);
                let breaker = breakers.entry(contract_id).or_default();
                if ok {
                    if breaker.record_success() {
                        warn!(contract = %label, "circuit breaker recovered — resuming polling");
                    }
                } else if breaker.record_failure() {
                    warn!(contract = %label, "circuit breaker opened after consecutive Horizon failures — backing off");
                    #[cfg(feature = "metrics")]
                    metrics::inc_circuit_breaker_open();
                }
            }
            Err(e) => error!(error = ?e, "contract polling task panicked"),
        }
    }
}

/// Spawn the periodic summary logger. It holds only a `Weak<Counters>`, so once
/// the polling loop drops its last `Arc<Counters>` the task exits cleanly
/// instead of keeping the counters alive. A panic inside the logger is logged
/// and the logger is restarted.
fn spawn_summary_logger(
    counters:    &Arc<Counters>,
    n_contracts: usize,
    every:       Duration,
) -> tokio::task::JoinHandle<()> {
    let weak = Arc::downgrade(counters);
    tokio::spawn(async move {
        loop {
            let weak = weak.clone();
            let handle = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(every).await;
                    let Some(c) = weak.upgrade() else { break };
                    let interval_txs    = c.interval_transactions.swap(0, Ordering::Relaxed);
                    let interval_alerts = c.interval_alerts.swap(0, Ordering::Relaxed);
                    let interval_rule_stats = c.take_interval_rule_stats_all();
                    info!(
                        contracts             = n_contracts,
                        transactions_total    = c.transactions.load(Ordering::Relaxed),
                        alerts_total          = c.alerts.load(Ordering::Relaxed),
                        transactions_interval = interval_txs,
                        alerts_interval       = interval_alerts,
                        rule_evaluated        = interval_rule_stats.total_evaluated(),
                        rule_matched          = interval_rule_stats.total_matched(),
                        rule_misses           = interval_rule_stats.total_misses(),
                        rule_match_ratio      = %interval_rule_stats.format_ratio(),
                        "60-second summary"
                    );
                }
            });
            match handle.await {
                Ok(()) => break,
                Err(e) => error!(error = ?e, "summary logger panicked — restarting"),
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
    let client = build_http_client(&cfg)?;
    let page_size = resolve_horizon_page_size(&cfg)?;
    let mut cursors = initial_cursors(&cfg);
    let mut failed = 0;

    for contract in cfg.contracts.iter().filter(|c| c.enabled) {
        match poll_contract(&client, &client, contract, &mut cursors, dry_run, page_size).await {
            Ok((_txs, _alerts, _suppressed, rule_stats)) => {
                info!(
                    contract         = %contract.label,
                    rule_evaluated   = rule_stats.total_evaluated(),
                    rule_matched     = rule_stats.total_matched(),
                    rule_misses      = rule_stats.total_misses(),
                    rule_match_ratio = %rule_stats.format_ratio(),
                    rule_counts      = %rule_stats.format_counts(),
                    "poll cycle rule accounting"
                );
            }
            Err(e) => {
                error!(contract = %contract.label, error = %e, "contract polling task failed");
                failed += 1;
            }
        }
    }

    Ok(failed)
}

fn build_http_client(cfg: &AppConfig) -> Result<Client> {
    let max_idle       = cfg.http_pool_max_idle_per_host.unwrap_or(10);
    let keepalive_secs = cfg.http_tcp_keepalive_secs.unwrap_or(30);
    let user_agent     = cfg
        .http_user_agent
        .as_deref()
        .unwrap_or(concat!("txwatch/", env!("CARGO_PKG_VERSION")));

    Client::builder()
        .user_agent(user_agent)
        .timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(max_idle)
        .tcp_keepalive(Some(Duration::from_secs(keepalive_secs)))
        .build()
        .context("failed to build HTTP client")
}

/// Starting cursor for each contract: the value from `cursor_file` when present,
/// otherwise `"now"`. Contracts with a `cursor_alias` adopt the aliased
/// contract's persisted cursor via [`CursorMap::migrate_alias`] (#646).
fn initial_cursors(cfg: &AppConfig) -> HashMap<String, String> {
    let mut store = CursorMap::new();
    if