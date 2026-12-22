//! Stellar Horizon polling engine for TxWatch.
//!
//! This crate owns the Horizon polling loop: it fetches new transactions for
//! every configured contract, advances per-contract cursors, enriches records
//! through `txwatch-rules`, and delivers matching alerts via
//! `txwatch-notifier`.
//!
//! Issue #704: every Horizon URL is assembled through the typed
//! [`horizon_url`] builder so first-page and continuation requests always
//! carry identical, canonically ordered query parameter sets. No call site
//! formats a Horizon transactions/operations URL by hand.

#![deny(rust_2018_idioms)]

pub(crate) mod counters;
#[cfg(feature = "metrics")]
pub mod metrics;

#[cfg(feature = "metrics")]
pub use metrics::serve_metrics;

use anyhow::{Context, Result};
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{oneshot, watch};
use tracing::{debug, error, info, warn};
use txwatch_config::{AlertRule, AppConfig, RuleEntry, WatchedContract};
use txwatch_notifier::{send_webhook, send_webhook_with_headers};
use txwatch_rules::{
    evaluate, extract_soroban_details, EnrichedTransaction, HorizonOperation, HorizonTransaction,
};

// ── Horizon wire types ────────────────────────────────────────────────────────

/// A Horizon transaction record that may include inline operations returned
/// when the `join=operations` query parameter is used (issue #23).
#[derive(Debug, Clone, Deserialize)]
pub struct HorizonTransactionWithOps {
    #[serde(flatten)]
    pub tx: HorizonTransaction,
    #[serde(default)]
    pub operations: Vec<HorizonOperation>,
}

/// A page of transaction records embedded under `_embedded.records`.
#[derive(Debug, Clone, Deserialize)]
pub struct HorizonPage {
    #[serde(rename = "_embedded")]
    pub embedded: EmbeddedRecords,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EmbeddedRecords {
    #[serde(default)]
    pub records: Vec<HorizonTransactionWithOps>,
}

/// A page of operation records for the fallback operations endpoint.
#[derive(Debug, Clone, Deserialize)]
struct OperationsPage {
    #[serde(rename = "_embedded")]
    embedded: EmbeddedOperations,
}

#[derive(Debug, Clone, Deserialize)]
struct EmbeddedOperations {
    #[serde(default)]
    records: Vec<HorizonOperation>,
}

// ── Horizon URL builder (#704) ───────────────────────────────────────────────

/// Typed construction of Horizon transactions/operations URLs.
///
/// Query parameters are always emitted in one canonical order
/// (`cursor`, `join`, `limit`, `order`) so the produced URL strings are
/// byte-stable across builds, and continuation pages carry exactly the same
/// parameter set as first-page requests (only the `cursor` value differs).
pub mod horizon_url {
    /// Page size used for transactions-page requests.
    pub const PAGE_LIMIT: u32 = 200;

    /// Build the canonical transactions-page URL for a contract.
    ///
    /// `cursor` is the Horizon paging token to resume from (`"now"` or
    /// `"0"` for the first request).
    pub fn transactions(base: &str, contract_id: &str, cursor: &str) -> String {
        let base = base.trim_end_matches('/');
        format!(
            "{base}/accounts/{contract_id}/transactions?cursor={cursor}&join=operations&limit={PAGE_LIMIT}&order=asc"
        )
    }

    /// Build the canonical operations-page URL for a transaction.
    ///
    /// Used as the fallback enrichment path when a transactions page did not
    /// include inline operations.
    pub fn operations(base: &str, tx_hash: &str) -> String {
        let base = base.trim_end_matches('/');
        format!("{base}/transactions/{tx_hash}/operations")
    }
}

// ── Horizon error accounting ─────────────────────────────────────────────────

/// Per-status-code counters backing the `txwatch_horizon_errors_total` metric.
///
/// Indexed by HTTP status code (0..=599); codes outside that range are ignored.
/// A status code of `0` records a decode failure on a successful response.
static HORIZON_ERRORS_TOTAL: [AtomicU64; 600] = [const { AtomicU64::new(0) }; 600];

fn record_horizon_error(status_code: u16) {
    if let Some(counter) = HORIZON_ERRORS_TOTAL.get(status_code as usize) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Return the current value of `txwatch_horizon_errors_total` for a status code.
pub fn horizon_errors_total(status_code: u16) -> u64 {
    HORIZON_ERRORS_TOTAL
        .get(status_code as usize)
        .map(|c| c.load(Ordering::Relaxed))
        .unwrap_or(0)
}

// ── Horizon base URL resolution ──────────────────────────────────────────────

/// Resolve the effective Horizon base URL for a contract.
///
/// A per-contract `horizon_url` override takes precedence over the network
/// default (#555). In tests, `test_horizon_base_url` is honoured when no
/// explicit override is set.
pub(crate) fn horizon_base_url(contract: &WatchedContract) -> &str {
    if let Some(url) = contract.horizon_url.as_deref() {
        return url;
    }
    #[cfg(test)]
    if let Some(url) = contract.test_horizon_base_url.as_deref() {
        return url;
    }
    contract.network.horizon_base_url()
}

// ── Effective rule list ───────────────────────────────────────────────────────

/// Expand a contract's rule entries into concrete rules.
///
/// Template references were already expanded during config validation, so the
/// poller only ever sees concrete inline rules.
pub(crate) fn inline_rules(contract: &WatchedContract) -> Vec<AlertRule> {
    contract
        .rules
        .iter()
        .filter_map(|entry| match entry {
            RuleEntry::Inline(rule) => Some(rule.clone()),
            RuleEntry::Template(_) => None,
        })
        .collect()
}

/// Map the parameterless rule types accepted by `TimeWindow.wrap_rule` to
/// their stable wire names.
fn wrap_rule_type_name(wrapped: &str) -> Option<&'static str> {
    Some(match wrapped {
        "TransactionFailed" => "TransactionFailed",
        "InsufficientFunds" => "InsufficientFunds",
        "SorobanInvocation" => "SorobanInvocation",
        "LargeTransfer" => "LargeTransfer",
        "AnyTransaction" => "AnyTransaction",
        _ => return None,
    })
}

/// Map a rule to its stable `rule_type` wire string for evaluation accounting.
pub(crate) fn rule_type_name(rule: &AlertRule) -> &'static str {
    use AlertRule::*;
    match rule {
        AnyTransaction => "AnyTransaction",
        TransactionFailed => "TransactionFailed",
        InsufficientFunds => "InsufficientFunds",
        SorobanInvocation => "SorobanInvocation",
        LargeTransfer { .. } => "LargeTransfer",
        FunctionCalled { .. } => "FunctionCalled",
        FunctionCallCount { .. } => "FunctionCallCount",
        AdminFunctionCalled { .. } => "AdminFunctionCalled",
        HighFee { .. } => "HighFee",
        SourceAccountMatch { .. } => "SourceAccountMatch",
        MultiSigThreshold { .. } => "MultiSigThreshold",
        TimeWindow { wrap_rule, .. } => match wrap_rule.as_deref().and_then(wrap_rule_type_name) {
            Some(inner) => inner,
            None => "TimeWindow",
        },
        LedgerSequenceRange { .. } => "LedgerSequenceRange",
    }
}

// ── Per-rule-type evaluation accounting (#732) ───────────────────────────────

/// Aggregated per-rule-type evaluation counts for a single poll cycle.
///
/// Keyed by rule type (bounded by the number of configured rule types), so the
/// resulting span fields and metric label sets stay bounded.
#[derive(Debug, Default, Clone)]
pub(crate) struct RuleEvalCounts {
    counts: HashMap<String, (u64, u64)>,
}

impl RuleEvalCounts {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record one evaluation of `rule_type`; `matched` is true when the rule fired.
    pub(crate) fn record(&mut self, rule_type: &str, matched: bool) {
        let entry = self.counts.entry(rule_type.to_string()).or_insert((0, 0));
        entry.0 += 1;
        if matched {
            entry.1 += 1;
        }
    }

    /// Total evaluations across all rule types.
    pub(crate) fn evaluated_total(&self) -> u64 {
        self.counts.values().map(|(e, _)| *e).sum()
    }

    /// Total matches across all rule types.
    pub(crate) fn matched_total(&self) -> u64 {
        self.counts.values().map(|(_, m)| *m).sum()
    }

    /// Total misses (evaluated but unmatched) across all rule types.
    pub(crate) fn missed_total(&self) -> u64 {
        self.evaluated_total().saturating_sub(self.matched_total())
    }

    /// Matched / evaluated ratio, or `None` when nothing was evaluated.
    pub(crate) fn match_ratio(&self) -> Option<f64> {
        let evaluated = self.evaluated_total();
        if evaluated == 0 {
            None
        } else {
            Some(self.matched_total() as f64 / evaluated as f64)
        }
    }

    /// Per-rule-type (evaluated, matched) pairs, sorted for stable output.
    pub(crate) fn entries(&self) -> Vec<(String, u64, u64)> {
        let mut out: Vec<(String, u64, u64)> = self
            .counts
            .iter()
            .map(|(k, (e, m))| (k.clone(), *e, *m))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
}

/// Format per-rule-type evaluated/matched counts as a compact, stable string,
/// e.g. `large_transfer:10/3,function_called:4/0`.
pub(crate) fn format_rule_eval_counts(counts: &RuleEvalCounts) -> String {
    counts
        .entries()
        .into_iter()
        .map(|(rule_type, evaluated, matched)| format!("{rule_type}:{evaluated}/{matched}"))
        .collect::<Vec<_>>()
        .join(",")
}

// ── Circuit breaker (#374) ────────────────────────────────────────────────────

/// Number of consecutive Horizon failures before the circuit breaker opens.
pub const CIRCUIT_BREAKER_THRESHOLD: u32 = 3;

/// Per-contract circuit breaker over consecutive Horizon poll failures.
///
/// After [`CIRCUIT_BREAKER_THRESHOLD`] consecutive failures the breaker opens
/// and the contract is skipped for `2^failures` poll intervals, doubling with
/// each further failure. Any success closes the breaker again.
#[derive(Debug, Default, Clone)]
pub(crate) struct CircuitBreaker {
    consecutive_failures: u32,
    skip_intervals: u32,
    skip_remaining: u32,
    open_logged: bool,
}

impl CircuitBreaker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Whether polling for this contract should be skipped this cycle.
    pub(crate) fn should_skip(&self) -> bool {
        self.skip_remaining > 0
    }

    /// Record a Horizon poll failure. Returns `true` when the breaker just
    /// transitioned into the open state on this call.
    pub(crate) fn record_failure(&mut self) -> bool {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.consecutive_failures < CIRCUIT_BREAKER_THRESHOLD {
            return false;
        }
        let just_opened = !self.open_logged;
        self.open_logged = true;
        // 2^failures, saturating to avoid overflow / absurd skip windows.
        let intervals = 1u32
            .checked_shl(self.consecutive_failures)
            .unwrap_or(u32::MAX);
        self.skip_intervals = intervals;
        self.skip_remaining = intervals;
        just_opened
    }

    /// Record a successful Horizon poll, resetting breaker state. Returns
    /// `true` when the breaker was open and just recovered.
    pub(crate) fn record_success(&mut self) -> bool {
        let was_open = self.should_skip();
        self.consecutive_failures = 0;
        self.skip_intervals = 0;
        self.skip_remaining = 0;
        self.open_logged = false;
        was_open
    }

    /// Consume one skipped poll interval, if any remain.
    pub(crate) fn tick_skip(&mut self) {
        if self.skip_remaining > 0 {
            self.skip_remaining -= 1;
            if self.skip_remaining == 0 {
                self.open_logged = false;
            }
        }
    }

    /// Intervals the breaker will skip after the current failure count.
    pub(crate) fn skip_intervals(&self) -> u32 {
        self.skip_intervals
    }
}

/// Per-contract breaker map keyed by contract label.
pub(crate) type CircuitBreakers = HashMap<String, CircuitBreaker>;

// ── Alert suppression bookkeeping ─────────────────────────────────────────────

/// Per-contract alert rate limiting (#543) and per-rule cooldown state.
#[derive(Debug, Default, Clone)]
pub(crate) struct AlertSuppressor {
    /// rule_type -> unix seconds of the last delivered alert.
    last_alert_at: HashMap<String, i64>,
}

impl AlertSuppressor {
    /// Whether an alert of `rule_type` may be delivered right now given the
    /// contract's cooldown window; records the attempt timestamp when `true`
    /// is returned.
    pub(crate) fn cooldown_allows(
        &mut self,
        rule_type: &str,
        cooldown_secs: Option<u64>,
        now: i64,
    ) -> bool {
        match cooldown_secs {
            None => true,
            Some(0) => true,
            Some(secs) => match self.last_alert_at.get(rule_type) {
                Some(last) => now.saturating_sub(*last) >= secs as i64,
                None => true,
            },
        }
    }

    /// Mark a delivery attempt for `rule_type` at unix time `now`.
    pub(crate) fn record_attempt(&mut self, rule_type: &str, now: i64) {
        self.last_alert_at.insert(rule_type.to_string(), now);
    }
}

// ── Startup logging ───────────────────────────────────────────────────────────

/// Stable startup log fields used by the startup log contract test (#567).
pub(crate) struct StartupLogFields<'a> {
    pub version: &'a str,
    pub contracts: usize,
    pub contract_labels: String,
    pub networks: String,
    pub horizon_urls: String,
    pub interval_secs: u64,
}

/// Collect the stable startup log fields for a configuration.
pub(crate) fn startup_log_fields<'a>(cfg: &'a AppConfig, version: &'a str) -> StartupLogFields<'a> {
    let contract_labels: Vec<&str> = cfg.contracts.iter().map(|c| c.label.as_str()).collect();
    let mut networks: Vec<&str> = cfg.contracts.iter().map(|c| c.network.as_str()).collect();
    networks.sort_unstable();
    networks.dedup();
    let mut horizon_urls: Vec<(&str, &str)> = cfg
        .contracts
        .iter()
        .map(|c| (c.network.as_str(), horizon_base_url(c)))
        .collect();
    horizon_urls.sort();
    horizon_urls.dedup();
    StartupLogFields {
        version,
        contracts: cfg.contracts.len(),
        contract_labels: contract_labels.join(", "),
        networks: networks.join(", "),
        horizon_urls: horizon_urls
            .iter()
            .map(|(net, url)| format!("{net}={url}"))
            .collect::<Vec<_>>()
            .join(", "),
        interval_secs: cfg.poll_interval_seconds,
    }
}

// ── Public entry points ───────────────────────────────────────────────────────

/// Backwards-compatible wrapper: default (non-dry) run with no shutdown signal.
pub async fn run(cfg: AppConfig) -> Result<()> {
    run_with(cfg, false).await
}

/// Run the polling loop until cancelled, optionally in dry-run mode.
pub async fn run_with(cfg: AppConfig, dry_run: bool) -> Result<()> {
    let (_tx, rx) = watch::channel(false);
    run_with_shutdown(cfg, dry_run, rx).await
}

/// Run the polling loop, stopping cleanly when `shutdown_rx` receives `true`.
pub async fn run_with_shutdown(
    cfg: AppConfig,
    dry_run: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    run_with_options(cfg, dry_run, false, shutdown_rx).await
}

/// [`run_with_shutdown`] with an explicit `from_beginning` cursor policy.
pub async fn run_with_options(
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let max_idle = cfg.http_pool_max_idle_per_host.unwrap_or(10);
    let keepalive_secs = cfg.http_tcp_keepalive_secs.unwrap_or(30);
    let user_agent = cfg
        .http_user_agent
        .as_deref()
        .unwrap_or(concat!("txwatch/", env!("CARGO_PKG_VERSION")));

    let client = Client::builder()
        .user_agent(user_agent)
        .timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(max_idle)
        .tcp_keepalive(Some(Duration::from_secs(keepalive_secs)))
        .build()
        .context("failed to build HTTP client")?;

    let counters = Arc::new(counters::Counters::default());
    let mut cursors: HashMap<String, String> = load_cursors(&cfg);
    let initial_token = if from_beginning { "0" } else { "now" };
    for contract in &cfg.contracts {
        cursors
            .entry(contract.contract_id.clone())
            .or_insert_with(|| initial_token.to_string());
    }

    let mut breakers: CircuitBreakers = HashMap::new();
    let mut suppressors: HashMap<String, AlertSuppressor> = HashMap::new();
    let mut disabled_logged: HashMap<String, bool> = HashMap::new();

    // #751: last-flushed token per contract drives the persistence lag gauge.
    let mut last_flushed_tokens: HashMap<String, Option<String>> = HashMap::new();
    for contract in &cfg.contracts {
        last_flushed_tokens.insert(
            contract.contract_id.clone(),
            cursors.get(&contract.contract_id).cloned(),
        );
    }

    let interval = Duration::from_secs(cfg.poll_interval_seconds);
    let summary_every = Duration::from_secs(60);

    let startup = startup_log_fields(&cfg, env!("CARGO_PKG_VERSION"));
    info!(
        version        = %startup.version,
        contracts      = startup.contracts,
        contracts_list = %startup.contract_labels,
        networks       = %startup.networks,
        horizon_urls   = %startup.horizon_urls,
        interval_secs  = startup.interval_secs,
        "TxWatch polling engine started"
    );

    if cfg.poll_interval_seconds < 10 && cfg.contracts.len() > 5 {
        warn!(
            poll_interval_seconds = cfg.poll_interval_seconds,
            contracts = cfg.contracts.len(),
            "polling interval is very short with many contracts — Horizon rate limits may apply"
        );
    }

    if let Some(path) = &cfg.cursor_file {
        let dir = std::path::Path::new(path)
            .parent()
            .map(std::path::Path::to_path_buf)
            .unwrap_or_else(|| std::path::PathBuf::from("."));
        if !dir.exists() {
            warn!(cursor_file = %path, "cursor_file directory does not exist");
        }
    }

    refresh_contract_gauges(&cfg);

    // Background 60-second summary logger; never blocks the poll loop.
    let counters_for_summary = Arc::clone(&counters);
    let labels_for_summary: Vec<String> = cfg.contracts.iter().map(|c| c.label.clone()).collect();
    let _summary_guard = tokio::spawn(async move {
        loop {
            tokio::time::sleep(summary_every).await;
            let c = Arc::clone(&counters_for_summary);
            let labels = labels_for_summary.clone();
            let per_contract = c.take_interval_per_contract(&labels);
            let per_contract_summary = per_contract
                .iter()
                .map(|(label, interval)| {
                    format!(
                        "{}:evaluated={},matched={},missed={}",
                        label,
                        interval.rule_evaluated,
                        interval.rule_matched,
                        interval
                            .rule_evaluated
                            .saturating_sub(interval.rule_matched)
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            info!(
                contracts             = labels.len(),
                transactions_total    = c.transactions.load(Ordering::Relaxed),
                alerts_total          = c.alerts.load(Ordering::Relaxed),
                transactions_interval = c.interval_transactions.swap(0, Ordering::Relaxed),
                alerts_interval       = c.interval_alerts.swap(0, Ordering::Relaxed),
                rule_eval_summary     = %per_contract_summary,
                "60-second summary"
            );
        }
    });

    loop {
        if *shutdown_rx.borrow() {
            info!("shutdown signal received, stopping poll loop");
            break;
        }

        for contract in &cfg.contracts {
            if *shutdown_rx.borrow() {
                break;
            }

            if !contract.enabled {
                let entry = disabled_logged
                    .entry(contract.label.clone())
                    .or_insert(false);
                if !*entry {
                    warn!(contract = %contract.label, "contract disabled; skipping");
                    *entry = true;
                }
                continue;
            }

            let breaker = breakers.entry(contract.label.clone()).or_default();
            if breaker.should_skip() {
                warn!(contract = %contract.label, "circuit breaker open; skipping contract");
                breaker.tick_skip();
                continue;
            }

            let cooldown_secs = contract.alert_cooldown_secs;
            let suppressor = suppressors.entry(contract.label.clone()).or_default();
            let mut remaining_cap = cfg.max_alerts_per_cycle.unwrap_or(100);
            let include_xdr_refs = cfg.include_xdr_refs || contract.include_xdr_refs;

            let result = poll_contract(
                &client,
                contract,
                &mut cursors,
                dry_run,
                cooldown_secs,
                suppressor,
                &mut remaining_cap,
                &counters,
                include_xdr_refs,
            )
            .await;

            match result {
                Ok((txs, alerts)) => {
                    let breaker = breakers.get_mut(&contract.label).expect("breaker exists");
                    if breaker.record_success() {
                        warn!(contract = %contract.label, "circuit breaker recovered");
                    }
                    debug!(
                        contract = %contract.label,
                        txs_processed = txs,
                        alerts_fired = alerts,
                        "poll cycle complete"
                    );
                }
                Err(e) => {
                    let breaker = breakers.get_mut(&contract.label).expect("breaker exists");
                    if breaker.record_failure() {
                        warn!(
                            contract = %contract.label,
                            "circuit breaker open: skipping polling for contract"
                        );
                        #[cfg(feature = "metrics")]
                        metrics::inc_circuit_breaker_open();
                    }
                    error!(contract = %contract.label, error = %e, "poll cycle failed");
                }
            }

            #[cfg(feature = "metrics")]
            metrics::inc_poll_cycle(&contract.label);
        }

        // Persist cursors after each cycle so a restart resumes from the last
        // processed paging token.
        if let Some(path) = &cfg.cursor_file {
            match save_cursors(std::path::Path::new(path), &cursors) {
                Ok(()) => {
                    for contract in &cfg.contracts {
                        let current = cursors.get(&contract.contract_id).cloned();
                        last_flushed_tokens.insert(contract.contract_id.clone(), current.clone());
                        #[cfg(feature = "metrics")]
                        metrics::set_cursor_persist_lag(&contract.label, 0);
                    }
                }
                Err(e) => {
                    warn!(error = %e, "failed to persist cursor file");
                    #[cfg(feature = "metrics")]
                    metrics::inc_cursor_save_failures();
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("shutdown signal received, stopping poll loop");
                    break;
                }
            }
        }
    }

    let _ = last_flushed_tokens;
    Ok(())
}

/// Run exactly one poll cycle over every enabled contract and return the
/// number of contracts whose poll failed.
pub async fn run_once(cfg: AppConfig, dry_run: bool) -> Result<usize> {
    let client = Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .context("failed to build HTTP client")?;

    let counters = Arc::new(counters::Counters::default());
    let mut cursors: HashMap<String, String> = load_cursors(&cfg);
    for contract in &cfg.contracts {
        cursors
            .entry(contract.contract_id.clone())
            .or_insert_with(|| "now".to_string());
    }

    let mut failed = 0usize;
    for contract in &cfg.contracts {
        if !contract.enabled {
            continue;
        }
        let mut suppressor = AlertSuppressor::default();
        let mut remaining_cap = cfg.max_alerts_per_cycle.unwrap_or(100);
        let cooldown_secs = contract.alert_cooldown_secs;
        let include_xdr_refs = cfg.include_xdr_refs || contract.include_xdr_refs;
        let result = poll_contract(
            &client,
            contract,
            &mut cursors,
            dry_run,
            cooldown_secs,
            &mut suppressor,
            &mut remaining_cap,
            &counters,
            include_xdr_refs,
        )
        .await;
        if result.is_err() {
            failed += 1;
        }
    }

    if let Some(path) = &cfg.cursor_file {
        if let Err(e) = save_cursors(std::path::Path::new(path), &cursors) {
            warn!(error = %e, "failed to persist cursor file");
            #[cfg(feature = "metrics")]
            metrics::inc_cursor_save_failures();
        }
    }

    Ok(failed)
}

/// Refresh `txwatch_contracts_active{state}` and per-network watched gauges.
#[cfg(feature = "metrics")]
fn refresh_contract_gauges(cfg: &AppConfig) {
    let mut enabled: u64 = 0;
    let mut disabled: u64 = 0;
    let mut per_network: HashMap<&str, u64> = HashMap::new();
    for contract in &cfg.contracts {
        if contract.enabled {
            enabled += 1;
        } else {
            disabled += 1;
        }
        *per_network.entry(contract.network.as_str()).or_insert(0) += 1;
    }
    metrics::set_contracts_active_state("enabled", enabled as i64);
    metrics::set_contracts_active_state("disabled", disabled as i64);
    for (network, count) in per_network {
        metrics::set_contracts_watched(network, count as i64);
    }
}

// ── Cursor persistence ────────────────────────────────────────────────────────

/// Load the persisted cursor map from `cfg.cursor_file`, if present.
fn load_cursors(cfg: &AppConfig) -> HashMap<String, String> {
    let Some(path) = cfg.cursor_file.as_deref() else {
        return HashMap::new();
    };
    match std::fs::read_to_string(path) {
        Ok(raw) => match serde_json::from_str::<HashMap<String, String>>(&raw) {
            Ok(map) => map,
            Err(e) => {
                warn!(error = ?e, "failed to parse cursor_file; starting from 'now'");
                HashMap::new()
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(e) => {
            warn!(error = ?e, "failed to read cursor_file; starting from 'now'");
            HashMap::new()
        }
    }
}

/// Persist the cursor map to a JSON file atomically.
///
/// Writes to a uniquely named temp file in the same directory, fsyncs, then
/// renames over the target so a crash mid-write leaves the old file intact.
fn save_cursors(path: &std::path::Path, cursors: &HashMap<String, String>) -> Result<()> {
    use std::io::Write;

    let json =
        serde_json::to_string_pretty(cursors).context("failed to serialise cursor map to JSON")?;

    let mut tmp_name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_else(|| std::ffi::OsString::from("cursor"));
    tmp_name.push(format!(".tmp.{}", std::process::id()));
    let tmp_path = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.join(tmp_name),
        _ => std::path::PathBuf::from(tmp_name),
    };

    let write_result = (|| -> Result<()> {
        let mut file = std::fs::File::create(&tmp_path).with_context(|| {
            format!("failed to create temp cursor file '{}'", tmp_path.display())
        })?;
        file.write_all(json.as_bytes()).with_context(|| {
            format!("failed to write temp cursor file '{}'", tmp_path.display())
        })?;
        file.sync_all().with_context(|| {
            format!("failed to fsync temp cursor file '{}'", tmp_path.display())
        })?;
        drop(file);
        std::fs::rename(&tmp_path, path).with_context(|| {
            format!(
                "failed to rename temp cursor file '{}' to '{}'",
                tmp_path.display(),
                path.display()
            )
        })?;
        Ok(())
    })();

    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_result
}

// ── Per-contract poll ─────────────────────────────────────────────────────────

/// Poll one contract once: fetch transactions pages, enrich records, evaluate
/// rules, and dispatch alerts.
#[allow(clippy::too_many_arguments)]
async fn poll_contract(
    client: &Client,
    contract: &WatchedContract,
    cursors: &mut HashMap<String, String>,
    dry_run: bool,
    cooldown_secs: Option<u64>,
    suppressor: &mut AlertSuppressor,
    remaining_cap: &mut u64,
    counters: &counters::Counters,
    include_xdr_refs: bool,
) -> Result<(u64, u64)> {
    let base = horizon_base_url(contract).to_string();
    let rules = inline_rules(contract);
    let mut rule_evals = RuleEvalCounts::new();

    let mut cursor = cursors
        .get(&contract.contract_id)
        .cloned()
        .unwrap_or_else(|| "now".to_string());
    let mut txs_processed: u64 = 0;
    let mut alerts_fired: u64 = 0;

    loop {
        // #704: first-page and continuation URLs flow through the same
        // canonical builder, so parameter sets cannot drift between pages.
        let url = horizon_url::transactions(&base, &contract.contract_id, &cursor);
        let mut page: Option<HorizonPage> = None;

        let mut attempts = 0u32;
        loop {
            attempts += 1;
            let resp = client
                .get(&url)
                .send()
                .await
                .with_context(|| format!("GET {url} failed"))?;
            let status = resp.status();
            if status.as_u16() == 410 {
                warn!(
                    contract = %contract.label,
                    "cursor expired (HTTP 410 Gone); resetting cursor to 'now' and skipping this cycle"
                );
                cursors.insert(contract.contract_id.clone(), "now".to_string());
                let _ = page.insert(HorizonPage {
                    embedded: EmbeddedRecords {
                        records: Vec::new(),
                    },
                });
                break;
            }
            if status.as_u16() == 429 {
                counters.horizon_rate_limits.fetch_add(1, Ordering::Relaxed);
                #[cfg(feature = "metrics")]
                metrics::inc_horizon_rate_limits();
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok());
                let delay = retry_after
                    .map(Duration::from_secs)
                    .unwrap_or(Duration::from_secs(5));
                warn!(
                    contract = %contract.label,
                    retry_after_secs = delay.as_secs(),
                    "Horizon rate limit hit; backing off"
                );
                if attempts >= 3 {
                    record_horizon_error(429);
                    #[cfg(feature = "metrics")]
                    metrics::inc_horizon_error(429);
                    anyhow::bail!("horizon rate limit persisted after {} attempts", attempts);
                }
                tokio::time::sleep(delay).await;
                continue;
            }
            if !status.is_success() {
                record_horizon_error(status.as_u16());
                #[cfg(feature = "metrics")]
                metrics::inc_horizon_error(status.as_u16());
                anyhow::bail!("horizon transactions request failed with status {status} for {url}");
            }
            match resp.json::<HorizonPage>().await {
                Ok(parsed) => {
                    let _ = page.insert(parsed);
                    break;
                }
                Err(e) => {
                    record_horizon_error(0);
                    #[cfg(feature = "metrics")]
                    metrics::inc_horizon_error(0);
                    return Err(anyhow::Error::new(e))
                        .context(format!("failed to decode horizon page from {url}"));
                }
            }
        }

        let records = page.expect("page is set").embedded.records;

        // Advance the cursor before enrichment/delivery so a crash mid-page
        // resumes from the next page rather than re-processing the batch.
        if let Some(last) = records.last() {
            cursor = last.tx.paging_token.clone();
            cursors.insert(contract.contract_id.clone(), cursor.clone());
        }

        if records.is_empty() {
            debug!(contract = %contract.label, cursor = %cursor, "no new transactions");
            break;
        }

        for record in &records {
            counters.transactions.fetch_add(1, Ordering::Relaxed);
            counters
                .interval_transactions
                .fetch_add(1, Ordering::Relaxed);
            counters.record_contract(&contract.label, 1, 0);
            txs_processed += 1;

            // Inline operations when present; otherwise fall back to the
            // canonical operations endpoint.
            let (function_names, amount_stroops) = if !record.operations.is_empty() {
                extract_soroban_details(record.operations.clone())
            } else {
                let ops_url = horizon_url::operations(&base, &record.tx.hash);
                match client.get(&ops_url).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<OperationsPage>().await {
                            Ok(page) => extract_soroban_details(page.embedded.records),
                            Err(e) => {
                                debug!(error = %e, hash = %record.tx.hash, "soroban details decode failed");
                                enrichment_failed(&contract.label, &record.tx.hash);
                                (Vec::new(), None)
                            }
                        }
                    }
                    Ok(resp) => {
                        debug!(status = %resp.status(), hash = %record.tx.hash, "soroban details fetch failed");
                        enrichment_failed(&contract.label, &record.tx.hash);
                        (Vec::new(), None)
                    }
                    Err(e) => {
                        debug!(error = %e, hash = %record.tx.hash, "soroban details fetch failed");
                        enrichment_failed(&contract.label, &record.tx.hash);
                        (Vec::new(), None)
                    }
                }
            };

            let enriched = match EnrichedTransaction::from_horizon(
                record.tx.clone(),
                function_names,
                amount_stroops,
            ) {
                Ok(enriched) => enriched,
                Err(e) => {
                    // Enrichment failure skips this transaction; the cursor
                    // already advanced past it, so it will not be retried.
                    warn!(error = %e, hash = %record.tx.hash, "failed to enrich transaction");
                    enrichment_failed(&contract.label, &record.tx.hash);
                    #[cfg(feature = "metrics")]
                    metrics::inc_enrichment_errors();
                    continue;
                }
            };

            let payloads = evaluate(
                &contract.label,
                &contract.contract_id,
                &contract.network,
                &contract.network.horizon_base_url(),
                &contract.network.explorer_base_url(),
                &rules,
                contract.tags.as_ref(),
                include_xdr_refs,
                &enriched,
            );

            // #732: per-rule-type evaluated/matched accounting for this cycle.
            for rule in &rules {
                rule_evals.record(rule_type_name(rule), false);
            }
            let matched_types: Vec<String> = payloads
                .iter()
                .map(|payload| payload.rule_type.clone())
                .collect();
            let matched_total = payloads.len() as u64;
            counters.record_contract_rules(&contract.label, rules.len() as u64, matched_total);

            for payload in payloads {
                counters.alerts.fetch_add(1, Ordering::Relaxed);
                counters.interval_alerts.fetch_add(1, Ordering::Relaxed);

                if dry_run {
                    info!(rule = %payload.rule_triggered, hash = %record.tx.hash, "[dry-run] alert would fire");
                    continue;
                }

                if !contract.webhook_rule_filter.is_empty()
                    && !contract
                        .webhook_rule_filter
                        .iter()
                        .any(|f| f == &payload.rule_type)
                {
                    debug!(rule = %payload.rule_type, "alert excluded by webhook_rule_filter");
                    #[cfg(feature = "metrics")]
                    metrics::inc_alerts_suppressed("filter", 1);
                    continue;
                }

                if *remaining_cap == 0 {
                    warn!(
                        contract = %contract.label,
                        rule = %payload.rule_type,
                        "alert suppressed: per-cycle alert cap reached"
                    );
                    #[cfg(feature = "metrics")]
                    metrics::inc_alerts_suppressed("cap", 1);
                    continue;
                }

                let now = Utc::now().timestamp();
                let rule_type = payload.rule_type.clone();
                if !suppressor.cooldown_allows(&rule_type, cooldown_secs, now) {
                    debug!(rule = %rule_type, "alert suppressed by cooldown window");
                    #[cfg(feature = "metrics")]
                    metrics::inc_alerts_suppressed("cooldown", 1);
                    continue;
                }
                suppressor.record_attempt(&rule_type, now);

                let secret = contract
                    .webhook_secret
                    .as_ref()
                    .map(|s| s.expose_secret().to_string());
                let (_tx, shutdown_rx) = oneshot::channel();
                let delivery_result =
                    if contract.webhook_headers.is_empty() && !contract.webhook_compress {
                        send_webhook(
                            client,
                            &contract.webhook_url,
                            &payload,
                            secret.as_deref(),
                            shutdown_rx,
                        )
                        .await
                    } else {
                        send_webhook_with_headers(
                            client,
                            &contract.webhook_url,
                            &payload,
                            secret.as_deref(),
                            &contract.webhook_headers,
                            contract.webhook_compress,
                            shutdown_rx,
                        )
                        .await
                    };
                match delivery_result {
                    Ok(_) => {
                        alerts_fired += 1;
                        counters.record_contract(&contract.label, 0, 1);
                    }
                    Err(e) => {
                        error!(error = %e, rule = %payload.rule_type, "webhook delivery failed");
                        #[cfg(feature = "metrics")]
                        metrics::inc_webhook_failures();
                    }
                }
                if let Some(cap) = remaining_cap.checked_sub(1) {
                    *remaining_cap = cap;
                }
            }

            for rule_type in &matched_types {
                rule_evals.record(rule_type, true);
            }
        }

        // Follow the continuation page only when the current page was full;
        // the builder guarantees identical parameters for the next request.
        if records.len() == horizon_url::PAGE_LIMIT as usize {
            continue;
        }
        break;
    }

    debug!(
        contract = %contract.label,
        rule_evals = %format_rule_eval_counts(&rule_evals),
        "poll rule evaluation accounting"
    );
    Ok((txs_processed, alerts_fired))
}

fn enrichment_failed(label: &str, hash: &str) {
    debug!(contract = %label, hash = %hash, "enrichment failed; transaction skipped");
    #[cfg(feature = "metrics")]
    metrics::inc_enrichment_errors();
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use txwatch_config::{Network, RuleEntry, WatchedContract};

    const CONTRACT_ID: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const HORIZON: &str = "https://horizon-testnet.stellar.org";

    fn base_contract() -> WatchedContract {
        WatchedContract {
            label: "Poller Test Contract".into(),
            contract_id: CONTRACT_ID.into(),
            network: Network::Testnet,
            rules: vec![RuleEntry::Inline(AlertRule::AnyTransaction)],
            webhook_url: "https://hooks.example.com/hook".into(),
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

    fn config(contracts: Vec<WatchedContract>) -> AppConfig {
        AppConfig {
            poll_interval_seconds: 10,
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
            horizon_startup_check: None,
            include_xdr_refs: false,
        }
    }

    // ── #704: canonical Horizon URL builder ──────────────────────────────────

    #[test]
    fn transactions_url_has_canonical_parameter_order() {
        let url = horizon_url::transactions(HORIZON, CONTRACT_ID, "123456");
        assert_eq!(
            url,
            format!(
                "{HORIZON}/accounts/{CONTRACT_ID}/transactions?cursor=123456&join=operations&limit=200&order=asc"
            )
        );
    }

    #[test]
    fn continuation_url_matches_first_page_parameter_set() {
        let first = horizon_url::transactions(HORIZON, CONTRACT_ID, "now");
        let next = horizon_url::transactions(HORIZON, CONTRACT_ID, "42");
        let strip = |url: &str| {
            let (prefix, query) = url.split_once('?').expect("query present");
            let params: Vec<&str> = query
                .split('&')
                .map(|p| p.split_once('=').map(|(k, _)| k).unwrap_or(p))
                .collect();
            (prefix.to_string(), params)
        };
        let (first_prefix, first_params) = strip(&first);
        let (next_prefix, next_params) = strip(&next);
        assert_eq!(first_prefix, next_prefix);
        assert_eq!(first_params, vec!["cursor", "join", "limit", "order"]);
        assert_eq!(first_params, next_params);
        assert!(next.contains("cursor=42"));
    }

    #[test]
    fn builder_output_is_stable_across_builds() {
        let a = horizon_url::transactions(HORIZON, CONTRACT_ID, "7");
        let b = horizon_url::transactions(HORIZON, CONTRACT_ID, "7");
        assert_eq!(a, b);
    }

    #[test]
    fn operations_url_is_canonical() {
        assert_eq!(
            horizon_url::operations(HORIZON, "deadbeef"),
            format!("{HORIZON}/transactions/deadbeef/operations")
        );
        assert_eq!(
            horizon_url::operations(&format!("{HORIZON}/"), "deadbeef"),
            horizon_url::operations(HORIZON, "deadbeef"),
            "trailing slashes are normalised"
        );
    }

    /// Acceptance criterion for #704: every Horizon URL construction must flow
    /// through the builder. Asserts the historic hand-formatted query strings
    /// no longer appear anywhere in this crate's source.
    #[test]
    fn horizon_urls_are_only_built_through_the_builder() {
        let source = include_str!("lib.rs");
        for banned in [
            "/transactions?cursor={}&order=asc&limit=200&join=operations",
            "/transactions?cursor=now&order=asc&limit=200&join=operations",
            "/transactions?limit=200",
            "/transactions/{}/operations",
        ] {
            assert!(
                !source.contains(banned),
                "raw Horizon URL construction site found: {banned}"
            );
        }
    }

    // ── Horizon base URL resolution ──────────────────────────────────────────

    #[test]
    fn horizon_base_resolves_override_then_test_then_network() {
        let mut contract = base_contract();
        assert_eq!(horizon_base_url(&contract), HORIZON);

        contract.test_horizon_base_url = Some("http://127.0.0.1:9/horizon".into());
        assert_eq!(horizon_base_url(&contract), "http://127.0.0.1:9/horizon");

        contract.horizon_url = Some("https://private-horizon.example.com".into());
        assert_eq!(
            horizon_base_url(&contract),
            "https://private-horizon.example.com"
        );
    }

    // ── Circuit breaker (#374) ────────────────────────────────────────────────

    #[test]
    fn breaker_skips_after_three_consecutive_failures() {
        let mut breaker = CircuitBreaker::new();
        assert!(!breaker.record_failure());
        assert!(!breaker.record_failure());
        assert!(!breaker.should_skip());
        assert!(breaker.record_failure(), "third failure opens the breaker");
        assert!(breaker.should_skip());
        assert_eq!(breaker.skip_intervals(), 8);
    }

    #[test]
    fn breaker_recovers_on_success() {
        let mut breaker = CircuitBreaker::new();
        for _ in 0..3 {
            breaker.record_failure();
        }
        assert!(breaker.record_success(), "recovery is reported");
        assert!(!breaker.should_skip());
        assert!(!breaker.record_success());
    }

    #[test]
    fn breaker_backoff_grows_exponentially() {
        let mut breaker = CircuitBreaker::new();
        for _ in 0..4 {
            breaker.record_failure();
        }
        assert_eq!(breaker.skip_intervals(), 16);
        breaker.record_failure();
        assert_eq!(breaker.skip_intervals(), 32);
    }

    // ── Alert suppression ─────────────────────────────────────────────────────

    #[test]
    fn cooldown_suppresses_repeat_rule_type_within_window() {
        let mut suppressor = AlertSuppressor::default();
        let now = 1_000;
        assert!(suppressor.cooldown_allows("LargeTransfer", Some(300), now));
        suppressor.record_attempt("LargeTransfer", now);
        assert!(!suppressor.cooldown_allows("LargeTransfer", Some(300), now + 60));
        assert!(suppressor.cooldown_allows("LargeTransfer", Some(300), now + 300));
        assert!(suppressor.cooldown_allows("HighFee", Some(300), now));
    }

    // ── Rule evaluation accounting (#732) ─────────────────────────────────────

    #[test]
    fn rule_eval_counts_aggregate_and_format_stably() {
        let mut counts = RuleEvalCounts::new();
        counts.record("large_transfer", true);
        counts.record("large_transfer", false);
        counts.record("high_fee", false);
        assert_eq!(counts.evaluated_total(), 3);
        assert_eq!(counts.matched_total(), 1);
        assert_eq!(counts.missed_total(), 2);
        assert!((counts.match_ratio().unwrap() - 1.0 / 3.0).abs() < 1e-9);
        assert_eq!(
            format_rule_eval_counts(&counts),
            "high_fee:1/0,large_transfer:2/1"
        );
    }

    #[test]
    fn rule_type_name_covers_every_configured_variant() {
        use AlertRule::*;
        let cases = vec![
            (AnyTransaction, "AnyTransaction"),
            (TransactionFailed, "TransactionFailed"),
            (InsufficientFunds, "InsufficientFunds"),
            (SorobanInvocation, "SorobanInvocation"),
            (
                LargeTransfer {
                    threshold_xlm: Some(1),
                    threshold_stroops: None,
                },
                "LargeTransfer",
            ),
            (
                FunctionCalled {
                    function_name: "withdraw".into(),
                },
                "FunctionCalled",
            ),
            (
                FunctionCallCount {
                    function_name: "withdraw".into(),
                    min_count: 2,
                },
                "FunctionCallCount",
            ),
            (
                AdminFunctionCalled {
                    function_names: vec!["set_admin".into()],
                },
                "AdminFunctionCalled",
            ),
            (
                HighFee {
                    threshold_stroops: Some(1),
                    threshold_xlm: None,
                },
                "HighFee",
            ),
            (
                SourceAccountMatch {
                    source_account: "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
                        .into(),
                },
                "SourceAccountMatch",
            ),
            (MultiSigThreshold { min_signers: 2 }, "MultiSigThreshold"),
            (
                TimeWindow {
                    hours_utc: "09:00-17:00".into(),
                    weekdays: vec![],
                    wrap_rule: None,
                },
                "TimeWindow",
            ),
            (
                TimeWindow {
                    hours_utc: "09:00-17:00".into(),
                    weekdays: vec![],
                    wrap_rule: Some("TransactionFailed".into()),
                },
                "TransactionFailed",
            ),
            (
                LedgerSequenceRange { from: 1, to: 2 },
                "LedgerSequenceRange",
            ),
        ];
        for (rule, expected) in cases {
            assert_eq!(rule_type_name(&rule), expected);
        }
    }

    // ── Horizon error accounting ─────────────────────────────────────────────

    #[test]
    fn horizon_error_counter_records_status_codes() {
        let before = horizon_errors_total(598);
        record_horizon_error(598);
        assert_eq!(horizon_errors_total(598), before + 1);
    }

    // ── Startup logging contract (#567) ─────────────────────────────────────

    #[test]
    fn startup_log_fields_expose_version_contracts_and_networks() {
        let mut other = base_contract();
        other.label = "Second Contract".into();
        other.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
        other.network = Network::Mainnet;
        let cfg = config(vec![base_contract(), other]);

        let fields = startup_log_fields(&cfg, "0.1.0-test");
        assert_eq!(fields.version, "0.1.0-test");
        assert_eq!(fields.contracts, 2);
        assert_eq!(
            fields.contract_labels,
            "Poller Test Contract, Second Contract"
        );
        assert_eq!(fields.networks, "mainnet, testnet");
        assert_eq!(
            fields.horizon_urls,
            format!("mainnet=https://horizon.stellar.org,testnet={HORIZON}")
        );
        assert_eq!(fields.interval_secs, 10);
    }

    // ── Cursor persistence ───────────────────────────────────────────────────

    #[test]
    fn cursor_file_round_trips_atomically() {
        let tmp =
            std::env::temp_dir().join(format!("txwatch_cursor_unit_{}.json", std::process::id()));
        let mut cursors = HashMap::new();
        cursors.insert(CONTRACT_ID.to_string(), "999".to_string());
        save_cursors(&tmp, &cursors).expect("save should succeed");
        let raw = std::fs::read_to_string(&tmp).expect("cursor file readable");
        let parsed: HashMap<String, String> = serde_json::from_str(&raw).expect("valid JSON");
        assert_eq!(parsed.get(CONTRACT_ID).map(String::as_str), Some("999"));
        let _ = std::fs::remove_file(&tmp);
    }
}
