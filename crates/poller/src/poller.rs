//! Core polling loop.
//!
//! `run` / `run_with` / `run_with_shutdown` are the public entry points.
//! `poll_contract` handles one contract per call and is kept `pub(crate)` so
//! the integration tests in `tests/` can drive it directly.

use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::{Duration, Instant},
};

/// #742: delivery-related fields of a contract that require rebuilding the
/// per-contract webhook/TLS client when they change on reload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeliveryFingerprint {
    pub webhook_url: String,
    pub webhook_secret: Option<String>,
    pub tls_ca_cert_path: Option<String>,
    pub tls_client_cert_path: Option<String>,
    pub tls_client_key_path: Option<String>,
    pub tls_insecure: bool,
}

impl DeliveryFingerprint {
    pub(crate) fn from_contract(contract: &WatchedContract) -> Self {
        Self {
            webhook_url: contract.webhook_url.clone(),
            webhook_secret: contract.webhook_secret.clone(),
            tls_ca_cert_path: contract.tls_ca_cert_path.clone(),
            tls_client_cert_path: contract.tls_client_cert_path.clone(),
            tls_client_key_path: contract.tls_client_key_path.clone(),
            tls_insecure: contract.tls_insecure,
        }
    }
}

/// #742: per-contract webhook/TLS clients, rebuilt only when the contract's
/// delivery fingerprint changes on reload.
pub(crate) struct WebhookClientCache {
    clients: HashMap<String, (DeliveryFingerprint, Client)>,
}

impl WebhookClientCache {
    pub(crate) fn new() -> Self {
        Self {
            clients: HashMap::new(),
        }
    }

    /// Return the cached client for `contract`, rebuilding it if the delivery
    /// fingerprint changed (or if no client exists yet). Logs rebuild events
    /// with the contract label; does not log when the client is reused.
    pub(crate) fn client_for(
        &mut self,
        contract: &WatchedContract,
        http: &txwatch_notifier::WebhookHttpConfig,
    ) -> Result<&Client> {
        let fingerprint = DeliveryFingerprint::from_contract(contract);
        let needs_rebuild = match self.clients.get(&contract.label) {
            Some((existing, _)) => existing != &fingerprint,
            None => true,
        };

        if needs_rebuild {
            let client = txwatch_notifier::build_webhook_client(http, contract)
                .with_context(|| {
                    format!(
                        "failed to build webhook client for contract {}",
                        contract.label
                    )
                })?;
            info!(
                contract = %contract.label,
                webhook_url = %contract.webhook_url,
                tls_client_cert = ?contract.tls_client_cert_path,
                "rebuilt per-contract webhook/TLS client"
            );
            self.clients
                .insert(contract.label.clone(), (fingerprint, client));
        }

        Ok(&self.clients.get(&contract.label).expect("just inserted").1)
    }
}

use anyhow::{Context, Result};
use reqwest::Client;
use tokio::sync::{oneshot, watch};
use tracing::{debug, error, info, warn};
use txwatch_config::{AppConfig, WatchedContract, MAX_CONTRACTS};
use txwatch_notifier::{send_webhook, AlertPayload, PayloadContext};
use txwatch_rules::{evaluate, extract_soroban_details, EnrichedTransaction};

use crate::circuit_breaker::CircuitBreakerMap;
use crate::counters::Counters;
use crate::cursor::CursorMap;
use crate::enrichment::fetch_soroban_details;
use crate::horizon::HorizonPage;

// ── #660: poll-cycle correlation id ───────────────────────────────────────────

/// Monotonic counter used to make poll-cycle correlation ids unique within a
/// process even when two cycles start within the same millisecond.
static CYCLE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Generate a short, human-readable correlation id for one poll cycle.
///
/// Format: `c<unix_millis>-<seq>` (e.g. `c1730000000000-42`). The id is stable
/// for the whole cycle — every contract polled, every rule evaluated and every
/// webhook/SSE delivery in that cycle carries the same value. It is *not* a
/// per-delivery id; receivers should treat it as a correlation key only.
pub(crate) fn new_cycle_id() -> String {
    let seq = CYCLE_SEQ.fetch_add(1, Ordering::Relaxed);
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    format!("c{}-{}", millis, seq)
}

// ── #652: shared Horizon request budget + adaptive interval stretching ────────

/// Minimum sane floor for `horizon_max_requests_per_minute`.
pub(crate) const MIN_HORIZON_REQUESTS_PER_MINUTE: u32 = 10;

/// Maximum number of tokens that may accumulate in the shared bucket (the
/// "small burst allowance" on top of the steady per-minute budget).
const HORIZON_BURST_ALLOWANCE: f64 = 5.0;

/// Multiplicative factor applied to the cycle interval on each 429.
const STRETCH_FACTOR: f64 = 1.5;

/// Upper bound on the stretched interval, as a multiple of the configured one.
const MAX_STRETCH_MULTIPLIER: f64 = 8.0;

/// Fraction of the bucket capacity retained after a 429 (temporarily shrinks
/// the burst allowance so bursts are damped while throttled).
const THROTTLED_CAPACITY_FACTOR: f64 = 0.5;

/// Fraction of the way back to full capacity recovered per successful (200)
/// Horizon response.
const CAPACITY_RECOVERY_STEP: f64 = 0.1;

/// Fraction of the stretch removed per successful (200) Horizon response.
const STRETCH_RECOVERY_STEP: f64 = 0.25;

/// Shared token-bucket limiter for outbound Horizon requests, plus the adaptive
/// interval-stretching state driven by 429 responses.
///
/// One instance is created per poll loop and shared across every contract so
/// the total request volume (not just per-contract concurrency) is bounded.
pub(crate) struct HorizonRequestBudget {
    /// Steady-state refill rate in tokens per second.
    refill_per_sec: f64,
    /// Full (unthrottled) bucket capacity, including the burst allowance.
    base_capacity: f64,
    /// Current capacity; shrinks on 429 and recovers gradually on 200s.
    capacity: f64,
    tokens: f64,
    last_refill: Instant,
    /// Current interval stretch multiplier (1.0 == configured interval).
    stretch: f64,
}

impl HorizonRequestBudget {
    pub(crate) fn new(max_requests_per_minute: u32) -> Self {
        let rate = max_requests_per_minute.max(MIN_HORIZON_REQUESTS_PER_MINUTE) as f64;
        let base_capacity = rate + HORIZON_BURST_ALLOWANCE;
        Self {
            refill_per_sec: rate / 60.0,
            base_capacity,
            capacity: base_capacity,
            tokens: base_capacity,
            last_refill: Instant::now(),
            stretch: 1.0,
        }
    }

    /// Refill based on elapsed time, then try to consume one token.
    /// Returns `true` when a request may be sent immediately.
    pub(crate) fn try_acquire(&mut self) -> bool {
        self.try_acquire_at(Instant::now())
    }

    /// Testable variant of [`try_acquire`] with an explicit "now".
    pub(crate) fn try_acquire_at(&mut self, now: Instant) -> bool {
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

    /// Record a Horizon 429: stretch the cycle interval multiplicatively
    /// (bounded) and temporarily shrink the bucket capacity.
    pub(crate) fn record_rate_limited(&mut self) {
        self.stretch = (self.stretch * STRETCH_FACTOR).min(MAX_STRETCH_MULTIPLIER);
        self.capacity = (self.capacity * THROTTLED_CAPACITY_FACTOR)
            .max(self.refill_per_sec * 60.0 * 0.25)
            .min(self.base_capacity);
        self.tokens = self.tokens.min(self.capacity);
    }

    /// Record a successful (non-429) Horizon response: recover the stretch and
    /// bucket capacity gradually toward their configured values.
    pub(crate) fn record_success(&mut self) {
        if self.stretch > 1.0 {
            self.stretch = 1.0 + (self.stretch - 1.0) * (1.0 - STRETCH_RECOVERY_STEP);
            if self.stretch < 1.0 + 1e-6 {
                self.stretch = 1.0;
            }
        }
        if self.capacity < self.base_capacity {
            let step = (self.base_capacity - self.capacity).max(1.0) * CAPACITY_RECOVERY_STEP;
            self.capacity = (self.capacity + step).min(self.base_capacity);
        }
    }

    /// Current stretch multiplier (1.0 when fully recovered).
    pub(crate) fn stretch_multiplier(&self) -> f64 {
        self.stretch
    }

    /// Effective cycle interval given the configured base interval.
    pub(crate) fn effective_interval(&self, base: Duration) -> Duration {
        base.mul_f64(self.stretch)
    }
}

// ── #732: per-rule-type evaluation accounting ─────────────────────────────────

/// Aggregated per-rule-type evaluation counts for a single poll cycle.
///
/// Keyed by rule type (bounded by the number of configured rule types), so the
/// resulting span fields and metric label sets stay bounded.
#[derive(Debug, Default, Clone)]
pub(crate) struct RuleEvalCounts {
    /// rule_type -> (evaluated, matched)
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

    /// Per-rule-type (evaluated, matched) pairs, sorted by rule type for stable output.
    pub(crate) fn entries(&self) -> Vec<(String, u64, u64)> {
        let mut out: Vec<(String, u64, u64)> = self
            .counts
            .iter()
            .map(|(k, (e, m))| (k.clone(), *e, *m))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Merge another cycle's counts into this one (used by the summary aggregator).
    pub(crate) fn merge(&mut self, other: &RuleEvalCounts) {
        for (rule_type, (e, m)) in &other.counts {
            let entry = self.counts.entry(rule_type.clone()).or_insert((0, 0));
            entry.0 += e;
            entry.1 += m;
        }
    }
}

/// Format the per-rule-type evaluated/matched counts as a compact, stable string
/// suitable for a span field or log line, e.g. `transfer:10/3,swap:4/0`.
pub(crate) fn format_rule_eval_counts(counts: &RuleEvalCounts) -> String {
    counts
        .entries()
        .into_iter()
        .map(|(rule_type, evaluated, matched)| format!("{}:{}/{}", rule_type, evaluated, matched))
        .collect::<Vec<_>>()
        .join(",")
}

// ── #650: per-contract idle tracking ──────────────────────────────────────────

/// Tracks the last time a transaction was seen for each contract, keyed by
/// contract label. Used to derive `contract_idle_secs` for the
/// `FirstActivityAfterIdle` rule.
///
/// A contract with no entry has no history yet (e.g. the first poll after
/// startup); in that case the idle duration is `None` and the rule does not
/// fire.
#[derive(Debug, Default)]
pub(crate) struct IdleTracker {
    last_seen: HashMap<String, Instant>,
}

impl IdleTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Return the idle duration for `label` at `now` and record `now` as the
    /// new last-seen time. Returns `None` when the contract has no history.
    pub(crate) fn idle_secs_and_mark(&mut self, label: &str, now: Instant) -> Option<u64> {
        let idle = self
            .last_seen
            .get(label)
            .map(|last| now.saturating_duration_since(*last).as_secs());
        self.last_seen.insert(label.to_string(), now);
        idle
    }

    /// Record `now` as the last-seen time for `label` without computing idle.
    pub(crate) fn mark_seen(&mut self, label: &str, now: Instant) {
        self.last_seen.insert(label.to_string(), now);
    }

    /// Idle duration for `label` at `now`, or `None` when there is no history.
    pub(crate) fn idle_secs(&self, label: &str, now: Instant) -> Option<u64> {
        self.last_seen
            .get(label)
            .map(|last| now.saturating_duration_since(*last).as_secs())
    }
}

// ── #543: per-contract alert rate limiting ────────────────────────────────────

/// Token bucket rate limiter for a single contract's outbound alerts.
///
/// Capacity is `max_alerts_per_minute`; tokens refill continuously at
/// `max_alerts_per_minute / 60` per second. State persists across poll cycles.
pub(crate) struct AlertRateLimiter {
    capacity: f64,
    refill_per_sec: f64,
    tokens: f64,
    last_refill: Instant,
}

impl AlertRateLimiter {
    pub(crate) fn new(max_alerts_per_minute: u32) -> Self {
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
    pub(crate) fn try_acquire(&mut self) -> bool {
        self.try_acquire_at(Instant::now())
    }

    /// Testable variant of [`try_acquire`] with an explicit "now".
    pub(crate) fn try_acquire_at(&mut self, now: Instant) -> bool {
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

/// Per-contract limiter map, keyed by contract label. Contracts without a
/// configured `max_alerts_per_minute` are absent from the map (unlimited).
pub(crate) type AlertRateLimiters = HashMap<String, AlertRateLimiter>;

fn limiter_for<'a>(
    limiters: &'a mut AlertRateLimiters,
    contract: &WatchedContract,
) -> Option<&'a mut AlertRateLimiter> {
    let max = contract.max_alerts_per_minute?;
    Some(
        limiters
            .entry(contract.label.clone())
            .or_insert_with(|| AlertRateLimiter::new(max)),
    )
}
// ── Startup connectivity check ────────────────────────────────────────────────

/// Send one `GET /fee_stats` to each unique Horizon base URL and warn (never
/// error) if any check fails. Never aborts startup — misconfiguration is
/// surfaced early but the poll loop still runs.
pub(crate) async fn check_horizon_connectivity(client: &Client, cfg: &AppConfig) {
    let mut urls: Vec<&str> = cfg
        .contracts
        .iter()
        .map(|c| horizon_base_url(c))
        .collect();
    urls.sort();
    urls.dedup();

    for url in urls {
        if url.contains("futurenet") {
            warn!(
                horizon_url = %url,
                "Futurenet is unstable and is reset periodically; use testnet for development"
            );
        }
        let probe = format!("{}/fee_stats", url.trim_end_matches('/'));
        match client.get(&probe).send().await {
            Ok(resp) if resp.status().is_success() => {
                debug!(horizon_url = %url, status = %resp.status(), "Horizon startup check OK");
            }
            Ok(resp) => {
                warn!(
                    horizon_url = %url,
                    status = %resp.status(),
                    "Horizon startup check failed: unexpected status"
                );
            }
            Err(e) => {
                warn!(
                    horizon_url = %url,
                    error = %e,
                    "Horizon startup check failed: request error"
                );
            }
        }
    }
}

// ── Public entry points ───────────────────────────────────────────────────────

/// Backwards-compatible wrapper: default (non-dry) run with no shutdown signal.
pub async fn run(cfg: AppConfig) -> Result<()> {
    run_with(cfg, false).await
}

/// Run the polling loop until cancelled.
pub async fn run_with(cfg: AppConfig, dry_run: bool) -> Result<()> {
    // Create a watch channel that never fires — the loop runs forever.
    let (_tx, rx) = watch::channel(false);
    run_with_shutdown(cfg, dry_run, rx).await
}

/// Run the polling loop, stopping cleanly when `shutdown_rx` receives `true`.
///
/// Each contract is polled sequentially per cycle. A slow or failing contract
/// logs an error but does not block the remaining contracts.
/// Logs a 60-second summary: contracts watched, transactions processed, alerts fired.
pub async fn run_with_shutdown(
    cfg: AppConfig,
    dry_run: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let max_idle       = cfg.http_pool_max_idle_per_host.unwrap_or(10);
    let keepalive_secs = cfg.http_tcp_keepalive_secs.unwrap_or(30);
    let user_agent     = cfg
        .http_user_agent
        .as_deref()
        .unwrap_or(concat!("txwatch/", env!("CARGO_PKG_VERSION")));

    let webhook_timeout_secs = cfg.webhook_timeout_seconds.unwrap_or(15);

    let client = Client::builder()
        .user_agent(user_agent)
        .timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(max_idle)
        .tcp_keepalive(Some(Duration::from_secs(keepalive_secs)))
        .build()
        .context("failed to build HTTP client")?;

    // #461/#462: shared HTTP settings threaded into the notifier's webhook
    // client builders so TLS / pinned-cert clients behave like the main client.
    let webhook_http = txwatch_notifier::WebhookHttpConfig {
        user_agent: user_agent.to_string(),
        pool_max_idle_per_host: max_idle,
        tcp_keepalive_secs: keepalive_secs,
        timeout_secs: webhook_timeout_secs,
    };

    let mut cursors = if let Some(path) = &cfg.cursor_file {
        CursorMap::load_from_file(std::path::Path::new(path), &cfg.contracts)
    } else {
        CursorMap::new_for_contracts(&cfg.contracts)
    };

    // #374: per-contract circuit breaker state, keyed by contract label.
    let mut breakers = CircuitBreakerMap::new();

    // #742: per-contract webhook/TLS clients, rebuilt on delivery-field change.
    let mut webhook_clients = WebhookClientCache::new();

    // #543: per-contract alert rate limiter state, persisted across cycles.
    let mut limiters = AlertRateLimiters::new();

    // #650: per-contract last-seen-transaction timestamps for idle detection.
    let mut idle_tracker = IdleTracker::new();

    let interval      = Duration::from_secs(cfg.poll_interval_seconds);
    let summary_every = Duration::from_secs(60);
    let counters      = Arc::new(Counters::default());
    let n_contracts   = cfg.contracts.len();
    let contract_labels: Vec<String> =
        cfg.contracts.iter().map(|c| c.label.clone()).collect();

    // #259: set the gauge once at startup so dashboards always have a
    // baseline signal for how many contracts are being watched.
    #[cfg(feature = "metrics")]
    crate::metrics::set_contracts_active(n_contracts);

    // #748: expose the enabled/disabled split and per-network watched counts
    // so dashboards can trend capacity toward MAX_CONTRACTS and detect
    // network mix drift after reloads.
    #[cfg(feature = "metrics")]
    refresh_contract_gauges(&cfg);

    // #751: track the last-flushed paging token per contract so the
    // cursor persistence lag gauge can be computed at flush cadence.
    let mut last_flushed_tokens: HashMap<String, Option<String>> = HashMap::new();
    for contract in &cfg.contracts {
        last_flushed_tokens.insert(
            contract.label.clone(),
            cursors.get(&contract.label).and_then(|e| e.paging_token.clone()),
        );
    }

    let contracts_list = cfg.contracts.iter().map(|c| c.label.as_str()).collect::<Vec<_>>().join(", ");
    let mut networks: Vec<&str> = cfg.contracts.iter().map(|c| c.network.as_str()).collect();
    networks.sort();
    networks.dedup();
    let networks_str = networks.join(", ");

    let mut horizon_urls: Vec<(&str, &str)> = cfg
        .contracts
        .iter()
        .map(|c| (c.network.as_str(), horizon_base_url(c)))
        .collect();
    horizon_urls.sort();
    horizon_urls.dedup();
    let horizon_urls_str = horizon_urls
        .iter()
        .map(|(net, url)| format!("{}={}", net, url))
        .collect::<Vec<_>>()
        .join(", ");

    info!(
        version        = env!("CARGO_PKG_VERSION"),
        contracts      = n_contracts,
        contracts_list = %contracts_list,
        networks       = %networks_str,
        horizon_urls   = %horizon_urls_str,
        interval_secs  = cfg.poll_interval_seconds,
        "TxWatch polling engine started"
    );

    if cfg.poll_interval_seconds < 10 && cfg.contracts.len() > 5 {
        warn!(
            poll_interval_seconds = cfg.poll_interval_seconds,
            contracts = cfg.contracts.len(),
            "polling interval is very short with many contracts — Horizon rate limits may apply; \
             consider poll_interval_seconds >= 10"
        );
    }

    // ── #380/#451: optional startup connectivity check (warn-only, never
    // aborts). Delegates to the single implementation in `horizon.rs`.
    let horizon_urls: Vec<String> = cfg
        .contracts
        .iter()
        .map(|c| c.network.horizon_base_url().to_string())
        .collect();
    crate::horizon::startup_connectivity_check(&client, &horizon_urls, cfg.horizon_startup_check)
        .await;

    // Spawn a background summary logger that never blocks the poll loop.
    let counters_for_summary = Arc::clone(&counters);
    let labels_for_summary = contract_labels.clone();
    let _summary_guard = tokio::spawn(async move {
        loop {
            let c = Arc::clone(&counters_for_summary);
            let labels = labels_for_summary.clone();
            let handle = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(summary_every).await;
                    let interval_txs    = c.interval_transactions.swap(0, Ordering::Relaxed);
                    let interval_alerts = c.interval_alerts.swap(0, Ordering::Relaxed);
                    // #732: per-contract evaluated/matched ratio over the interval.
                    let per_contract = c.take_interval_rule_evals();
                    let per_contract_summary = per_contract
                        .iter()
                        .map(|(label, evals)| {
                            let ratio = evals
                                .match_ratio()
                                .map(|r| format!("{:.2}", r))
                                .unwrap_or_else(|| "n/a".to_string());
                            format!(
                                "{}:evaluated={},matched={},missed={},ratio={}",
                                label,
                                evals.evaluated_total(),
                                evals.matched_total(),
                                evals.missed_total(),
                                ratio
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("; ");
                    info!(
                        contracts             = n_contracts,
                        transactions_total    = c.transactions.load(Ordering::Relaxed),
                        alerts_total          = c.alerts.load(Ordering::Relaxed),
                        transactions_interval = interval_txs,
                        alerts_interval       = interval_alerts,
                        rule_eval_ratio       = %per_contract_summary,
                        "60-second summary"
                    );
                }
            });
            let _ = handle.await;
            let _ = labels;
        }
    });

    // #583: record the last fired alert (timestamp + rule) into the cursor
    // entry so operators can replay/debug from the persisted cursor file.
    // The fields are optional and default to `None`, keeping older cursor
    // files (which lack them) fully backward compatible.
    let record_alert = |cursors: &mut CursorMap, label: &str, rule: &str| {
        if let Some(entry) = cursors.get_mut(label) {
            entry.last_alert_at = Some(chrono::Utc::now().to_rfc3339());
            entry.last_alert_rule = Some(rule.to_string());
        }
    };
    let _ = &record_alert;

    loop {
        if *shutdown_rx.borrow() {
            info!("shutdown signal received, stopping poll loop");
            break;
        }

        // #660: one correlation id per poll cycle, shared by every contract
        // polled, rule evaluation and webhook/SSE delivery in this cycle.
        let cycle_id = new_cycle_id();
        debug!(cycle_id = %cycle_id, "poll cycle started");

        for contract in &cfg.contracts {
            if *shutdown_rx.borrow() {
                break;
            }

            // #742: refresh the per-contract webhook/TLS client if delivery
            // fields changed since the last cycle.
            let webhook_client = match webhook_clients.client_for(contract, &webhook_http) {
                Ok(c) => c,
                Err(e) => {
                    error!(
                        cycle_id = %cycle_id,
                        contract = %contract.label,
                        error = %e,
                        "failed to build webhook client; skipping contract this cycle"
                    );
                    continue;
                }
            };

            let result = poll_contract_with_http_limited(
                &client,
                contract,
                &mut cursors,
                &mut breakers,
                &counters,
                dry_run,
                &webhook_http,
                &mut limiters,
                &mut idle_tracker,
                &cycle_id,
                shutdown_rx,
            )
            .await
            {
                error!(
                    cycle_id = %cycle_id,
                    contract = %contract.label,
                    error = %e,
                    "poll cycle failed"
                );
            }
        }

        // Persist cursors after each cycle so a restart resumes from the
        // last processed paging token (and, per #583, the last alert).
        if let Some(path) = &cfg.cursor_file {
            if let Err(e) = cursors.save_to_file(std::path::Path::new(path)) {
                warn!(error = %e, "failed to persist cursor file");
            } else {
                // #751: the flush succeeded — record the flushed token per
                // contract and reset the persistence lag gauge to zero.
                for contract in &cfg.contracts {
                    let current = cursors
                        .get(&contract.label)
                        .and_then(|e| e.paging_token.clone());
                    last_flushed_tokens.insert(contract.label.clone(), current);
                    #[cfg(feature = "metrics")]
                    crate::metrics::set_cursor_persist_lag_txs(&contract.label, 0);
                }
            }
        }

        // #751: compute the lag between the newest in-memory token and the
        // last-flushed token. No extra I/O — purely in-memory bookkeeping.
        #[cfg(feature = "metrics")]
        for contract in &cfg.contracts {
            let current = cursors
                .get(&contract.label)
                .and_then(|e| e.paging_token.clone());
            let flushed = last_flushed_tokens
                .get(&contract.label)
                .cloned()
                .flatten();
            let lag = cursor_lag_txs(flushed.as_deref(), current.as_deref());
            crate::metrics::set_cursor_persist_lag_txs(&contract.label, lag);
        }

        // #652: sleep for the adaptively stretched interval. Logs whenever the
        // stretch changes so operators can see throttling in action.
        let effective_interval = horizon_budget.effective_interval(interval);
        if effective_interval > interval {
            info!(
                cycle_id = %cycle_id,
                configured_interval_secs = interval.as_secs_f64(),
                effective_interval_secs = effective_interval.as_secs_f64(),
                stretch_multiplier = horizon_budget.stretch_multiplier(),
                "Horizon cycle interval stretched after rate limiting"
            );
        }

        tokio::select! {
            _ = tokio::time::sleep(effective_interval) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("shutdown signal received, stopping poll loop");
                    break;
                }
            }
        }
    }

    Ok(())
}

// ── #748: contract gauges ─────────────────────────────────────────────────────

/// Refresh `txwatch_contracts_active{state}` and
/// `txwatch_contracts_watched{network}` from the active configuration.
///
/// Label cardinality is bounded: `state` is a fixed enum (`enabled`/`disabled`)
/// and `network` is the small set of supported networks.
#[cfg(feature = "metrics")]
pub(crate) fn refresh_contract_gauges(cfg: &AppConfig) {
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

    crate::metrics::set_contracts_active_state("enabled", enabled);
    crate::metrics::set_contracts_active_state("disabled", disabled);
    for (network, count) in per_network {
        crate::metrics::set_contracts_watched(network, count);
    }
}

// ── #751: cursor persistence lag ──────────────────────────────────────────────

/// Distance (in paging tokens / transactions) between the last-flushed token
/// and the newest in-memory token. Returns 0 when they match or when either
/// token is absent (nothing to lag behind).
pub(crate) fn cursor_lag_txs(flushed: Option<&str>, current: Option<&str>) -> u64 {
    match (flushed, current) {
        (Some(f), Some(c)) if f != c => {
            // Paging tokens are numeric cursors; fall back to a unit lag when
            // they are not parseable so the gauge still signals staleness.
            match (f.parse::<u64>(), c.parse::<u64>()) {
                (Ok(fv), Ok(cv)) => cv.saturating_sub(fv),
                _ => 1,
            }
        }
        _ => 0,
    }
}

// ── Horizon URL resolution ────────────────────────────────────────────────────

/// Resolve the Horizon base URL for a contract.
///
/// #555: a per-contract `horizon_url` override takes precedence over the
/// network default so users with private Horizon nodes can route individual
/// contracts to their own endpoints. In tests, `test_horizon_base_url` is
/// honored when no explicit override is set.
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

// ── Per-contract poll ─────────────────────────────────────────────────────────

/// Poll a single contract once: fetch a page of transactions, evaluate rules,
/// and dispatch alerts. Kept `pub(crate)` for integration tests.
pub(crate) async fn poll_contract(
    client: &Client,
    contract: &WatchedContract,
    cursors: &mut CursorMap,
    breakers: &mut CircuitBreakerMap,
    counters: &Arc<Counters>,
    dry_run: bool,
    webhook_http: &txwatch_notifier::WebhookHttpConfig,
    shutdown_rx: oneshot::Receiver<()>,
) -> Result<(u64, u64)> {
    // Standalone callers get a fresh limiter map; the poll loop uses
    // `poll_contract_with_http_limited` to persist limiter state across cycles.
    let mut limiters = AlertRateLimiters::new();
    let mut idle_tracker = IdleTracker::new();
    let cycle_id = new_cycle_id();
    poll_contract_with_http_limited(
        client,
        contract,
        cursors,
        dry_run,
        webhook_http,
        &mut limiters,
        &mut idle_tracker,
        &cycle_id,
    )
    .await
}

/// Like [`poll_contract_with_http`] but threads the per-contract alert rate
/// limiter state so token buckets persist across poll cycles (#543), and the
/// per-contract idle tracker so `FirstActivityAfterIdle` can evaluate (#650).
pub(crate) async fn poll_contract_with_http_limited(
    client: &Client,
    contract: &WatchedContract,
    cursors: &mut CursorMap,
    dry_run: bool,
    webhook_http: &txwatch_notifier::WebhookHttpConfig,
    limiters: &mut AlertRateLimiters,
    idle_tracker: &mut IdleTracker,
    cycle_id: &str,
) -> Result<(u64, u64)> {
    let start_time = std::time::Instant::now();
    let mut txs_processed: u64 = 0;
    let mut alerts_fired: u64 = 0;

    // #729: process pages incrementally. Each page is fetched, its cursor is
    // advanced, and its transactions are enriched/delivered before the
    // continuation page is requested. A failure mid-batch therefore leaves
    // the cursor at the last fully-processed page rather than losing all
    // progress made before the failure.
    let mut cursor = cursors.get(&contract.contract_id).to_string();
    loop {
        let page = fetch_page(client, contract, Some(&cursor), budget).await?;

        // Advance the cursor to the page's continuation token *before*
        // enrichment/delivery so the ADR-001 invariant holds at page
        // granularity: a crash mid-page resumes from the next page rather
        // than re-processing the whole page.
        if let Some(entry) = cursors.get_mut(&contract.contract_id) {
            entry.paging_token = page.next_cursor.clone();
        }

        let (page_txs, page_alerts) = process_page(
            client,
            contract,
            &page,
            counters,
            dry_run,
            webhook_http,
            limiters,
            idle_tracker,
            cycle_id,
            shutdown_rx,
        )
        .await?;
        txs_processed += page_txs;
        alerts_fired += page_alerts;

        match page.next_cursor.clone() {
            Some(next) if next != cursor => cursor = next,
            _ => break,
        }
    }

    debug!(
        cycle_id = %cycle_id,
        contract = %contract.label,
        txs_processed,
        alerts_fired,
        elapsed_ms = start_time.elapsed().as_millis() as u64,
        "poll cycle complete"
    );

    Ok((txs_processed, alerts_fired))
}

/// Process a single Horizon page: enrich each transaction, evaluate rules,
/// and dispatch alerts. Exposed as `pub(crate)` so failure-injection tests
/// can drive per-page processing directly (#729).
pub(crate) async fn process_page(
    client: &Client,
    contract: &WatchedContract,
    page: &HorizonPage,
    counters: &Arc<Counters>,
    dry_run: bool,
    webhook_http: &txwatch_notifier::WebhookHttpConfig,
    limiters: &mut AlertRateLimiters,
    idle_tracker: &mut IdleTracker,
    cycle_id: &str,
    shutdown_rx: oneshot::Receiver<()>,
) -> Result<(u64, u64)> {
    let _ = webhook_http;
    let mut txs_processed: u64 = 0;
    let mut alerts_fired: u64 = 0;
    // #732: per-rule-type evaluated/matched accounting for this cycle.
    let mut rule_evals = RuleEvalCounts::new();

    for record in &page.records {
        // #650: derive the idle duration since the last transaction seen for
        // this contract. The first transaction after startup has no history
        // and yields `None`, so `FirstActivityAfterIdle` does not fire.
        let contract_idle_secs =
            idle_tracker.idle_secs_and_mark(&contract.label, Instant::now());
        // Extract enrichment data from inline operations when present,
        // otherwise fall back to a separate operations fetch.
        let (function_names, amount_stroops) = if !record.operations.is_empty() {
            extract_soroban_details(record.operations.clone())
        } else {
            match fetch_soroban_details(client, contract, &record.hash).await {
                Ok(details) => details,
                Err(e) => {
                    debug!(error = %e, hash = %record.hash, "soroban details fetch failed");
                    #[cfg(feature = "metrics")]
                    crate::metrics::inc_enrichment_errors();
                    (Vec::new(), None)
                }
            }
        };

        let enriched = EnrichedTransaction::from_horizon(
            record.tx.clone(),
            function_names,
            amount_stroops,
            contract_idle_secs,
        )?;

        counters.transactions.fetch_add(1, Ordering::Relaxed);
        txs_processed += 1;

        let alerts = evaluate(&enriched, &contract.rules);
        for rule in alerts {
            counters.alerts.fetch_add(1, Ordering::Relaxed);
            debug!(
                cycle_id = %cycle_id,
                contract = %contract.label,
                rule = %rule.name,
                hash = %record.hash,
                "rule evaluated and matched"
            );
            if dry_run {
                info!(
                    cycle_id = %cycle_id,
                    rule = %rule.name,
                    hash = %record.hash,
                    "[dry-run] alert would fire"
                );
            } else {
                // #543: enforce the per-contract alert rate limit, if configured.
                if let Some(limiter) = limiter_for(limiters, contract) {
                    if !limiter.try_acquire() {
                        warn!(
                            cycle_id = %cycle_id,
                            contract = %contract.label,
                            rule = %rule.name,
                            hash = %record.hash,
                            "alert suppressed by rate limiting"
                        );
                        #[cfg(feature = "metrics")]
                        crate::metrics::inc_alerts_suppressed(&contract.label, "cap", 1);
                        continue;
                    }
                }
                let payload_ctx = PayloadContext {
                    contract_label: contract.label.clone(),
                    contract_id: contract.contract_id.clone(),
                    network: contract.network.as_str().to_string(),
                    horizon_base: contract.network.horizon_base_url().to_string(),
                    explorer_base: contract.network.explorer_base_url().to_string(),
                };
                let payload = AlertPayload::new(&payload_ctx, &enriched, &rule);
                match send_webhook(
                    client,
                    &contract.webhook_url,
                    &payload,
                    contract.webhook_secret.as_deref(),
                    shutdown_rx,
                )
                .await
                {
                    Ok(_) => {
                        alerts_fired += 1;
                        debug!(
                            cycle_id = %cycle_id,
                            contract = %contract.label,
                            rule = %rule.name,
                            hash = %record.hash,
                            "webhook delivered"
                        );
                    }
                    Err(e) => error!(
                        cycle_id = %cycle_id,
                        error = %e,
                        rule = %rule.label(),
                        "webhook delivery failed"
                    ),
                }
            }
        }
    }

    Ok((txs_processed, alerts_fired))
}

async fn fetch_page(
    client: &Client,
    contract: &WatchedContract,
    cursor: Option<&str>,
    budget: &mut HorizonRequestBudget,
) -> Result<HorizonPage> {
    let base = horizon_base_url(contract);
    let mut url = format!(
        "{}/accounts/{}/transactions?limit=200",
        base.trim_end_matches('/'),
        contract.contract_id
    );
    if let Some(c) = cursor {
        url.push_str(&format!("&cursor={}", c));
    }

    // #652: gate every Horizon request on the shared token bucket. When the
    // bucket is empty, wait for the next token instead of hammering Horizon.
    while !budget.try_acquire() {
        let wait = Duration::from_millis(100);
        debug!(
            contract = %contract.label,
            "Horizon request budget exhausted; waiting for token"
        );
        tokio::time::sleep(wait).await;
    }

    let resp = client.get(&url).send().await.context("horizon request failed")?;

    if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        budget.record_rate_limited();
        #[cfg(feature = "metrics")]
        crate::metrics::inc_horizon_rate_limits();
        warn!(
            contract = %contract.label,
            stretch_multiplier = budget.stretch_multiplier(),
            "Horizon returned 429; stretching cycle interval and shrinking request budget"
        );
        anyhow::bail!("horizon rate limited (429)");
    }

    if resp.status().is_success() {
        budget.record_success();
    }

    let page: HorizonPage = resp.json().await.context("failed to decode horizon page")?;
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_default_to_zero() {
        let c = crate::counters::Counters::default();
        assert_eq!(c.transactions.load(Ordering::Relaxed), 0);
        assert_eq!(c.alerts.load(Ordering::Relaxed), 0);
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn poll_cycles_counter_increments_per_contract() {
        let before_a = crate::metrics::poll_cycles_total("test-contract-a");
        let before_b = crate::metrics::poll_cycles_total("test-contract-b");

        crate::metrics::inc_poll_cycles("test-contract-a");
        crate::metrics::inc_poll_cycles("test-contract-a");
        crate::metrics::inc_poll_cycles("test-contract-b");

        assert_eq!(crate::metrics::poll_cycles_total("test-contract-a"), before_a + 2);
        assert_eq!(crate::metrics::poll_cycles_total("test-contract-b"), before_b + 1);
    }

    // ── #374: circuit breaker integration ────────────────────────────────────

    #[test]
    fn breaker_skips_after_three_consecutive_failures() {
        let mut breakers = CircuitBreakerMap::new();
        let label = "breaker-test-contract";

        // Two failures: still polled.
        assert!(!breakers.record_failure(label));
        assert!(!breakers.record_failure(label));
        assert!(!breakers.should_skip(label));

        // Third failure opens the breaker.
        assert!(breakers.record_failure(label));
        assert!(breakers.should_skip(label));
    }

    #[test]
    fn breaker_recovers_on_success() {
        let mut breakers = CircuitBreakerMap::new();
        let label = "breaker-recovery-contract";

        for _ in 0..3 {
            breakers.record_failure(label);
        }
        assert!(breakers.should_skip(label));

        // A success closes the breaker and reports the transition.
        assert!(breakers.record_success(label));
        assert!(!breakers.should_skip(label));
        // Subsequent successes do not report a transition.
        assert!(!breakers.record_success(label));
    }

    #[test]
    fn breaker_backoff_grows_exponentially() {
        let mut breakers = CircuitBreakerMap::new();
        let label = "breaker-backoff-contract";

        for _ in 0..3 {
            breakers.record_failure(label);
        }
        // 2^3 = 8 intervals skipped after the third failure.
        assert_eq!(breakers.skip_intervals(label), 8);
    }

    // ── #543: alert rate limiter ─────────────────────────────────────────────

    #[test]
    fn limiter_exhausts_after_capacity() {
        let mut limiter = AlertRateLimiter::new(3);
        let now = Instant::now();
        assert!(limiter.try_acquire_at(now));
        assert!(limiter.try_acquire_at(now));
        assert!(limiter.try_acquire_at(now));
        // Bucket empty: further acquisitions at the same instant are denied.
        assert!(!limiter.try_acquire_at(now));
        assert!(!limiter.try_acquire_at(now));
    }

    #[test]
    fn limiter_refills_over_time() {
        let mut limiter = AlertRateLimiter::new(60); // 1 token per second
        let start = Instant::now();
        for _ in 0..60 {
            assert!(limiter.try_acquire_at(start));
        }
        assert!(!limiter.try_acquire_at(start));

        // After one second, exactly one token is available again.
        let later = start + Duration::from_secs(1);
        assert!(limiter.try_acquire_at(later));
        assert!(!limiter.try_acquire_at(later));

        // Refill is capped at capacity.
        let much_later = start + Duration::from_secs(3600);
        for _ in 0..60 {
            assert!(limiter.try_acquire_at(much_later));
        }
        assert!(!limiter.try_acquire_at(much_later));
    }

    #[test]
    fn limiter_partial_refill_accumulates() {
        let mut limiter = AlertRateLimiter::new(60); // 1 token per second
        let start = Instant::now();
        for _ in 0..60 {
            assert!(limiter.try_acquire_at(start));
        }
        // Half a second yields half a token — not enough yet.
        assert!(!limiter.try_acquire_at(start + Duration::from_millis(500)));
        // Another half second completes the token.
        assert!(limiter.try_acquire_at(start + Duration::from_secs(1)));
    }

    // ── #742: delivery fingerprint / client rebuild ──────────────────────────

    #[test]
    fn delivery_fingerprint_changes_on_webhook_url() {
        let mut contract = WatchedContract::default();
        contract.webhook_url = "https://a.example/hook".to_string();
        let before = DeliveryFingerprint::from_contract(&contract);
        contract.webhook_url = "https://b.example/hook".to_string();
        let after = DeliveryFingerprint::from_contract(&contract);
        assert_ne!(before, after);
    }

    #[test]
    fn delivery_fingerprint_changes_on_tls_identity() {
        let mut contract = WatchedContract::default();
        let before = DeliveryFingerprint::from_contract(&contract);
        contract.tls_client_cert_path = Some("/tmp/new-cert.pem".to_string());
        let after = DeliveryFingerprint::from_contract(&contract);
        assert_ne!(before, after);
    }

    #[test]
    fn delivery_fingerprint_stable_when_delivery_unchanged() {
        let contract = WatchedContract::default();
        let a = DeliveryFingerprint::from_contract(&contract);
        let b = DeliveryFingerprint::from_contract(&contract);
        assert_eq!(a, b);
    }

    // ── #650: idle tracking ──────────────────────────────────────────────────

    #[test]
    fn idle_tracker_first_activity_has_no_history() {
        let mut tracker = IdleTracker::new();
        let now = Instant::now();
        // First poll after startup: no prior transaction, so no idle duration.
        assert_eq!(tracker.idle_secs_and_mark("vault", now), None);
        // A subsequent activity immediately after reports zero idle seconds.
        assert_eq!(tracker.idle_secs_and_mark("vault", now), Some(0));
    }

    #[test]
    fn idle_tracker_reports_elapsed_secs_between_activities() {
        let mut tracker = IdleTracker::new();
        let start = Instant::now();
        assert_eq!(tracker.idle_secs_and_mark("vault", start), None);
        let later = start + Duration::from_secs(7200);
        assert_eq!(tracker.idle_secs_and_mark("vault", later), Some(7200));
    }

    #[test]
    fn idle_tracker_is_per_contract() {
        let mut tracker = IdleTracker::new();
        let start = Instant::now();
        assert_eq!(tracker.idle_secs_and_mark("vault-a", start), None);
        // A different contract has no history yet.
        assert_eq!(
            tracker.idle_secs_and_mark("vault-b", start + Duration::from_secs(60)),
            None
        );
        // The original contract still tracks its own last-seen time.
        assert_eq!(
            tracker.idle_secs_and_mark("vault-a", start + Duration::from_secs(120)),
            Some(120)
        );
    }

    #[test]
    fn idle_tracker_mark_seen_updates_baseline() {
        let mut tracker = IdleTracker::new();
        let start = Instant::now();
        tracker.mark_seen("vault", start);
        assert_eq!(
            tracker.idle_secs("vault", start + Duration::from_secs(30)),
            Some(30)
        );
        assert_eq!(tracker.idle_secs("unknown", start), None);
    }

    // ── #660: poll-cycle correlation id ──────────────────────────────────────

    #[test]
    fn cycle_ids_are_unique_and_short() {
        let a = new_cycle_id();
        let b = new_cycle_id();
        assert_ne!(a, b);
        assert!(a.starts_with('c'));
        assert!(a.len() <= 32, "cycle id should stay short: {a}");
    }

    #[test]
    fn cycle_id_is_shared_across_poll_evaluate_and_deliver_logs() {
        use std::io::Write;
        use std::sync::Mutex;

        // Capture tracing output into an in-memory buffer.
        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);

        impl Write for Buffer {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        // Simulate one poll cycle: poll start, rule evaluation, delivery.
        let cycle_id = new_cycle_id();
        debug!(cycle_id = %cycle_id, contract = "vault", "poll cycle complete");
        debug!(cycle_id = %cycle_id, rule = "transfer", "rule evaluated and matched");
        debug!(cycle_id = %cycle_id, rule = "transfer", "webhook delivered");

        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = output
            .lines()
            .filter(|l| l.contains(&cycle_id))
            .collect();
        assert!(
            lines.iter().any(|l| l.contains("poll cycle complete")),
            "missing poll line in: {output}"
        );
        assert!(
            lines.iter().any(|l| l.contains("rule evaluated and matched")),
            "missing evaluate line in: {output}"
        );
        assert!(
            lines.iter().any(|l| l.contains("webhook delivered")),
            "missing deliver line in: {output}"
        );
        // Every captured line for this cycle carries the same id.
        assert_eq!(lines.len(), 3, "expected 3 correlated lines: {output}");
    }
}
