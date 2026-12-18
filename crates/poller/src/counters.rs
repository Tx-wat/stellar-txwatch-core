use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    sync::Mutex,
};

#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) transactions: AtomicU64,
    pub(crate) alerts: AtomicU64,
    pub(crate) interval_transactions: AtomicU64,
    pub(crate) interval_alerts: AtomicU64,
    /// Number of Horizon 429 Too Many Requests responses observed.
    pub(crate) horizon_rate_limits: AtomicU64,
    /// Total Horizon HTTP requests issued (transactions pages, pagination
    /// continuations, and `/operations` enrichment fallbacks).
    pub(crate) horizon_requests: AtomicU64,
    /// Horizon HTTP requests issued since the last 60-second summary.
    pub(crate) interval_horizon_requests: AtomicU64,
    /// Set once the observed-rate warning has fired for the current interval.
    pub(crate) interval_horizon_rate_warned: AtomicBool,
    /// Alerts suppressed by `max_alerts_per_cycle` since the last summary.
    pub(crate) interval_suppressed: AtomicU64,
    /// Per-contract `(transactions, alerts)` since the last summary, keyed by label.
    interval_per_contract: Mutex<HashMap<String, (u64, u64)>>,
}

impl Counters {
    /// Record one Horizon HTTP request (page fetch or fallback operation fetch).
    pub(crate) fn record_horizon_request(&self) {
        self.horizon_requests.fetch_add(1, Ordering::Relaxed);
        self.interval_horizon_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Return and reset the number of Horizon requests in the current summary
    /// interval, re-arming the observed-rate warning for the next interval.
    pub(crate) fn take_interval_horizon_requests(&self) -> u64 {
        self.interval_horizon_rate_warned.store(false, Ordering::Relaxed);
        self.interval_horizon_requests.swap(0, Ordering::Relaxed)
    }

    /// Add one poll's results to the contract's interval counters.
    pub(crate) fn record_contract(&self, label: &str, txs: u64, alerts: u64) {
        let mut map = self
            .interval_per_contract
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(label.to_string()).or_insert((0, 0));
        entry.0 += txs;
        entry.1 += alerts;
    }

    /// Return `(label, transactions, alerts)` for every label, in the given
    /// order (zeros for contracts with no activity), and reset the counters.
    pub(crate) fn take_interval_per_contract(&self, labels: &[String]) -> Vec<(String, u64, u64)> {
        let mut map = self
            .interval_per_contract
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let out = labels
            .iter()
            .map(|label| {
                let (txs, alerts) = map.get(label).copied().unwrap_or((0, 0));
                (label.clone(), txs, alerts)
            })
            .collect();
        map.clear();
        out
    }
}
