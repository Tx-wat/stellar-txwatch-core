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
    /// Per-contract interval counters since the last summary, keyed by label.
    interval_per_contract: Mutex<HashMap<String, ContractInterval>>,
}

/// Per-contract counters accumulated between summaries.
#[derive(Default, Clone, Copy)]
pub(crate) struct ContractInterval {
    pub(crate) transactions: u64,
    pub(crate) alerts: u64,
    /// Rule evaluations (matched + missed) for this contract.
    pub(crate) rule_evaluated: u64,
    /// Rule evaluations that matched for this contract.
    pub(crate) rule_matched: u64,
}

impl ContractInterval {
    /// Evaluated/matched ratio, or `None` when nothing was evaluated.
    pub(crate) fn evaluated_matched_ratio(&self) -> Option<f64> {
        if self.rule_evaluated == 0 {
            None
        } else {
            Some(self.rule_matched as f64 / self.rule_evaluated as f64)
        }
    }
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
        let entry = map.entry(label.to_string()).or_default();
        entry.transactions += txs;
        entry.alerts += alerts;
    }

    /// Add one poll's rule evaluation counts to the contract's interval counters.
    pub(crate) fn record_contract_rules(&self, label: &str, evaluated: u64, matched: u64) {
        let mut map = self
            .interval_per_contract
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(label.to_string()).or_default();
        entry.rule_evaluated += evaluated;
        entry.rule_matched += matched;
    }

    /// Return `(label, interval)` for every label, in the given order (zeros
    /// for contracts with no activity), and reset the counters.
    pub(crate) fn take_interval_per_contract(
        &self,
        labels: &[String],
    ) -> Vec<(String, ContractInterval)> {
        let mut map = self
            .interval_per_contract
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let out = labels
            .iter()
            .map(|label| {
                let interval = map.get(label).copied().unwrap_or_default();
                (label.clone(), interval)
            })
            .collect();
        map.clear();
        out
    }
}
