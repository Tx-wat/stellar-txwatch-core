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

    /// Snapshot the per-contract interval counters without resetting them.
    pub(crate) fn snapshot_interval_per_contract(
        &self,
        labels: &[String],
    ) -> Vec<(String, ContractInterval)> {
        let map = self
            .interval_per_contract
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        labels
            .iter()
            .map(|label| {
                let interval = map.get(label).copied().unwrap_or_default();
                (label.clone(), interval)
            })
            .collect()
    }
}

impl ContractInterval {
    /// True when the contract saw no activity at all during the interval.
    pub(crate) fn is_idle(&self) -> bool {
        self.transactions == 0 && self.alerts == 0 && self.rule_evaluated == 0
    }

    /// Format this contract's interval counters as a single summary line body.
    pub(crate) fn format_line(&self, label: &str) -> String {
        let ratio = match self.evaluated_matched_ratio() {
            Some(r) => format!("{:.2}", r),
            None => "n/a".to_string(),
        };
        format!(
            "contract={} txs={} alerts={} rule_evaluated={} rule_matched={} matched_ratio={}",
            label,
            self.transactions,
            self.alerts,
            self.rule_evaluated,
            self.rule_matched,
            ratio
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn take_interval_per_contract_preserves_label_order_and_zero_fills() {
        let counters = Counters::default();
        counters.record_contract("b", 3, 1);
        counters.record_contract_rules("b", 10, 4);
        counters.record_contract("a", 5, 2);

        let out = counters.take_interval_per_contract(&labels(&["a", "idle", "b"]));
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].0, "a");
        assert_eq!(out[1].0, "idle");
        assert_eq!(out[2].0, "b");

        assert_eq!(out[0].1.transactions, 5);
        assert_eq!(out[0].1.alerts, 2);
        assert_eq!(out[0].1.rule_evaluated, 0);

        assert!(out[1].1.is_idle());

        assert_eq!(out[2].1.transactions, 3);
        assert_eq!(out[2].1.alerts, 1);
        assert_eq!(out[2].1.rule_evaluated, 10);
        assert_eq!(out[2].1.rule_matched, 4);
        assert_eq!(out[2].1.evaluated_matched_ratio(), Some(0.4));
    }

    #[test]
    fn take_interval_per_contract_resets_counters() {
        let counters = Counters::default();
        counters.record_contract("a", 5, 2);
        counters.record_contract_rules("a", 10, 4);

        let first = counters.take_interval_per_contract(&labels(&["a"]));
        assert_eq!(first[0].1.transactions, 5);

        let second = counters.take_interval_per_contract(&labels(&["a"]));
        assert_eq!(second[0].1.transactions, 0);
        assert_eq!(second[0].1.alerts, 0);
        assert_eq!(second[0].1.rule_evaluated, 0);
        assert_eq!(second[0].1.rule_matched, 0);
        assert!(second[0].1.is_idle());
    }

    #[test]
    fn snapshot_interval_per_contract_does_not_reset() {
        let counters = Counters::default();
        counters.record_contract("a", 7, 1);

        let snap = counters.snapshot_interval_per_contract(&labels(&["a"]));
        assert_eq!(snap[0].1.transactions, 7);

        let taken = counters.take_interval_per_contract(&labels(&["a"]));
        assert_eq!(taken[0].1.transactions, 7);
    }

    #[test]
    fn contract_interval_format_line_includes_fields() {
        let interval = ContractInterval {
            transactions: 4,
            alerts: 2,
            rule_evaluated: 8,
            rule_matched: 6,
        };
        let line = interval.format_line("my-contract");
        assert!(line.contains("contract=my-contract"));
        assert!(line.contains("txs=4"));
        assert!(line.contains("alerts=2"));
        assert!(line.contains("rule_evaluated=8"));
        assert!(line.contains("rule_matched=6"));
        assert!(line.contains("matched_ratio=0.75"));

        let idle = ContractInterval::default();
        assert!(idle.format_line("idle").contains("matched_ratio=n/a"));
    }
}
