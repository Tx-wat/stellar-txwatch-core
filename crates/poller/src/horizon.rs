//! Horizon client and contract polling (DEAD CODE - not currently used).
//!
//! This module contains experimental/alternative implementations of Horizon
//! integration patterns. The active implementations are in lib.rs.
//! Future refactorings may consolidate these approaches.

use anyhow::Result;
use serde::Deserialize;
use std::sync::atomic::{AtomicU64, Ordering};

/// A single transaction record returned by Horizon.
#[derive(Debug, Clone, Deserialize)]
pub struct TransactionRecord {
    pub id: String,
    pub paging_token: String,
}

/// Result of a single `poll_contract` invocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollResult {
    pub transactions: usize,
    pub alerts: usize,
    pub cursor: Option<String>,
}

// ── Transactions endpoint ─────────────────────────────────────────────────────

// NOTE: HorizonTransactionWithOps and pagination types are defined in lib.rs
// to serve as the canonical wire format. This module should not duplicate them.

/// Per-status-code counters backing the `txwatch_horizon_errors_total` metric.
///
/// Indexed by HTTP status code (0..=599); codes outside that range are ignored.
static HORIZON_ERRORS_TOTAL: [AtomicU64; 600] = [const { AtomicU64::new(0) }; 600];

/// Record a Horizon error for the given HTTP status code, incrementing the
/// `txwatch_horizon_errors_total{status_code="<code>"}` counter.
pub fn record_horizon_error(status_code: u16) {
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

/// Error carrying the HTTP status code returned by Horizon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HorizonStatusError {
    pub status_code: u16,
}

impl std::fmt::Display for HorizonStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "horizon returned non-success status {}", self.status_code)
    }
}

impl std::error::Error for HorizonStatusError {}

// ── Horizon URL resolution ────────────────────────────────────────────────────

/// Resolve the effective Horizon base URL for a contract.
///
/// A per-contract `horizon_url` override takes precedence over the network
/// default so that users with private Horizon nodes can point individual
/// contracts at their own endpoint. When no override is set (or it is blank),
/// `network_default` is used.
pub(crate) fn resolve_horizon_url<'a>(
    contract_override: Option<&'a str>,
    network_default: &'a str,
) -> &'a str {
    match contract_override {
        Some(url) if !url.trim().is_empty() => url,
        _ => network_default,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_prefers_contract_override() {
        let resolved = resolve_horizon_url(
            Some("https://private-horizon.example.com"),
            "https://horizon-testnet.stellar.org",
        );
        assert_eq!(resolved, "https://private-horizon.example.com");
    }

    #[test]
    fn resolve_falls_back_to_network_default() {
        let resolved = resolve_horizon_url(None, "https://horizon-testnet.stellar.org");
        assert_eq!(resolved, "https://horizon-testnet.stellar.org");
    }

    #[test]
    fn resolve_ignores_blank_override() {
        let resolved = resolve_horizon_url(Some("   "), "https://horizon-testnet.stellar.org");
        assert_eq!(resolved, "https://horizon-testnet.stellar.org");
    }
}
