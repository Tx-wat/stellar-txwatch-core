#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

use anyhow::{anyhow, bail, Context, Result};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::ops::Range;
use std::str::FromStr;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};
use std::{fmt, fs, path::Path, path::PathBuf};
use url::Url;
use zeroize::Zeroizing;

const MAX_LARGE_TRANSFER_THRESHOLD_XLM: u64 = 1_000_000_000;

/// Default Horizon page size used when building transactions URLs (Issue #653).
pub const DEFAULT_HORIZON_PAGE_SIZE: u32 = 200;

/// Minimum accepted `horizon_page_size` value (Issue #653).
pub const MIN_HORIZON_PAGE_SIZE: u32 = 50;

/// Maximum accepted `horizon_page_size` value (Issue #653).
pub const MAX_HORIZON_PAGE_SIZE: u32 = 200;

/// Central message-composition helper for contract-scoped validation failures
/// (Issue #741).
///
/// Every validation error that can be attributed to a specific contract must be
/// composed through this helper so operators always see the same shape:
///
/// ```text
/// contract '<label>': <field>: <constraint>
/// ```
///
/// `field` is the dotted field path within the contract (e.g. `webhook_url`,
/// `tls.client_cert`, `rules.LargeTransfer.threshold_xlm`, `tags.key`), and
/// `constraint` is the human-readable explanation of what failed.
///
/// New validation sites should call this helper (or [`contract_validation_error`])
/// rather than formatting `contract '{}': ...` by hand.
pub fn contract_validation_message(
    contract_label: &str,
    field: &str,
    constraint: impl fmt::Display,
) -> String {
    format!("contract '{}': {}: {}", contract_label, field, constraint)
}

/// Builds an [`anyhow::Error`] for a contract-scoped validation failure using
/// [`contract_validation_message`].
pub fn contract_validation_error(
    contract_label: &str,
    field: &str,
    constraint: impl fmt::Display,
) -> anyhow::Error {
    anyhow!(contract_validation_message(contract_label, field, constraint))
}

/// Stroops per XLM (1 XLM = 10^7 stroops).
pub const STROOPS_PER_XLM: u64 = 10_000_000;

/// Formats a stroop amount as whole or decimal XLM, e.g. `5_000_000` → `"0.5"`.
pub fn format_xlm(stroops: u64) -> String {
    let whole = stroops / STROOPS_PER_XLM;
    let frac = stroops % STROOPS_PER_XLM;
    if frac == 0 {
        whole.to_string()
    } else {
        format!("{}.{}", whole, format!("{:07}", frac).trim_end_matches('0'))
    }
}

/// Human-readable `LargeTransfer` label, e.g. `"LargeTransfer(>=10000XLM)"`.
/// Stroop thresholds show both units: `"LargeTransfer(>=5000000 stroops / 0.5 XLM)"`.
pub fn large_transfer_label(threshold_xlm: Option<u64>, threshold_stroops: Option<u64>) -> String {
    match (threshold_xlm, threshold_stroops) {
        (Some(xlm), None) => format!("LargeTransfer(>={}XLM)", xlm),
        (None, Some(stroops)) => {
            format!("LargeTransfer(>={} stroops / {} XLM)", stroops, format_xlm(stroops))
        }
        _ => "LargeTransfer".into(),
    }
}

// ── Account ID helpers ────────────────────────────────────────────────────────

/// Returns `true` when `s` is a structurally valid Stellar account (G-address):
/// exactly 56 characters, starts with `'G'`, and uses only the uppercase
/// base-32 alphabet (`A-Z` and `2-7`).
///
/// This mirrors the contract-address check used for `C-addresses`, and can be
/// reused by any rule that references a Stellar account ID.
pub fn is_valid_stellar_account_id(s: &str) -> bool {
    s.len() == 56
        && s.starts_with('G')
        && s.bytes().all(|b| matches!(b, b'A'..=b'Z' | b'2'..=b'7'))
}

// ── ContractType ──────────────────────────────────────────────────────────────

/// Distinguishes Soroban contract alerts from classic Stellar account alerts.
///
/// Serializes as `"soroban"` or `"classic"` so webhook receivers can route
/// alerts without parsing the `contract_id` format.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ContractType {
    Soroban,
    Classic,
}

impl ContractType {
    /// Derives the contract type from a `contract_id` prefix:
    /// `'C'` → `Soroban`, `'G'` → `Classic`.
    ///
    /// Returns `None` for any other prefix.
    pub fn from_contract_id(contract_id: &str) -> Option<Self> {
        match contract_id.chars().next() {
            Some('C') => Some(ContractType::Soroban),
            Some('G') => Some(ContractType::Classic),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ContractType::Soroban => "soroban",
            ContractType::Classic => "classic",
        }
    }
}

impl fmt::Display for ContractType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// ── Network ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Mainnet,
    Testnet,
    Futurenet,
}

impl Network {
    pub fn horizon_base_url(&self) -> &'static str {
        match self {
            Network::Mainnet => "https://horizon.stellar.org",
            Network::Testnet => "https://horizon-testnet.stellar.org",
            Network::Futurenet => "https://horizon-futurenet.stellar.org",
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Network::Mainnet => "mainnet",
            Network::Testnet => "testnet",
            Network::Futurenet => "futurenet",
        }
    }

    /// Human-readable display name shown in logs and CLI output.
    pub fn display_name(&self) -> &'static str {
        match self {
            Network::Mainnet => "Stellar Mainnet",
            Network::Testnet => "Stellar Testnet",
            Network::Futurenet => "Stellar Futurenet",
        }
    }

    /// Stellar Expert explorer base URL for this network.
    pub fn explorer_base_url(&self) -> &'static str {
        match self {
            Network::Mainnet => "https://stellar.expert/explorer/public",
            Network::Testnet => "https://stellar.expert/explorer/testnet",
            Network::Futurenet => "https://stellar.expert/explorer/futurenet",
        }
    }
}

impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Network {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "mainnet" => Ok(Network::Mainnet),
            "testnet" => Ok(Network::Testnet),
            "futurenet" => Ok(Network::Futurenet),
            other => bail!(
                "unknown network '{}'. Valid values: mainnet, testnet, futurenet.",
                other
            ),
        }
    }
}

/// Maximum length (in Unicode scalar values) of an optional rule `name` (Issue #633).
pub const MAX_RULE_NAME_LEN: usize = 60;

// ── AlertRule ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(tag = "type")]
pub enum AlertRule {
    AnyTransaction {
        #[serde(default)]
        name: Option<String>,
    },
    TransactionFailed {
        #[serde(default)]
        name: Option<String>,
    },
    /// Fires when a transaction fails because the source account cannot cover the fee
    /// (Horizon result code `txINSUFFICIENT_BALANCE`). Other failures do not match.
    InsufficientFunds {
        #[serde(default)]
        name: Option<String>,
    },
    /// Fires when the transaction invokes any Soroban host function, regardless of name.
    SorobanInvocation {
        #[serde(default)]
        name: Option<String>,
    },
    /// Fires when a transfer of at least the threshold occurs.
    /// Specify either `threshold_stroops` (raw stroops) or `threshold_xlm` (whole XLM,
    /// converted to stroops during validation); the two are mutually exclusive.
    ///
    /// When `asset_code` is set, the rule evaluates the summed stroops of payment
    /// legs carrying that asset code (e.g. `"USDC"`) instead of the native XLM sum.
    LargeTransfer {
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        threshold_xlm: Option<u64>,
        #[serde(default)]
        threshold_stroops: Option<u64>,
        #[serde(default)]
        asset_code: Option<String>,
    },
    FunctionCalled {
        #[serde(default)]
        name: Option<String>,
        function_name: String,
    },
    FunctionCallCount {
        #[serde(default)]
        name: Option<String>,
        function_name: String,
        min_count: u32,
    },
    AdminFunctionCalled {
        #[serde(default)]
        name: Option<String>,
        function_names: Vec<String>,
    },
    /// Fires when the transaction's fee exceeds the threshold.
    /// Specify either `threshold_stroops` (raw stroops) or `threshold_xlm` (whole XLM,
    /// converted to stroops during validation); the two are mutually exclusive.
    HighFee {
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        threshold_stroops: u64,
        #[serde(default)]
        threshold_xlm: Option<u64>,
    },
    /// Fires when the transaction's source account equals `source_account`.
    SourceAccountMatch {
        #[serde(default)]
        name: Option<String>,
        source_account: String,
    },
    /// Fires when more than `min_signers` signature entries are attached to the transaction envelope.
    MultiSigThreshold {
        #[serde(default)]
        name: Option<String>,
        min_signers: u32,
    },
    /// Restricts alert firing to a specific time window and days of week (Issue #343).
    TimeWindow {
        #[serde(default)]
        name: Option<String>,
        hours_utc: String,
        #[serde(default)]
        weekdays: Vec<String>,
        #[serde(default)]
        wrap_rule: Option<String>,
    },
    /// Fires when the transaction's ledger sequence is within `from..=to` (Issue #499).
    LedgerSequenceRange {
        #[serde(default)]
        name: Option<String>,
        from: u32,
        to: u32,
    },
}

impl AlertRule {
    /// Returns the optional human-readable rule name configured for this rule
    /// (Issue #633).
    pub fn name(&self) -> Option<&str> {
        match self {
            AlertRule::AnyTransaction { name }
            | AlertRule::TransactionFailed { name }
            | AlertRule::InsufficientFunds { name }
            | AlertRule::SorobanInvocation { name }
            | AlertRule::LargeTransfer { name, .. }
            | AlertRule::FunctionCalled { name, .. }
            | AlertRule::FunctionCallCount { name, .. }
            | AlertRule::AdminFunctionCalled { name, .. }
            | AlertRule::HighFee { name, .. }
            | AlertRule::SourceAccountMatch { name, .. }
            | AlertRule::MultiSigThreshold { name, .. }
            | AlertRule::TimeWindow { name, .. }
            | AlertRule::LedgerSequenceRange { name, .. } => name.as_deref(),
        }
    }

    /// Mutable accessor for the optional human-readable rule name (Issue #633).
    fn name_mut(&mut self) -> &mut Option<String> {
        match self {
            AlertRule::AnyTransaction { name }
            | AlertRule::TransactionFailed { name }
            | AlertRule::InsufficientFunds { name }
            | AlertRule::SorobanInvocation { name }
            | AlertRule::LargeTransfer { name, .. }
            | AlertRule::FunctionCalled { name, .. }
            | AlertRule::FunctionCallCount { name, .. }
            | AlertRule::AdminFunctionCalled { name, .. }
            | AlertRule::HighFee { name, .. }
            | AlertRule::SourceAccountMatch { name, .. }
            | AlertRule::MultiSigThreshold { name, .. }
            | AlertRule::TimeWindow { name, .. }
            | AlertRule::LedgerSequenceRange { name, .. } => name,
        }
    }

    /// Trim and validate the optional `name` field against [`MAX_RULE_NAME_LEN`].
    fn validate_name(&mut self, contract_label: &str) -> Result<()> {
        if let Some(raw) = self.name_mut() {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                bail!(contract_validation_message(
                    contract_label,
                    "rules.name",
                    "must not be empty or whitespace-only"
                ));
            }
            if trimmed.chars().count() > MAX_RULE_NAME_LEN {
                bail!(contract_validation_message(
                    contract_label,
                    "rules.name",
                    format!(
                        "'{}' exceeds maximum length of {} characters",
                        trimmed, MAX_RULE_NAME_LEN
                    )
                ));
            }
            *raw = trimmed;
        }
        Ok(())
    }

    pub fn validate(&mut self, contract_label: &str) -> Result<()> {
        self.validate_name(contract_label)?;
        match self {
            AlertRule::LargeTransfer { threshold_xlm, threshold_stroops, asset_code, .. } => {
                if let Some(code) = asset_code {
                    let trimmed = code.trim();
                    if trimmed.is_empty() {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.LargeTransfer.asset_code",
                            "must not be empty"
                        ));
                    }
                    if trimmed.len() > 12 {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.LargeTransfer.asset_code",
                            "must be at most 12 characters"
                        ));
                    }
                    if !trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.LargeTransfer.asset_code",
                            "must contain only ASCII alphanumeric characters"
                        ));
                    }
                    if threshold_xlm.is_some() {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.LargeTransfer",
                            "asset_code requires threshold_stroops, not threshold_xlm"
                        ));
                    }
                }
                match (*threshold_xlm, *threshold_stroops) {
                    (Some(_), Some(_)) => bail!(contract_validation_message(
                        contract_label,
                        "rules.LargeTransfer",
                        "specify either threshold_stroops or threshold_xlm, not both"
                    )),
                    (None, None) => bail!(contract_validation_message(
                        contract_label,
                        "rules.LargeTransfer",
                        "requires threshold_xlm or threshold_stroops"
                    )),
                    (Some(xlm), None) => {
                        if xlm == 0 {
                            bail!(contract_validation_message(
                                contract_label,
                                "rules.LargeTransfer.threshold_xlm",
                                "must be > 0"
                            ));
                        }
                        if xlm > MAX_LARGE_TRANSFER_THRESHOLD_XLM {
                            bail!(contract_validation_message(
                                contract_label,
                                "rules.LargeTransfer.threshold_xlm",
                                format!("must be <= {}", MAX_LARGE_TRANSFER_THRESHOLD_XLM)
                            ));
                        }
                    }
                    (None, Some(stroops)) => {
                        if stroops == 0 {
                            bail!(contract_validation_message(
                                contract_label,
                                "rules.LargeTransfer.threshold_stroops",
                                "must be > 0"
                            ));
                        }
                        if stroops > MAX_LARGE_TRANSFER_THRESHOLD_XLM * STROOPS_PER_XLM {
                            bail!(contract_validation_message(
                                contract_label,
                                "rules.LargeTransfer.threshold_stroops",
                                format!(
                                    "must be <= {}",
                                    MAX_LARGE_TRANSFER_THRESHOLD_XLM * STROOPS_PER_XLM
                                )
                            ));
                        }
                    }
                }
            }
            AlertRule::FunctionCalled { function_name, .. } => {
                if function_name.trim().is_empty() {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.FunctionCalled.function_name",
                        "must not be empty"
                    ));
                }
            }
            AlertRule::FunctionCallCount { function_name, min_count, .. } => {
                if function_name.trim().is_empty() || *min_count == 0 {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.FunctionCallCount",
                        "requires a nonblank function_name and min_count > 0"
                    ));
                }
            }
            AlertRule::AdminFunctionCalled { function_names, .. } => {
                if function_names.is_empty() {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.AdminFunctionCalled.function_names",
                        "must not be empty"
                    ));
                }
                for name in function_names.iter_mut() {
                    if name.trim().is_empty() {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.AdminFunctionCalled.function_names",
                            "contains a blank function name"
                        ));
                    }
                    *name = name.to_lowercase();
                }
            }
            AlertRule::AnyTransaction { .. }
            | AlertRule::TransactionFailed { .. }
            | AlertRule::InsufficientFunds { .. }
            | AlertRule::SorobanInvocation { .. } => {}
            AlertRule::HighFee { threshold_stroops, threshold_xlm, .. } => {
                match (*threshold_xlm, *threshold_stroops) {
                    (Some(_), s) if s > 0 => bail!(contract_validation_message(
                        contract_label,
                        "rules.HighFee",
                        "specify either threshold_stroops or threshold_xlm, not both"
                    )),
                    (None, 0) => bail!(contract_validation_message(
                        contract_label,
                        "rules.HighFee.threshold_stroops",
                        "must be > 0"
                    )),
                    (Some(0), _) => bail!(contract_validation_message(
                        contract_label,
                        "rules.HighFee.threshold_xlm",
                        "must be > 0"
                    )),
                    (Some(xlm), 0) => {
                        *threshold_stroops = xlm.checked_mul(10_000_000).with_context(|| {
                            contract_validation_message(
                                contract_label,
                                "rules.HighFee.threshold_xlm",
                                "overflow",
                            )
                        })?;
                    }
                    _ => {}
                }
            }
            AlertRule::SourceAccountMatch { source_account, .. } => {
                if !is_valid_stellar_account_id(source_account) {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.SourceAccountMatch.source_account",
                        format!(
                            "'{}' is not a valid Stellar account address (must start with 'G' and be 56 characters)",
                            source_account
                        )
                    ));
                }
            }
            AlertRule::TimeWindow { hours_utc, weekdays, wrap_rule, .. } => {
                if let Some(wrapped) = wrap_rule {
                    // Only rule types whose condition can be evaluated from the
                    // transaction alone are supported here. Types that require
                    // parameters (function names, thresholds, account IDs) cannot be
                    // expressed by `wrap_rule: Option<String>`, so reject them at
                    // validation time rather than silently always-firing (#453).
                    const SUPPORTED_WRAP_RULES: [&str; 5] = [
                        "TransactionFailed",
                        "InsufficientFunds",
                        "SorobanInvocation",
                        "LargeTransfer",
                        "AnyTransaction",
                    ];
                    if !SUPPORTED_WRAP_RULES.contains(&wrapped.as_str()) {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.TimeWindow.wrap_rule",
                            format!(
                                "'{}' is not supported: wrap_rule only accepts rule types that need no parameters ({}). Rule types such as FunctionCalled, AdminFunctionCalled, HighFee and SourceAccountMatch require parameters that wrap_rule cannot express; use them as standalone rules instead.",
                                wrapped,
                                SUPPORTED_WRAP_RULES.join(", ")
                            )
                        ));
                    }
                }
                let parts: Vec<&str> = hours_utc.split('-').collect();
                if parts.len() != 2 {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.TimeWindow.hours_utc",
                        "must be formatted as 'HH:MM-HH:MM'"
                    ));
                }
                for part in parts {
                    let hm: Vec<&str> = part.split(':').collect();
                    if hm.len() != 2 {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.TimeWindow.hours_utc",
                            format!("invalid time format '{}'", part)
                        ));
                    }
                    let h: u32 = hm[0].parse().map_err(|_| {
                        contract_validation_error(
                            contract_label,
                            "rules.TimeWindow.hours_utc",
                            format!("invalid hour in '{}'", part),
                        )
                    })?;
                    let m: u32 = hm[1].parse().map_err(|_| {
                        contract_validation_error(
                            contract_label,
                            "rules.TimeWindow.hours_utc",
                            format!("invalid minute in '{}'", part),
                        )
                    })?;
                    if h > 23 || m > 59 {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.TimeWindow.hours_utc",
                            format!("time '{}:{:02}' out of 24-hour range", h, m)
                        ));
                    }
                }
                let valid_days = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
                for day in weekdays {
                    if !valid_days.contains(&day.to_lowercase().as_str()) {
                        bail!(contract_validation_message(
                            contract_label,
                            "rules.TimeWindow.weekdays",
                            format!(
                                "invalid weekday '{}' (expected Mon, Tue, Wed, Thu, Fri, Sat, Sun)",
                                day
                            )
                        ));
                    }
                }
            }
            AlertRule::LedgerSequenceRange { from, to, .. } => {
                if from > to {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.LedgerSequenceRange",
                        format!("from ({}) must be <= to ({})", from, to)
                    ));
                }
            }
            AlertRule::MultiSigThreshold { min_signers, .. } => {
                if *min_signers == 0 {
                    bail!(contract_validation_message(
                        contract_label,
                        "rules.MultiSigThreshold.min_signers",
                        "must be > 0"
                    ));
                }
            }
        }
        Ok(())
    }
    /// Human-readable rule description with parameters (and optional `name`,
    /// Issue #633).
    /// Used as `rule_triggered` in alert payloads (e.g. `"LargeTransfer(>=10000XLM)"`
    /// or `"Escrow drain watch: AdminFunctionCalled([drain])"`).
    pub fn label(&self) -> String {
        let base = match self {
            AlertRule::AnyTransaction { .. } => "AnyTransaction".into(),
            AlertRule::TransactionFailed { .. } => "TransactionFailed".into(),
            AlertRule::InsufficientFunds { .. } => "InsufficientFunds".into(),
            AlertRule::SorobanInvocation { .. } => "SorobanInvocation".into(),
            AlertRule::LargeTransfer { threshold_xlm, threshold_stroops, .. } => {
                large_transfer_label(*threshold_xlm, *threshold_stroops)
            }
            AlertRule::FunctionCalled { function_name, .. } => {
                format!("FunctionCalled({})", function_name)
            }
            AlertRule::FunctionCallCount { function_name, min_count, .. } => {
                format!("FunctionCallCount({}, >= {})", function_name, min_count)
            }
            AlertRule::AdminFunctionCalled { function_names, .. } => {
                format!("AdminFunctionCalled([{}])", function_names.join(", "))
            }
            AlertRule::HighFee { threshold_stroops, threshold_xlm, .. } => {
                if let Some(xlm) = threshold_xlm {
                    format!("HighFee(>={} XLM)", xlm)
                } else {
                    format!("HighFee(>={} stroops)", threshold_stroops)
                }
            }
            AlertRule::SourceAccountMatch { source_account, .. } => {
                format!("SourceAccountMatch({})", source_account)
            }
            AlertRule::MultiSigThreshold { min_signers, .. } => {
                format!("MultiSigThreshold(>{} signers)", min_signers)
            }
            AlertRule::TimeWindow { hours_utc, weekdays, wrap_rule, .. } => {
                if let Some(wrapped) = wrap_rule {
                    format!("TimeWindow({}, [{}], wrap={})", hours_utc, weekdays.join(", "), wrapped)
                } else {
                    format!("TimeWindow({}, [{}])", hours_utc, weekdays.join(", "))
                }
            }
            AlertRule::LedgerSequenceRange { from, to, .. } => {
                format!("LedgerSequenceRange({}..{})", from, to)
            }
        };
        match self.name() {
            Some(name) if !name.trim().is_empty() => format!("{}: {}", name.trim(), base),
            _ => base,
        }
    }

    /// Stable machine-readable rule variant name.
    /// Used as `rule_type` in alert payloads (e.g. `"LargeTransfer"`, `"HighFee"`).
    /// Use this for programmatic routing — it never includes parameters or `name`.
    pub fn rule_type(&self) -> String {
        match self {
            AlertRule::AnyTransaction { .. } => "AnyTransaction".into(),
            AlertRule::TransactionFailed { .. } => "TransactionFailed".into(),
            AlertRule::InsufficientFunds { .. } => "InsufficientFunds".into(),
            AlertRule::SorobanInvocation { .. } => "SorobanInvocation".into(),
            AlertRule::LargeTransfer { .. } => "LargeTransfer".into(),
            AlertRule::FunctionCalled { .. } => "FunctionCalled".into(),
            AlertRule::FunctionCallCount { .. } => "FunctionCallCount".into(),
            AlertRule::AdminFunctionCalled { .. } => "AdminFunctionCalled".into(),
            AlertRule::HighFee { .. } => "HighFee".into(),
            AlertRule::SourceAccountMatch { .. } => "SourceAccountMatch".into(),
            AlertRule::MultiSigThreshold { .. } => "MultiSigThreshold".into(),
            AlertRule::TimeWindow { .. } => "TimeWindow".into(),
            AlertRule::LedgerSequenceRange { .. } => "LedgerSequenceRange".into(),
        }
    }
}

// ── SecretString ──────────────────────────────────────────────────────────────

/// A string holding sensitive material (e.g. a webhook secret) (Issue #456).
///
/// `Debug` always prints `"<redacted>"`, so a `{:?}` of any struct containing a
/// `SecretString` — a panic message, a `tracing::debug!(c = ?contract)` call or a
/// derived-`Debug` dump of the whole config — can never leak the value. There is
/// deliberately no `Display` or `Serialize` impl; callers must opt in to reading the
/// plaintext with [`SecretString::expose_secret`].
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Returns the plaintext secret. Never log or print the result.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl From<String> for SecretString {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for SecretString {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl std::ops::Deref for SecretString {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

// ── TlsConfig ─────────────────────────────────────────────────────────────────

/// Optional mutual-TLS settings for webhook delivery to one contract.
/// All paths point to PEM files and are checked for existence at validation time.
/// The private key contents are never logged.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// PEM client certificate presented to the webhook receiver.
    pub client_cert: String,
    /// PEM private key (PKCS#8) matching `client_cert`.
    pub client_key: String,
    /// Optional PEM CA bundle used to validate the webhook server's certificate.
    #[serde(default)]
    pub ca_cert: Option<String>,
}

impl TlsConfig {
    pub fn validate(&self, contract_label: &str) -> Result<()> {
        let mut paths = vec![("client_cert", &self.client_cert), ("client_key", &self.client_key)];
        if let Some(ca) = &self.ca_cert {
            paths.push(("ca_cert", ca));
        }
        for (field, path) in paths {
            let field_path = format!("tls.{}", field);
            if path.trim().is_empty() {
                bail!(contract_validation_message(
                    contract_label,
                    &field_path,
                    "must not be empty"
                ));
            }
            if !Path::new(path).is_file() {
                bail!(contract_validation_message(
                    contract_label,
                    &field_path,
                    format!("file '{}' does not exist or is not a file", path)
                ));
            }
        }

        // #457: actually parse the PEM material so `validate` catches garbage,
        // expired, or mismatched cert/key pairs instead of deferring the failure
        // to webhook delivery time. This mirrors `build_tls_client` in the notifier.
        let cert_bytes = fs::read(&self.client_cert).with_context(|| {
            contract_validation_message(
                contract_label,
                "tls.client_cert",
                format!("file '{}' cannot be read", self.client_cert),
            )
        })?;
        let key_bytes = fs::read(&self.client_key).with_context(|| {
            contract_validation_message(
                contract_label,
                "tls.client_key",
                format!("file '{}' cannot be read", self.client_key),
            )
        })?;
        reqwest::Identity::from_pkcs8_pem(&cert_bytes, &key_bytes).map_err(|e| {
            contract_validation_error(
                contract_label,
                "tls.client_cert",
                format!(
                    "'{}' / tls.client_key '{}' are not a valid PKCS#8 PEM certificate/key pair: {}",
                    self.client_cert, self.client_key, e
                ),
            )
        })?;

        if let Some(ca) = &self.ca_cert {
            let ca_bytes = fs::read(ca).with_context(|| {
                contract_validation_message(
                    contract_label,
                    "tls.ca_cert",
                    format!("file '{}' cannot be read", ca),
                )
            })?;
            reqwest::Certificate::from_pem(&ca_bytes).map_err(|e| {
                contract_validation_error(
                    contract_label,
                    "tls.ca_cert",
                    format!(
                        "file '{}' is not a valid PEM-encoded certificate: {}",
                        ca, e
                    ),
                )
            })?;
        }

        Ok(())
    }
}

// ── WatchedContract ───────────────────────────────────────────────────────────

/// A single entry in a contract's `rules` list: either an inline rule
/// definition or a reference to a named template in `[rule_templates]`.
///
/// In TOML, a template reference is written as a plain string, e.g.
/// `rules = ["admin-watch"]`, while an inline rule is a table, e.g.
/// `rules = [{ type = "AnyTransaction" }]`. Both forms may be mixed in the
/// same list. During validation, references are expanded into the effective
/// `rules` list before per-rule validation.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum RuleEntry {
    /// Name of a template defined in `[rule_templates]`.
    Template(String),
    /// Inline rule definition.
    Inline(AlertRule),
}

#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchedContract {
    pub label: String,
    pub contract_id: String,
    pub network: Network,
    /// Rules for this contract. Each entry is either an inline rule definition
    /// or a template name reference (e.g. `"admin-watch"`). Template references
    /// are expanded into the effective `rules` list during validation.
    pub rules: Vec<RuleEntry>,
    pub webhook_url: String,
    /// Multiple webhook endpoints per contract with per-endpoint outcome tracking (Issue #727).
    /// If provided, overrides webhook_url. If neither is provided, error on validation.
    #[serde(default)]
    pub webhook_urls: Vec<String>,
    /// Optional secret sent as X-TxWatch-Secret header on every webhook POST.
    /// Supports `${ENV_VAR}` interpolation (e.g. `webhook_secret = "${MY_SECRET}"`).
    /// Wrapped in [`SecretString`] so `{:?}` formatting never prints the value.
    #[serde(default)]
    #[schemars(with = "Option<String>")]
    pub webhook_secret: Option<SecretString>,
    #[serde(default)]
    pub webhook_headers: HashMap<String, String>,
    /// Test-only: override the Horizon base URL. Never read from TOML (`serde(skip)`) —
    /// set programmatically in tests. Production code must leave this `None`.
    #[serde(skip, default)]
    pub test_horizon_base_url: Option<String>,
    /// Optional per-contract Horizon base URL override (Issue #268).
    #[serde(default)]
    pub horizon_url: Option<String>,
    /// Maximum webhooks sent for this contract in a single poll cycle (Issue #269).
    /// Unset means unlimited (or the global cap, if configured).
    #[serde(default)]
    pub max_alerts_per_cycle: Option<u64>,
    /// Suppress repeated alerts of the same rule type for this many seconds.
    /// Unset disables cooldown suppression. The timer is in-memory and resets on restart.
    #[serde(default)]
    pub alert_cooldown_secs: Option<u64>,
    /// Per-rule-type cooldown overrides (Issue #694), keyed by `AlertRule::rule_type()`
    /// (e.g. `"LargeTransfer"`). When a rule type has an entry here, it is used
    /// instead of `alert_cooldown_secs` for that rule type only; rule types not
    /// listed still fall back to `alert_cooldown_secs`. Unlike `alert_cooldown_secs`,
    /// a value of `0` here means "no cooldown for this rule type" rather than being
    /// rejected, so it can be used to opt a specific rule out of a contract-wide cooldown.
    #[serde(default)]
    pub rule_cooldown_overrides_secs: HashMap<String, u64>,
    #[serde(default)]
    pub max_alerts_per_minute: Option<u64>,
    #[serde(default)]
    pub cursor_alias: Option<String>,
    /// Per-contract webhook delivery timeout in seconds (Issue #462).
    /// Unset means the global `webhook_timeout_seconds` applies.
    #[serde(default)]
    pub webhook_timeout_seconds: Option<u64>,
    /// Total delivery deadline across all retry attempts in seconds (Issue #716).
    /// Unset defaults to 60 seconds. Must be > per-attempt timeout.
    #[serde(default)]
    pub webhook_total_deadline_seconds: Option<u64>,
    /// Allow webhook URLs resolving to localhost or private IP ranges (Issue #346).
    #[serde(default)]
    pub allow_internal_webhook_urls: Option<bool>,
    /// Optional key/value tags attached to this contract, e.g. `tags = { team = "defi" }`.
    /// Keys and values are validated by `validate_tag_part`.
    #[serde(default)]
    pub tags: Option<HashMap<String, String>>,
    /// Optional mutual-TLS settings for webhook delivery (Issue #278).
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// Optional inline PEM-encoded client certificate for webhook mTLS.
    #[serde(default)]
    pub webhook_tls_cert_pem: Option<String>,
    /// Optional allow-list of rule types whose alerts are delivered to this
    /// contract's webhook (Issue #553). Entries are matched against
    /// `AlertRule::rule_type()` (e.g. `"LargeTransfer"`, `"HighFee"`).
    /// An empty list (the default) means every rule type is delivered.
    #[serde(default)]
    pub webhook_rule_filter: Vec<String>,
    /// Gzip-compress webhook request bodies (Issue #540). When enabled, the body
    /// is sent with `Content-Encoding: gzip`. Defaults to `false`.
    #[serde(default)]
    pub webhook_compress: bool,
    /// Set to `false` to temporarily stop monitoring this contract without
    /// removing it from the config (Issue #532). Defaults to `true`.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Explicit HTTP status code this contract's webhook receiver is expected
    /// to answer with on success (Issue #688). When set, only a response with
    /// exactly this status code is treated as a successful delivery; any other
    /// status (including other 2xx codes) is retried/treated as a failure.
    /// Unset keeps the default behaviour of treating any 2xx as success.
    #[serde(default)]
    pub webhook_expected_status: Option<u16>,
    /// Per-contract Horizon request timeout in seconds (Issue #685), separate
    /// from the shared HTTP client timeout used for every other contract.
    /// Unset means the shared client timeout applies.
    #[serde(default)]
    pub horizon_timeout_secs: Option<u64>,
}

impl std::fmt::Debug for WatchedContract {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("WatchedContract")
            .field("label", &self.label)
            .field("contract_id", &self.contract_id)
            .field("network", &self.network)
            .finish_non_exhaustive()
    }
}

/// Check HTTP field syntax and reserve headers owned by the delivery transport.
pub fn validate_webhook_headers(headers: &HashMap<String, String>) -> Result<()> {
    validate_webhook_headers_for(None, headers)
}

/// Contract-scoped variant of [`validate_webhook_headers`]: every failure message
/// is composed through [`contract_validation_message`] so it names the contract
/// label and the `webhook_headers` field path (Issue #741).
fn validate_webhook_headers_for(
    contract_label: Option<&str>,
    headers: &HashMap<String, String>,
) -> Result<()> {
    let mut seen: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for (name, value) in headers {
        let fail = |constraint: String| -> anyhow::Error {
            match contract_label {
                Some(label) => {
                    contract_validation_error(label, "webhook_headers", constraint)
                }
                None => anyhow!(constraint),
            }
        };
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(&b)) {
            return Err(fail("webhook header names must be valid HTTP tokens".into()));
        }
        let canonical = name.to_ascii_lowercase();
        if canonical.starts_with("x-txwatch-") || matches!(canonical.as_str(),
            "content-type" | "content-length" | "content-encoding" | "host" |
            "connection" | "transfer-encoding" | "upgrade" | "trailer" | "te" |
            "keep-alive" | "proxy-connection" | "proxy-authorization" | "expect")
        {
            return Err(fail(format!("webhook header '{}' is reserved", name)));
        }
        if let Some(previous_name) = seen.insert(canonical.clone(), name.clone()) {
            return Err(fail(format!(
                "duplicate webhook header '{}' and '{}' (differ only in case)",
                previous_name, name
            )));
        }
        if value.bytes().any(|b| b < 32 && b != b'\t' || b == 127) {
            return Err(fail(format!("webhook header '{}' has an invalid value", name)));
        }
    }
    Ok(())
}

/// Resolve each distinct webhook hostname once and pin the resulting addresses
/// into the HTTP clients built for this configuration.
pub fn resolve_webhook_hosts(
    contracts: &[WatchedContract],
) -> Result<HashMap<String, Vec<SocketAddr>>> {
    resolve_webhook_hosts_with(contracts, |host| {
        (host, 0)
            .to_socket_addrs()
            .map(|addresses| addresses.map(|address| address.ip()).collect())
    })
}

fn resolve_webhook_hosts_with<F>(
    contracts: &[WatchedContract],
    mut resolve: F,
) -> Result<HashMap<String, Vec<SocketAddr>>>
where
    F: FnMut(&str) -> std::io::Result<Vec<IpAddr>>,
{
    let mut resolved_hosts: HashMap<String, Vec<IpAddr>> = HashMap::new();
    let mut overrides = HashMap::new();

    for contract in contracts {
        let url = Url::parse(&contract.webhook_url)
            .with_context(|| format!("contract '{}': invalid webhook URL", contract.label))?;
        let host = url
            .host_str()
            .with_context(|| format!("contract '{}': webhook URL has no host", contract.label))?;
        let key = host.to_ascii_lowercase();
        let addresses = if let Some(addresses) = resolved_hosts.get(&key) {
            addresses.clone()
        } else {
            let addresses = match host.parse::<IpAddr>() {
                Ok(address) => vec![address],
                Err(_) => resolve(host).with_context(|| {
                    format!(
                        "contract '{}': could not resolve webhook host '{}'",
                        contract.label, host
                    )
                })?,
            };
            if addresses.is_empty() {
                bail!(
                    "contract '{}': webhook host '{}' resolved to no IP addresses",
                    contract.label,
                    host
                );
            }
            resolved_hosts.insert(key.clone(), addresses.clone());
            addresses
        };

        if !contract.allow_internal_webhook_urls.unwrap_or(false)
            && (is_internal_webhook_hostname(host)
                || addresses.iter().copied().any(is_blocked_webhook_ip))
        {
            bail!(
                "contract '{}': webhook_url '{}' resolves to localhost or a private IP range (SSRF prevention). Set allow_internal_webhook_urls = true to allow.",
                contract.label,
                contract.webhook_url
            );
        }

        overrides.insert(
            key,
            addresses
                .into_iter()
                .map(|address| SocketAddr::new(address, 0))
                .collect(),
        );
    }

    Ok(overrides)
}

fn is_internal_webhook_hostname(host: &str) -> bool {
    host == "localhost" || host.ends_with(".localhost") || host.ends_with(".local")
}

fn is_blocked_webhook_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ipv4) => {
            ipv4.is_loopback()
                || ipv4.is_private()
                || ipv4.is_link_local()
                || ipv4.is_broadcast()
                || ipv4.is_unspecified()
                || ipv4.is_multicast()
                || ipv4.octets()[0] == 0
                || ipv4.octets()[0] >= 240
                || (ipv4.octets()[0] == 100 && (64..=127).contains(&ipv4.octets()[1]))
        }
        IpAddr::V6(ipv6) => {
            ipv6.is_loopback()
                || ipv6.is_unspecified()
                || ipv6.is_multicast()
                || (ipv6.segments()[0] & 0xfe00) == 0xfc00
                || (ipv6.segments()[0] & 0xffc0) == 0xfe80
                || ipv6
                    .to_ipv4_mapped()
                    .is_some_and(|mapped| is_blocked_webhook_ip(IpAddr::V4(mapped)))
        }
    }
}

fn default_enabled() -> bool {
    true
}

/// Normalizes a `LargeTransfer`/`HighFee`-style threshold pair (XLM xor stroops) to
/// stroops, returning `None` when neither variant is set (matches the "unset" shape
/// rejected separately by `AlertRule::validate`).
fn normalized_threshold(threshold_xlm: Option<u64>, threshold_stroops: Option<u64>) -> Option<u64> {
    match (threshold_xlm, threshold_stroops) {
        (Some(xlm), _) => xlm.checked_mul(STROOPS_PER_XLM),
        (None, Some(stroops)) if stroops > 0 => Some(stroops),
        _ => None,
    }
}

/// Detects a dominated pair of same-type threshold rules (Issue #676): when two
/// `LargeTransfer` or `HighFee` rules in the same contract differ only by threshold,
/// the lower threshold always fires whenever the higher one would, so the higher
/// threshold rule never contributes an alert of its own.
fn dominated_threshold_pair(
    contract_label: &str,
    i: usize,
    a: &AlertRule,
    j: usize,
    b: &AlertRule,
) -> Option<String> {
    let (av, bv) = match (a, b) {
        (
            AlertRule::LargeTransfer { threshold_xlm: ax, threshold_stroops: asd, .. },
            AlertRule::LargeTransfer { threshold_xlm: bx, threshold_stroops: bsd, .. },
        ) => (
            normalized_threshold(*ax, *asd)?,
            normalized_threshold(*bx, *bsd)?,
        ),
        (
            AlertRule::HighFee { threshold_xlm: ax, threshold_stroops: asd, .. },
            AlertRule::HighFee { threshold_xlm: bx, threshold_stroops: bsd, .. },
        ) => (
            normalized_threshold(*ax, Some(*asd))?,
            normalized_threshold(*bx, Some(*bsd))?,
        ),
        _ => return None,
    };
    if av == bv {
        return None;
    }
    let (lower_idx, lower_rule, higher_idx, higher_rule) =
        if av < bv { (i, a, j, b) } else { (j, b, i, a) };
    Some(format!(
        "contract '{}': rules[{}] ({}) always fires whenever rules[{}] ({}) does; the lower threshold makes the higher one redundant",
        contract_label,
        higher_idx,
        higher_rule.label(),
        lower_idx,
        lower_rule.label()
    ))
}

/// Maximum length, in characters, of a tag key or value.
const MAX_TAG_LEN: usize = 64;

fn validate_tag_part(contract_label: &str, kind: &str, part: &str) -> Result<()> {
    let field = format!("tags.{}", kind);
    if part.trim().is_empty() {
        bail!(contract_validation_message(
            contract_label,
            &field,
            format!("tag {} must not be empty", kind)
        ));
    }
    if part.chars().count() > MAX_TAG_LEN {
        bail!(contract_validation_message(
            contract_label,
            &field,
            format!(
                "tag {} '{}' must be at most {} characters",
                kind, part, MAX_TAG_LEN
            )
        ));
    }
    Ok(())
}

impl WatchedContract {
    /// Contract type derived from the `contract_id` prefix (`'C'` → Soroban,
    /// `'G'` → Classic). Defaults to `Soroban` for unrecognised prefixes.
    pub fn contract_type(&self) -> ContractType {
        ContractType::from_contract_id(&self.contract_id).unwrap_or(ContractType::Soroban)
    }

    /// Plaintext webhook secret, if configured. Never log the result.
    pub fn webhook_secret_str(&self) -> Option<&str> {
        self.webhook_secret.as_ref().map(SecretString::expose_secret)
    }

    /// Horizon base URL used for API requests: the per-contract `horizon_url`
    /// override when set, otherwise the network default.
    pub fn horizon_base_url(&self) -> &str {
        self.horizon_url
            .as_deref()
            .unwrap_or_else(|| self.network.horizon_base_url())
            .trim_end_matches('/')
    }

    pub fn validate(&mut self) -> Result<()> {
        if self.label.trim().is_empty() {
            bail!("a contract has an empty label");
        }

        // Stellar contract addresses start with 'C', are 56 chars, and use the
        // RFC 4648 base32 alphabet in uppercase (A-Z and 2-7 only).
        let valid_charset = self
            .contract_id
            .bytes()
            .all(|b| matches!(b, b'A'..=b'Z' | b'2'..=b'7'));
        if self.contract_id.len() != 56 || !self.contract_id.starts_with('C') || !valid_charset {
            bail!(contract_validation_message(
                &self.label,
                "contract_id",
                format!(
                    "'{}' is not a valid Stellar contract address (must start with 'C', be 56 characters, and use only uppercase base32 characters A-Z and 2-7)",
                    self.contract_id
                )
            ));
        }

        // Issue #678: the shape check above (prefix/length/charset) accepts
        // strings that are not actually valid StrKey-encoded addresses — a
        // single mistyped character still passes it, but fails the CRC16
        // checksum embedded by the StrKey encoding (SEP-23). Decode and verify
        // the checksum so copy/paste typos in a contract id are caught at
        // config-load time instead of surfacing later as silent poll failures.
        if let Err(e) = verify_strkey_checksum(&self.contract_id, STRKEY_VERSION_CONTRACT) {
            bail!(contract_validation_message(
                &self.label,
                "contract_id",
                format!("'{}' failed StrKey checksum validation: {}", self.contract_id, e)
            ));
        }

        validate_webhook_headers_for(Some(&self.label), &self.webhook_headers)?;

        let parsed_url = Url::parse(&self.webhook_url).map_err(|e| {
            contract_validation_error(
                &self.label,
                "webhook_url",
                format!("'{}' is not a valid URL: {}", self.webhook_url, e),
            )
        })?;
        if parsed_url.scheme() != "http" && parsed_url.scheme() != "https" {
            bail!(contract_validation_message(
                &self.label,
                "webhook_url",
                format!("'{}' must use http or https scheme", self.webhook_url)
            ));
        }
        if parsed_url.host().is_none() {
            bail!(contract_validation_message(
                &self.label,
                "webhook_url",
                format!("'{}' has no host", self.webhook_url)
            ));
        }

        let allow_internal = self.allow_internal_webhook_urls.unwrap_or(false);
        if !allow_internal {
            if let Some(host_str) = parsed_url.host_str() {
                let is_internal = is_internal_webhook_hostname(host_str)
                    || host_str
                        .parse::<IpAddr>()
                        .is_ok_and(is_blocked_webhook_ip);
                if is_internal {
                    bail!(contract_validation_message(
                        &self.label,
                        "webhook_url",
                        format!(
                            "'{}' resolves to localhost or private IP range (SSRF prevention). Set allow_internal_webhook_urls = true to allow.",
                            self.webhook_url
                        )
                    ));
                }
            }
        }

        if self.max_alerts_per_cycle == Some(0) {
            bail!(contract_validation_message(
                &self.label,
                "max_alerts_per_cycle",
                "must be >= 1 when set"
            ));
        }

        if self.alert_cooldown_secs == Some(0) {
            bail!(contract_validation_message(
                &self.label,
                "alert_cooldown_secs",
                "must be >= 1 when set"
            ));
        }

        if self.webhook_timeout_seconds == Some(0) {
            bail!(contract_validation_message(
                &self.label,
                "webhook_timeout_seconds",
                "must be >= 1 when set"
            ));
        }

        if self.max_alerts_per_minute == Some(0) {
            bail!(contract_validation_message(
                &self.label,
                "max_alerts_per_minute",
                "must be >= 1 when set"
            ));
        }

        if let Some(alias) = &self.cursor_alias {
            if alias.trim().is_empty() {
                bail!(contract_validation_message(
                    &self.label,
                    "cursor_alias",
                    "must not be empty when set"
                ));
            }
            if alias == &self.label {
                bail!(contract_validation_message(
                    &self.label,
                    "cursor_alias",
                    "must differ from the contract label"
                ));
            }
        }

        if let Some(horizon_url) = &self.horizon_url {
            let parsed_horizon = Url::parse(horizon_url).map_err(|e| {
                contract_validation_error(
                    &self.label,
                    "horizon_url",
                    format!("'{}' is not a valid URL: {}", horizon_url, e),
                )
            })?;
            if parsed_horizon.scheme() != "http" && parsed_horizon.scheme() != "https" {
                bail!(contract_validation_message(
                    &self.label,
                    "horizon_url",
                    format!("'{}' must use http or https scheme", horizon_url)
                ));
            }
            if parsed_horizon.host().is_none() {
                bail!(contract_validation_message(
                    &self.label,
                    "horizon_url",
                    format!("'{}' has no host", horizon_url)
                ));
            }
        }

        if self.rules.is_empty() {
            bail!(contract_validation_message(
                &self.label,
                "rules",
                "at least one rule is required"
            ));
        }

        let label = self.label.clone();
        let mut seen_rule_names: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        for entry in &mut self.rules {
            match entry {
                RuleEntry::Inline(rule) => {
                    rule.validate(&label)?;
                    if let Some(name) = rule.name() {
                        if !seen_rule_names.insert(name.to_string()) {
                            bail!(contract_validation_message(
                                &label,
                                "rules.name",
                                format!(
                                    "duplicate rule name '{}' (rule names must be unique within a contract)",
                                    name
                                )
                            ));
                        }
                    }
                }
                RuleEntry::Template(name) => bail!(
                    "contract '{}': rule template '{}' was not expanded before validation",
                    label,
                    name
                ),
            }
        }

        if let Some(tags) = &self.tags {
            for (key, value) in tags {
                validate_tag_part(&self.label, "key", key)?;
                validate_tag_part(&self.label, "value", value)?;
            }
        }

        if let Some(tls) = &self.tls {
            tls.validate(&self.label)?;
        }

        if let Some(pem) = &self.webhook_tls_cert_pem {
            if pem.trim().is_empty() {
                bail!("contract '{}': webhook_tls_cert_pem must not be empty", self.label);
            }
            // #458: actually parse the PEM/DER rather than only checking for the
            // BEGIN/END markers, so `validate` catches invalid certificates before
            // `build_pinned_cert_client` fails at webhook-send time.
            reqwest::Certificate::from_pem(pem.as_bytes()).map_err(|e| {
                anyhow!(
                    "contract '{}': webhook_tls_cert_pem is not a valid PEM-encoded certificate: {}",
                    self.label,
                    e
                )
            })?;
        }

        const KNOWN_RULE_TYPES: [&str; 13] = [
            "AnyTransaction",
            "TransactionFailed",
            "InsufficientFunds",
            "SorobanInvocation",
            "LargeTransfer",
            "FunctionCalled",
            "FunctionCallCount",
            "AdminFunctionCalled",
            "HighFee",
            "SourceAccountMatch",
            "MultiSigThreshold",
            "TimeWindow",
            "LedgerSequenceRange",
        ];
        for rule_type in &self.webhook_rule_filter {
            if rule_type.trim().is_empty() {
                bail!(contract_validation_message(
                    &self.label,
                    "webhook_rule_filter",
                    "entries must not be empty"
                ));
            }
            if !KNOWN_RULE_TYPES.contains(&rule_type.as_str()) {
                bail!(contract_validation_message(
                    &self.label,
                    "webhook_rule_filter",
                    format!(
                        "unknown rule type '{}' (expected one of: {})",
                        rule_type,
                        KNOWN_RULE_TYPES.join(", ")
                    )
                ));
            }
        }

        Ok(())
    }

    /// Cross-rule lint pass for a single contract's effective rule set (Issue #676).
    ///
    /// `AlertRule::validate` only checks each rule in isolation; it cannot see that,
    /// e.g., two rules are exact duplicates, or that one threshold rule is always
    /// implied by another with a lower threshold, or that `AnyTransaction` makes every
    /// other rule in the list redundant. These combinations are not malformed on their
    /// own, but they can never add independent signal -- they are always dominated by
    /// another rule in the same list. This returns one human-readable finding per
    /// problem, each naming the contract and the offending rule indices; callers decide
    /// whether to only warn or (via `strict_rule_lints`) treat findings as errors.
    ///
    /// Call only after rule templates have been expanded: `RuleEntry::Template` entries
    /// are skipped since they carry no rule to compare.
    pub fn lint_rule_set(&self) -> Vec<String> {
        let rules: Vec<&AlertRule> = self
            .rules
            .iter()
            .filter_map(|entry| match entry {
                RuleEntry::Inline(rule) => Some(rule),
                RuleEntry::Template(_) => None,
            })
            .collect();

        let mut findings = Vec::new();

        for i in 0..rules.len() {
            for j in (i + 1)..rules.len() {
                if rules[i] == rules[j] {
                    findings.push(format!(
                        "contract '{}': rules[{}] and rules[{}] are exact duplicates ({}); they always co-fire together and the second adds no signal",
                        self.label,
                        i,
                        j,
                        rules[i].label()
                    ));
                } else if let Some(msg) = dominated_threshold_pair(&self.label, i, rules[i], j, rules[j]) {
                    findings.push(msg);
                }
            }
        }

        if rules.len() > 1 && rules.iter().any(|r| matches!(r, AlertRule::AnyTransaction { .. })) {
            findings.push(format!(
                "contract '{}': AnyTransaction is combined with {} other rule(s); AnyTransaction fires on every transaction, so the other rules never fire on their own",
                self.label,
                rules.len() - 1
            ));
        }

        findings
    }

    /// Returns `true` when alerts for `rule_type` should be delivered to this
    /// contract's webhook (Issue #553). An empty filter delivers everything.
    pub fn webhook_accepts_rule_type(&self, rule_type: &str) -> bool {
        self.webhook_rule_filter.is_empty()
            || self
                .webhook_rule_filter
                .iter()
                .any(|allowed| allowed == rule_type)
    }
}

// ── AppConfig ─────────────────────────────────────────────────────────────────

/// Maximum number of watched contracts allowed in a single configuration.
/// Exceeding this limit would create too many concurrent Horizon polling tasks,
/// potentially exhausting memory or file descriptors.
pub const MAX_CONTRACTS: usize = 100;

// Typestate pattern evaluation for AppConfig (Issue #339):
// A typestate design (`AppConfig<Unvalidated>` -> `AppConfig<Validated>`) was evaluated
// and rejected (wontfix) for the following reasons:
// 1. Ergonomics: AppConfig is a plain configuration struct passed across threads, async
//    tasks, and CLI command boundaries. Adding a type-level state parameter complicates function
//    signatures (e.g. run, run_with, run_with_shutdown) without practical safety gains, as
//    `AppConfig::from_file` already guarantees that validation occurs before execution.
// 2. Test maintenance: Many integration tests construct mock `AppConfig` instances directly
//    with minimal fields. Mandating a typestate transition or validated wrapper would add
//    needless ceremony and break test ergonomics across the workspace.
// 3. Deserialization: Serde deserialization directly into the struct remains idiomatic and clean;
//    runtime validation via `validate()` provides richer error reporting with field contexts.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    pub poll_interval_seconds: u64,
    pub contracts: Vec<WatchedContract>,
    /// Reusable named rule sets (Issue #735). Contracts reference these by name
    /// in their `rules` list (e.g. `rules = ["admin-watch"]`). References are
    /// expanded into each contract's effective `rules` list during validation.
    #[serde(default)]
    pub rule_templates: HashMap<String, Vec<AlertRule>>,
    /// Optional path to a JSON file used to persist the cursor map across restarts.
    /// When set, the poller will load cursors from this file on startup and write
    /// the updated cursor map after each poll cycle. If absent, cursors default
    /// to the Horizon keyword `now` and are not persisted.
    #[serde(default)]
    pub cursor_file: Option<String>,
    /// Maximum number of idle connections per host in the HTTP connection pool.
    /// Lower values reduce memory usage; higher values improve throughput for many contracts.
    /// Default: 10.
    #[serde(default = "default_http_pool_max_idle_per_host")]
    pub http_pool_max_idle_per_host: Option<usize>,
    /// TCP keepalive interval in seconds for idle HTTP connections.
    /// Helps detect stalled connections quickly; 0 disables keepalive.
    /// Default: 30 seconds.
    #[serde(default = "default_http_tcp_keepalive_secs")]
    pub http_tcp_keepalive_secs: Option<u64>,
    /// Enable verbose output for HTTP connection pool debug information.
    /// Only useful for troubleshooting connection issues.
    /// Default: false.
    #[serde(default)]
    pub http_connection_verbose: Option<bool>,
    /// Maximum webhooks sent per contract in a single poll cycle. Alerts above the cap
    /// are logged and suppressed, not silently dropped. Unset (default) means unlimited.
    /// A contract's own `max_alerts_per_cycle` takes precedence over this value.
    #[serde(default)]
    pub max_alerts_per_cycle: Option<u64>,
    /// Configurable HTTP User-Agent header for Horizon requests (Issue #340).
    /// Defaults to `txwatch/<version>` when unset.
    #[serde(default)]
    pub http_user_agent: Option<String>,
    /// Webhook delivery timeout in seconds (Issue #462). Applies to every contract
    /// unless overridden by a contract's own `webhook_timeout_seconds`.
    /// Defaults to 15 seconds for backward compatibility.
    #[serde(default = "default_webhook_timeout_seconds")]
    pub webhook_timeout_seconds: Option<u64>,
    /// Allow webhook URLs resolving to localhost or private IP ranges for every
    /// contract (Issue #346). Per-contract settings take precedence.
    #[serde(default)]
    pub allow_internal_webhook_urls: Option<bool>,
    /// Run an optional Horizon connectivity probe at startup (Issue #380).
    /// Warn-only: a failed probe never aborts the poller. Default: false.
    #[serde(default)]
    pub horizon_startup_check: bool,
    /// Whether suppressed (rate-limited/deduplicated) alerts are still annotated
    /// and surfaced (Issue #745). Unset means the annotation is enabled.
    #[serde(default)]
    pub include_suppressed_annotations: Option<bool>,
    /// Number of records requested per Horizon page (Issue #653). Must be within
    /// [`MIN_HORIZON_PAGE_SIZE`]..=[`MAX_HORIZON_PAGE_SIZE`].
    #[serde(default = "default_horizon_page_size")]
    pub horizon_page_size: u32,
    /// Optional path to a file where undeliverable webhook payloads are appended
    /// (dead-letter queue). Unset disables dead-lettering.
    #[serde(default)]
    pub dead_letter_file: Option<PathBuf>,
    /// Maximum size in bytes the dead-letter file may grow to before rotation.
    /// Unset means unbounded.
    #[serde(default)]
    pub dead_letter_max_bytes: Option<u64>,
    /// When enabled, rule-set lint findings are treated as validation errors
    /// instead of warnings.
    #[serde(default)]
    pub strict_rule_lints: bool,
    /// Client-side Horizon request budget shared across all contracts (Issue #652).
    ///
    /// Caps the total number of Horizon requests per minute issued by this
    /// process using a shared token bucket with a small burst allowance. When
    /// Horizon answers 429, the global poll interval is stretched
    /// multiplicatively (bounded) and the bucket capacity is temporarily
    /// shrunk, recovering gradually once Horizon answers 200s again.
    ///
    /// Must be at least [`MIN_HORIZON_MAX_REQUESTS_PER_MINUTE`]. When unset,
    /// the budget is disabled and request volume is only bounded by the
    /// per-contract concurrency semaphore.
    #[serde(default)]
    pub horizon_max_requests_per_minute: Option<u64>,
}

/// Default webhook delivery timeout in seconds (Issue #462).
pub const DEFAULT_WEBHOOK_TIMEOUT_SECONDS: u64 = 15;

/// Minimum sane floor for `horizon_max_requests_per_minute` (Issue #652).
///
/// Values below this floor would starve polling for even a single contract
/// (a 5-second poll interval needs 12 requests/minute), so they are rejected
/// during validation.
pub const MIN_HORIZON_MAX_REQUESTS_PER_MINUTE: u64 = 12;

fn default_webhook_timeout_seconds() -> Option<u64> {
    Some(DEFAULT_WEBHOOK_TIMEOUT_SECONDS)
}

fn default_horizon_page_size() -> u32 {
    DEFAULT_HORIZON_PAGE_SIZE
}

fn default_http_pool_max_idle_per_host() -> Option<usize> {
    None
}

fn default_http_tcp_keepalive_secs() -> Option<u64> {
    None
}

fn default_catchup_chunk_size() -> Option<u32> {
    Some(500)
}
}

fn deserialize_toml_with_field_context<'de, T>(raw: &'de str) -> Result<T>
where
    T: DeserializeOwned,
{
    let deserializer = toml::Deserializer::new(raw);
    serde_path_to_error::deserialize(deserializer).map_err(|error| {
        let span = error.inner().span();
        let path = error.path().to_string();
        let inner = error.into_inner();
        let message = if path.is_empty() {
            inner.to_string()
        } else {
            format!("{} (field: {})", inner, path)
        };
        match span {
            Some(range) => anyhow::Error::new(TomlSourceSpan { range }).context(message),
            None => anyhow!(message),
        }
    })
}

/// Byte range in the TOML source associated with a deserialization failure.
///
/// CLI callers can use this context to render a source excerpt without changing
/// the public shape of configuration errors.
#[derive(Debug)]
pub struct TomlSourceSpan {
    pub range: Range<usize>,
}

impl std::fmt::Display for TomlSourceSpan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("TOML source span")
    }
}

impl std::error::Error for TomlSourceSpan {}

/// Checks `cursor_file` before polling starts (#279).
///
/// - Existing file: must be readable and contain valid JSON.
/// - Missing file: its parent directory must exist and be writable.
fn validate_cursor_file(path: &str) -> Result<()> {
    let cursor_path = Path::new(path);

    if cursor_path.is_file() {
        let raw = fs::read_to_string(cursor_path)
            .with_context(|| format!("cursor_file '{}' cannot be read", path))?;
        serde_json::from_str::<serde_json::Value>(&raw)
            .with_context(|| format!("cursor_file '{}' is not valid JSON", path))?;
        return Ok(());
    }

    if cursor_path.exists() {
        bail!("cursor_file '{}' exists but is not a regular file", path);
    }

    let dir = match cursor_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    if !dir.is_dir() {
        bail!("cursor_file directory '{}' does not exist", dir.display());
    }
    check_dir_writable(dir)
}

/// Probes writability by creating and removing a uniquely named file.
fn check_dir_writable(dir: &Path) -> Result<()> {
    let probe = dir.join(format!(".txwatch-write-probe-{}", std::process::id()));
    match fs::OpenOptions::new().write(true).create_new(true).open(&probe) {
        Ok(_) => {
            let _ = fs::remove_file(&probe);
            Ok(())
        }
        Err(_) => bail!("cursor_file directory '{}' is not writable", dir.display()),
    }
}

// ── StrKey checksum validation (SEP-23, issue #678) ────────────────────────────

/// Version byte for a Stellar contract address ('C...').
const STRKEY_VERSION_CONTRACT: u8 = 0x10;
/// Version byte for a Stellar ed25519 account address ('G...').
#[allow(dead_code)]
const STRKEY_VERSION_ACCOUNT: u8 = 0x30;

const BASE32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

/// Decodes an RFC 4648 base32 string (uppercase, no padding) into raw bytes.
fn base32_decode(input: &str) -> Result<Vec<u8>> {
    let mut bits: u64 = 0;
    let mut bit_count: u32 = 0;
    let mut out = Vec::with_capacity(input.len() * 5 / 8);
    for c in input.bytes() {
        let val = BASE32_ALPHABET
            .iter()
            .position(|&b| b == c)
            .ok_or_else(|| anyhow::anyhow!("invalid base32 character '{}'", c as char))?;
        bits = (bits << 5) | val as u64;
        bit_count += 5;
        if bit_count >= 8 {
            bit_count -= 8;
            out.push(((bits >> bit_count) & 0xFF) as u8);
        }
    }
    Ok(out)
}

/// CRC16-XModem (poly 0x1021, init 0x0000, no reflect, no final xor) — the
/// checksum algorithm StrKey (SEP-23) uses.
fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

/// Decodes a StrKey-encoded address and verifies its version byte and
/// trailing CRC16 checksum (SEP-23). `expected_version` is e.g.
/// [`STRKEY_VERSION_CONTRACT`] for 'C...' addresses or
/// [`STRKEY_VERSION_ACCOUNT`] for 'G...' addresses.
fn verify_strkey_checksum(value: &str, expected_version: u8) -> Result<()> {
    let decoded = base32_decode(value)?;
    if decoded.len() < 3 {
        bail!("decoded StrKey payload too short ({} bytes)", decoded.len());
    }
    let (payload, checksum_bytes) = decoded.split_at(decoded.len() - 2);
    let version = payload[0];
    if version != expected_version {
        bail!(
            "unexpected StrKey version byte 0x{:02x} (expected 0x{:02x})",
            version,
            expected_version
        );
    }
    let expected_checksum = u16::from_le_bytes([checksum_bytes[0], checksum_bytes[1]]);
    let actual_checksum = crc16_xmodem(payload);
    if expected_checksum != actual_checksum {
        bail!(
            "checksum mismatch (expected 0x{:04x}, computed 0x{:04x})",
            expected_checksum,
            actual_checksum
        );
    }
    Ok(())
}

// ── Env-var interpolation ─────────────────────────────────────────────────────

/// Resolves a `${VAR_NAME}` reference to the corresponding environment variable.
///
/// Supported syntax: the whole value must be exactly `${VAR_NAME}`, where `VAR_NAME`
/// contains only ASCII letters, digits and underscores. Values containing no `$`
/// reference are returned unchanged. Any other `$` pattern (`$VAR` without braces,
/// `${VAR:-default}`, or a reference embedded in a longer string) is rejected with an
/// error rather than silently passed through as a literal.
fn resolve_env_interpolation(value: &str) -> Result<String> {
    if let Some(var_name) = value.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
        let valid = !var_name.is_empty()
            && var_name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            bail!(
                "unsupported env var interpolation '{}': only '${{VAR_NAME}}' is supported",
                value
            );
        }
        return std::env::var(var_name)
            .with_context(|| format!("env var '{}' referenced in config is not set", var_name));
    }
    let looks_like_reference = value
        .match_indices('$')
        .any(|(i, _)| matches!(
            value[i + 1..].chars().next(),
            Some(c) if c == '{' || c == '_' || c.is_ascii_alphabetic()
        ));
    if looks_like_reference {
        bail!(
            "unsupported env var interpolation '{}': only a value of exactly '${{VAR_NAME}}' is supported",
            value
        );
    }
    Ok(value.to_owned())
}


/// Extract environment variable references from a value without attempting resolution.
/// Returns `Some(var_name)` if the value is exactly `${VAR_NAME}`, otherwise `None`.
fn extract_env_reference(value: &str) -> Option<String> {
    if let Some(var_name) = value.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
        let valid = !var_name.is_empty()
            && var_name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if valid {
            return Some(var_name.to_string());
        }
    }
    None
}

impl AppConfig {
    /// Collect all environment variable references from the config.
    /// Returns a list of (contract_label, field_name, var_name) tuples.
    pub fn collect_env_references(&self) -> Vec<(String, String, String)> {
        let mut refs = Vec::new();
        for contract in &self.contracts {
            if let Some(secret) = &contract.webhook_secret {
                if let Some(var) = extract_env_reference(secret) {
                    refs.push((contract.label.clone(), "webhook_secret".to_string(), var));
                }
            }
            for (header_name, value) in &contract.webhook_headers {
                if let Some(var) = extract_env_reference(value) {
                    refs.push((
                        contract.label.clone(),
                        format!("webhook_header[{}]", header_name),
                        var,
                    ));
                }
            }
            if let Some(var) = extract_env_reference(&contract.webhook_url) {
                refs.push((contract.label.clone(), "webhook_url".to_string(), var));
            }
        }
        refs.sort();
        refs
    }

    /// Resolve an environment variable reference, returning `Ok(value)` if it exists
    /// or `Err(msg)` if it does not (never returns the actual value).
    pub fn resolve_env_reference(var_name: &str) -> Result<(), String> {
        std::env::var(var_name)
            .map(|_| ())
            .map_err(|_| format!("env var '{}' is not set", var_name))
    }
}

impl AppConfig {
    /// Generate a JSON Schema for the configuration's deserialized structure.
    /// Runtime checks such as file existence and cross-field validation still
    /// require `validate()` or `from_file()`.
    pub fn json_schema() -> schemars::schema::RootSchema {
        schemars::schema_for!(Self)
    }

    fn resolve_env_vars(&mut self) -> Result<()> {
        for contract in &mut self.contracts {
            if let Some(secret) = &contract.webhook_secret {
                let resolved = resolve_env_interpolation(secret)?;
                if let Some(var) = secret.strip_prefix("${").and_then(|v| v.strip_suffix('}')) {
                    // Log only the variable name, never the resolved value.
                    tracing::debug!("webhook secret loaded from env var {}", var);
                }
                contract.webhook_secret = Some(SecretString::from(resolved));
            }
            for (name, value) in &mut contract.webhook_headers {
                *value = resolve_env_interpolation(value).map_err(|e| {
                    anyhow::anyhow!(
                        "contract '{}': could not resolve webhook header '{}': {}",
                        contract.label,
                        name,
                        e
                    )
                })?;
            }
            contract.webhook_url = resolve_env_interpolation(&contract.webhook_url)?;

            // Issue #677: TLS file paths may reference an env var (e.g. when the
            // client cert/key/CA bundle path is injected at deploy time rather than
            // baked into the config file). Resolved before `TlsConfig::validate`
            // checks file existence, so `${VAR}` paths are validated the same way
            // as literal paths.
            if let Some(tls) = &mut contract.tls {
                tls.client_cert = resolve_env_interpolation(&tls.client_cert).map_err(|e| {
                    anyhow::anyhow!("contract '{}': could not resolve tls.client_cert: {}", contract.label, e)
                })?;
                tls.client_key = resolve_env_interpolation(&tls.client_key).map_err(|e| {
                    anyhow::anyhow!("contract '{}': could not resolve tls.client_key: {}", contract.label, e)
                })?;
                if let Some(ca) = &tls.ca_cert {
                    tls.ca_cert = Some(resolve_env_interpolation(ca).map_err(|e| {
                        anyhow::anyhow!("contract '{}': could not resolve tls.ca_cert: {}", contract.label, e)
                    })?);
                }
            }
        }
        Ok(())
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("cannot read config file '{}'", path.display()))?;
        // Tolerate a leading UTF-8 BOM, which some editors prepend.
        let raw = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
        let mut cfg: AppConfig = deserialize_toml_with_field_context(raw)
            .with_context(|| format!("failed to parse config file '{}'", path.display()))?;
        cfg.resolve_env_vars()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Expands template references in every contract's `rules` list into the
    /// effective inline rules, validating template names and definitions.
    ///
    /// The expanded list becomes the runtime truth: after this runs, every
    /// contract's `rules` contains only `RuleEntry::Inline` entries.
    fn expand_rule_templates(&mut self) -> Result<()> {
        // Validate template names and definitions up front so errors are
        // labelled and reported even if no contract references them.
        let mut template_names: Vec<String> = self.rule_templates.keys().cloned().collect();
        template_names.sort();
        for name in &template_names {
            if name.trim().is_empty() {
                bail!("rule_templates: template name must not be empty");
            }
            let rules = self
                .rule_templates
                .get(name)
                .cloned()
                .unwrap_or_default();
            if rules.is_empty() {
                bail!(
                    "rule_templates: template '{}' must define at least one rule",
                    name
                );
            }
            for mut rule in rules {
                rule.validate(&format!("rule_templates.{}", name))?;
            }
        }

        for contract in &mut self.contracts {
            let mut expanded: Vec<RuleEntry> = Vec::with_capacity(contract.rules.len());
            for entry in std::mem::take(&mut contract.rules) {
                match entry {
                    RuleEntry::Inline(rule) => expanded.push(RuleEntry::Inline(rule)),
                    RuleEntry::Template(name) => {
                        let template = self.rule_templates.get(&name).ok_or_else(|| {
                            anyhow!(
                                "contract '{}': unknown rule template '{}' (no such entry in \
                                 [rule_templates])",
                                contract.label,
                                name
                            )
                        })?;
                        for rule in template {
                            expanded.push(RuleEntry::Inline(rule.clone()));
                        }
                    }
                }
            }
            contract.rules = expanded;
        }
        Ok(())
    }

    pub fn validate(&mut self) -> Result<()> {
        if self.poll_interval_seconds < 5 {
            bail!("poll_interval_seconds must be >= 5");
        }
        self.expand_rule_templates()?;
        if self.poll_interval_seconds > 3600 {
            bail!("poll_interval_seconds must be <= 3600 (1 hour)");
        }
        if self.webhook_timeout_seconds == Some(0) {
            bail!("webhook_timeout_seconds must be >= 1 when set");
        }
        if let Some(max_rpm) = self.horizon_max_requests_per_minute {
            if max_rpm < MIN_HORIZON_MAX_REQUESTS_PER_MINUTE {
                bail!(
                    "horizon_max_requests_per_minute must be >= {} when set (got {})",
                    MIN_HORIZON_MAX_REQUESTS_PER_MINUTE,
                    max_rpm
                );
            }
        }
        if self.contracts.is_empty() {
            bail!("at least one [[contracts]] entry is required");
        }
        // #692: MAX_CONTRACTS is meant to cap how many contracts are actually
        // polled, i.e. the *enabled* count (see txwatch_contracts_active's
        // enabled/disabled split in metrics.rs, issue #748). Counting
        // `self.contracts.len()` here counted disabled entries too, so a
        // config with many disabled contracts and few enabled ones could be
        // rejected even though it would never exceed the poller's real
        // capacity, while the metrics/poller code elsewhere already treats
        // "enabled" as the relevant count.
        let enabled_count = self.contracts.iter().filter(|c| c.enabled).count();
        // #256: enforce the hard contract limit with a clear error message.
        if enabled_count > MAX_CONTRACTS {
            bail!(
                "too many enabled contracts: {} enabled, maximum is {} \
                 (reduce the number of enabled [[contracts]] entries)",
                enabled_count,
                MAX_CONTRACTS
            );
        }
        // #472: warn (but don't block) when the configured contract count exceeds
        // 80% of the hard cap. Living in `validate()` means this re-fires on every
        // validation, including a future hot-reload path, rather than only at startup.
        let warn_threshold = (MAX_CONTRACTS * 80) / 100;
        if enabled_count > warn_threshold {
            tracing::warn!(
                enabled_contracts = enabled_count,
                max_contracts = MAX_CONTRACTS,
                warn_threshold,
                "enabled contract count exceeds 80% of MAX_CONTRACTS; \
                 approaching the hard limit"
            );
        }
        if let Some(true) = self.allow_internal_webhook_urls {
            for contract in &mut self.contracts {
                if contract.allow_internal_webhook_urls.is_none() {
                    contract.allow_internal_webhook_urls = Some(true);
                }
            }
        }
        for contract in &mut self.contracts {
            contract.validate()?;
        }
        // Cross-rule lints (Issue #676): rule combinations that are individually
        // valid but can never add independent signal within the same contract
        // (exact duplicates, dominated thresholds, AnyTransaction shadowing).
        let lint_findings = self.rule_lint_findings();
        for finding in &lint_findings {
            tracing::warn!(target: "txwatch::rule_lint", "{}", finding);
        }
        if self.strict_rule_lints && !lint_findings.is_empty() {
            bail!(
                "strict_rule_lints is enabled and {} rule-set lint finding(s) were raised: {}",
                lint_findings.len(),
                lint_findings.join("; ")
            );
        }
        if let Some(path) = &self.cursor_file {
            validate_cursor_file(path)?;
        }
        let mut seen_labels = std::collections::HashSet::new();
        for contract in &self.contracts {
            if !seen_labels.insert(&contract.label) {
                bail!("duplicate contract label '{}'", contract.label);
            }
        }
        // The same contract_id is valid on different networks (mainnet vs testnet),
        // but not twice on the same network.
        let mut seen_ids = std::collections::HashSet::new();
        for contract in &self.contracts {
            let key = (contract.contract_id.as_str(), contract.network.as_str());
            if !seen_ids.insert(key) {
                bail!(
                    "duplicate contract_id '{}' on network '{}'",
                    contract.contract_id,
                    contract.network.as_str()
                );
            }
        }
        Ok(())
    }

    /// Aggregates [`WatchedContract::lint_rule_set`] findings across every contract
    /// (Issue #676). Intended for both the `validate()` warn/strict path and the CLI
    /// `validate` subcommand's text/JSON output.
    pub fn rule_lint_findings(&self) -> Vec<String> {
        self.contracts
            .iter()
            .flat_map(|c| c.lint_rule_set())
            .collect()
    }
}

// ── Config file watching (Issue #538) ─────────────────────────────────────────

/// Default debounce window for coalescing rapid successive config writes.
pub const DEFAULT_WATCH_DEBOUNCE: Duration = Duration::from_millis(300);

/// Returns `true` when `event` is a write-like change to `target`.
///
/// Only `Create`, `Modify` and `Write` kinds are considered; access, metadata
/// and removal events are ignored. The event must reference `target` itself
/// (not a sibling file in the same directory).
fn is_relevant_event(event: &Event, target: &Path) -> bool {
    let kind_matches = matches!(
        event.kind,
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Any
    );
    if !kind_matches {
        return false;
    }
    event.paths.iter().any(|p| p == target)
}

/// Debounces a stream of raw filesystem events into coalesced reload signals.
///
/// Each call to `wait_for_reload` blocks until at least one relevant event has
/// been observed, then keeps draining further relevant events until no new one
/// arrives within `debounce`. This collapses editor "write + rename" bursts
/// into a single reload.
struct Debouncer {
    debounce: Duration,
}

impl Debouncer {
    fn new(debounce: Duration) -> Self {
        Self { debounce }
    }

    /// Blocks until a reload should be signalled, or returns `None` if the
    /// event channel is disconnected (watcher dropped).
    fn wait_for_reload(&self, rx: &Receiver<Event>, target: &Path) -> Option<()> {
        // Block indefinitely for the first relevant event.
        loop {
            match rx.recv() {
                Ok(event) => {
                    if is_relevant_event(&event, target) {
                        break;
                    }
                }
                Err(_) => return None,
            }
        }
        // Coalesce any further relevant events arriving within the window.
        let deadline = Instant::now() + self.debounce;
        loop {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            match rx.recv_timeout(deadline - now) {
                Ok(event) => {
                    if is_relevant_event(&event, target) {
                        // Extend the window on each new relevant event.
                        continue;
                    }
                }
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        Some(())
    }
}

/// Handle returned by [`ConfigWatcher::new`].
///
/// The underlying `notify` watcher is kept alive inside this handle; dropping
/// it stops watching. Use [`ConfigWatcher::wait_for_reload`] to block until the
/// config file changes (debounced), or [`ConfigWatcher::try_recv`] for a
/// non-blocking poll.
pub struct ConfigWatcher {
    _watcher: RecommendedWatcher,
    rx: Receiver<Event>,
    target: PathBuf,
    debouncer: Debouncer,
}

impl ConfigWatcher {
    /// Starts watching `config_path` for write events.
    ///
    /// The parent directory is watched (rather than the file itself) so that
    /// editors which replace the file via rename are still detected.
    pub fn new(config_path: &Path) -> Result<Self> {
        Self::with_debounce(config_path, DEFAULT_WATCH_DEBOUNCE)
    }

    /// Like [`ConfigWatcher::new`] but with a custom debounce window.
    pub fn with_debounce(config_path: &Path, debounce: Duration) -> Result<Self> {
        let target = config_path
            .canonicalize()
            .with_context(|| format!("cannot resolve config path '{}'", config_path.display()))?;
        let parent = target
            .parent()
            .map(Path::to_path_buf)
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| PathBuf::from("."));

        let (tx, rx) = mpsc::channel::<Event>();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res {
                // Ignore send errors: the receiver was dropped, so nobody cares.
                let _ = tx.send(event);
            }
        })
        .with_context(|| {
            format!(
                "failed to create config file watcher for '{}'",
                target.display()
            )
        })?;

        watcher
            .watch(&parent, RecursiveMode::NonRecursive)
            .with_context(|| {
                format!(
                    "failed to watch config directory '{}' for changes",
                    parent.display()
                )
            })?;

        Ok(Self {
            _watcher: watcher,
            rx,
            target,
            debouncer: Debouncer::new(debounce),
        })
    }

    /// Blocks until the config file changes (after debouncing).
    ///
    /// Returns `false` if the watcher has been shut down (channel closed).
    pub fn wait_for_reload(&self) -> bool {
        self.debouncer
            .wait_for_reload(&self.rx, &self.target)
            .is_some()
    }

    /// Non-blocking check for a pending (debounced) reload.
    ///
    /// Returns `true` if a reload should be performed now. Note that this does
    /// not itself wait out the debounce window; callers that need coalescing
    /// should prefer [`ConfigWatcher::wait_for_reload`].
    pub fn try_recv(&self) -> bool {
        let mut saw_relevant = false;
        while let Ok(event) = self.rx.try_recv() {
            if is_relevant_event(&event, &self.target) {
                saw_relevant = true;
            }
        }
        saw_relevant
    }

    /// Path of the watched config file (canonicalized).
    pub fn path(&self) -> &Path {
        &self.target
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn env_interpolation_passes_plain_values_through() {
        assert_eq!(resolve_env_interpolation("plain-secret").unwrap(), "plain-secret");
        assert_eq!(resolve_env_interpolation("price$5").unwrap(), "price$5");
    }

    #[test]
    fn env_interpolation_resolves_braced_var() {
        std::env::set_var("TXWATCH_TEST_INTERP_SECRET", "s3cret");
        assert_eq!(
            resolve_env_interpolation("${TXWATCH_TEST_INTERP_SECRET}").unwrap(),
            "s3cret"
        );
    }

    #[test]
    fn env_interpolation_rejects_unsupported_patterns() {
        for bad in ["$VAR", "${VAR:-default}", "prefix-${VAR}", "${}", "${VAR}-suffix"] {
            let err = resolve_env_interpolation(bad).unwrap_err().to_string();
            assert!(err.contains("unsupported env var interpolation"), "{bad}: {err}");
        }
    }

    #[test]
    fn env_interpolation_missing_var_names_variable_for_all_supported_fields() {
        for var in [
            "TXWATCH_TEST_MISSING_URL_VAR",
            "TXWATCH_TEST_MISSING_SECRET_VAR",
            "TXWATCH_TEST_MISSING_HEADER_VAR",
        ] {
            std::env::remove_var(var);
        }

        let mut url_contract = valid_contract();
        url_contract.webhook_url = "${TXWATCH_TEST_MISSING_URL_VAR}".into();
        let err = config_with(vec![url_contract])
            .resolve_env_vars()
            .unwrap_err()
            .to_string();
        assert!(err.contains("TXWATCH_TEST_MISSING_URL_VAR"), "got: {err}");

        let mut secret_contract = valid_contract();
        secret_contract.webhook_secret = Some("${TXWATCH_TEST_MISSING_SECRET_VAR}".into());
        let err = config_with(vec![secret_contract])
            .resolve_env_vars()
            .unwrap_err()
            .to_string();
        assert!(err.contains("TXWATCH_TEST_MISSING_SECRET_VAR"), "got: {err}");

        let mut header_contract = valid_contract();
        header_contract
            .webhook_headers
            .insert("X-Api-Key".into(), "${TXWATCH_TEST_MISSING_HEADER_VAR}".into());
        let err = config_with(vec![header_contract])
            .resolve_env_vars()
            .unwrap_err()
            .to_string();
        assert!(err.contains("TXWATCH_TEST_MISSING_HEADER_VAR"), "got: {err}");
        assert!(err.contains("X-Api-Key"), "got: {err}");
    }

    #[test]
    fn secret_string_debug_and_display_are_redacted() {
        let secret = SecretString::from("super-secret-value");
        assert_eq!(format!("{secret}"), "<redacted>");
        assert_eq!(format!("{secret:?}"), "<redacted>");
        assert_eq!(secret.expose_secret(), "super-secret-value");
    }

    #[test]
    fn env_interpolation_docs_cover_every_supported_field() {
        let docs = include_str!("../../../docs/environment-variables.md");
        for field in [
            "contracts[].webhook_url",
            "contracts[].webhook_secret",
            "contracts[].webhook_headers.<name>",
        ] {
            assert!(docs.contains(field), "environment-variables.md must document {field}");
        }
        for planned in [
            "contracts[].horizon_url",
            "contracts[].tls.client_cert",
            "contracts[].tls.client_key",
            "contracts[].tls.ca_cert",
            "contracts[].webhook_tls_cert_pem",
        ] {
            assert!(
                docs.contains(planned),
                "environment-variables.md must note the not-yet-supported field {planned}"
            );
        }
    }

    fn valid_contract() -> WatchedContract {
        WatchedContract {
            label: "Test".into(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into(),
            network: Network::Testnet,
            rules: vec![RuleEntry::Inline(AlertRule::AnyTransaction { name: None })],
            webhook_url: "https://example.com/hook".into(),
            webhook_secret: None,
            webhook_headers: Default::default(),
            max_alerts_per_minute: None,
            cursor_alias: None,
            test_horizon_base_url: None,
            horizon_url: None,
            max_alerts_per_cycle: None,
            alert_cooldown_secs: None,
            rule_cooldown_overrides_secs: std::collections::HashMap::new(),
            webhook_timeout_seconds: None,
            webhook_total_deadline_seconds: None,
            allow_internal_webhook_urls: None,
            tags: None,
            tls: None,
            webhook_tls_cert_pem: None,
            webhook_rule_filter: Vec::new(),
            webhook_compress: false,
            enabled: true,
            webhook_expected_status: None,
            horizon_timeout_secs: None,
        }
    }

    #[test]
    fn enabled_defaults_to_true_and_can_be_disabled() {
        let base = r#"
label = "A"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network = "testnet"
rules = []
webhook_url = "https://example.com/hook"
"#;
        let c: WatchedContract = toml::from_str(base).unwrap();
        assert!(c.enabled);
        let c: WatchedContract = toml::from_str(&format!("{base}enabled = false")).unwrap();
        assert!(!c.enabled);
    }

    #[test]
    fn webhook_tls_cert_pem_validation() {
        let mut c = valid_contract();
        c.webhook_tls_cert_pem = Some("-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----".into());
        assert!(c.validate().is_ok());

        let mut invalid_c = valid_contract();
        invalid_c.webhook_tls_cert_pem = Some("not a pem".into());
        assert!(invalid_c.validate().is_err());
    }

    #[test]
    fn valid_config_passes() {
        let mut c = valid_contract();
        assert!(c.validate().is_ok());
    }

    /// Issue #745: the suppression-annotation knob parses explicitly and stays
    /// optional (unset means the annotation is enabled by the poller).
    #[test]
    fn include_suppressed_annotations_is_optional_and_parses() {
        let base = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label       = "Annotations"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network     = "testnet"
            webhook_url = "https://hooks.example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;

        let unset = deserialize_toml_with_field_context::<AppConfig>(base).unwrap();
        assert_eq!(unset.include_suppressed_annotations, None);

        let disabled = deserialize_toml_with_field_context::<AppConfig>(&format!(
            "include_suppressed_annotations = false\n{}",
            base
        ))
        .unwrap();
        assert_eq!(disabled.include_suppressed_annotations, Some(false));
    }

    #[test]
    fn webhook_url_rejects_internal_and_loopback_ips_by_default() {
        for url in [
            "http://127.0.0.1/hook",
            "http://localhost:8080/hook",
            "https://192.168.0.1/hook",
            "https://10.0.0.1/webhook",
            "http://[::1]:9000/alert",
        ] {
            let mut c = valid_contract();
            c.webhook_url = url.into();
            let err = c.validate().unwrap_err();
            assert!(
                err.to_string().contains("resolves to localhost or private IP range"),
                "expected rejection for {url}, got: {err}"
            );
        }
    }

    #[test]
    fn webhook_url_accepts_internal_ips_when_opted_in() {
        for url in [
            "http://127.0.0.1/hook",
            "http://localhost:8080/hook",
            "https://192.168.0.1/hook",
            "https://10.0.0.1/webhook",
            "http://[::1]:9000/alert",
        ] {
            let mut c = valid_contract();
            c.webhook_url = url.into();
            c.allow_internal_webhook_urls = Some(true);
            assert!(c.validate().is_ok(), "expected acceptance for {url}");
        }
    }

    /// #475: a global `allow_internal_webhook_urls = true` propagates to contracts
    /// that don't set their own value, while an explicit per-contract `false` is
    /// preserved and an explicit per-contract `true` stays `true`.
    #[test]
    fn global_allow_internal_webhook_urls_propagates_to_contracts() {
        let mut unset = valid_contract();
        unset.label = "Unset".into();
        unset.contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4".into();
        unset.webhook_url = "http://127.0.0.1/hook".into();
        unset.allow_internal_webhook_urls = None;

        let mut explicit_false = valid_contract();
        explicit_false.label = "ExplicitFalse".into();
        explicit_false.contract_id =
            "CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ".into();
        explicit_false.webhook_url = "https://example.com/hook".into();
        explicit_false.allow_internal_webhook_urls = Some(false);

        let mut explicit_true = valid_contract();
        explicit_true.label = "ExplicitTrue".into();
        explicit_true.contract_id =
            "CAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAODX".into();
        explicit_true.webhook_url = "https://example.com/hook".into();
        explicit_true.allow_internal_webhook_urls = Some(true);

        let mut cfg = AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            webhook_timeout_seconds: None,
            poll_interval_seconds: 10,
            contracts: vec![unset, explicit_false, explicit_true],
            rule_templates: HashMap::new(),
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            allow_internal_webhook_urls: Some(true),
            horizon_startup_check: false,
            strict_rule_lints: false,
        };
        cfg.validate().unwrap();

        assert_eq!(
            cfg.contracts[0].allow_internal_webhook_urls,
            Some(true),
            "contract without its own value should inherit the global true"
        );
        assert_eq!(
            cfg.contracts[1].allow_internal_webhook_urls,
            Some(false),
            "explicit per-contract false must not be overridden by the global true"
        );
        assert_eq!(
            cfg.contracts[2].allow_internal_webhook_urls,
            Some(true),
            "explicit per-contract true should stay true"
        );
    }

    #[test]
    fn time_window_rule_validation() {
        let mut valid_rule = AlertRule::TimeWindow {
            name: None,
            hours_utc: "09:00-17:00".into(),
            weekdays: vec!["Mon".into(), "Tue".into(), "Fri".into()],
            wrap_rule: Some("LargeTransfer".into()),
        };
        assert!(valid_rule.validate("test").is_ok());

        let mut bad_hours = AlertRule::TimeWindow {
            name: None,
            hours_utc: "25:00-17:00".into(),
            weekdays: vec!["Mon".into()],
            wrap_rule: None,
        };
        assert!(bad_hours.validate("test").is_err());

        let mut bad_weekday = AlertRule::TimeWindow {
            name: None,
            hours_utc: "09:00-17:00".into(),
            weekdays: vec!["Funday".into()],
            wrap_rule: None,
        };
        assert!(bad_weekday.validate("test").is_err());
    }

    /// #453: `wrap_rule` values that `eval_time_window` cannot evaluate must be
    /// rejected at validation time instead of silently always-firing.
    #[test]
    fn time_window_rejects_unsupported_wrap_rule() {
        for unsupported in [
            "FunctionCalled",
            "AdminFunctionCalled",
            "HighFee",
            "SourceAccountMatch",
            "NotARule",
        ] {
            let mut rule = AlertRule::TimeWindow {
                name: None,
                hours_utc: "09:00-17:00".into(),
                weekdays: vec!["Mon".into()],
                wrap_rule: Some(unsupported.into()),
            };
            let err = rule.validate("test").unwrap_err().to_string();
            assert!(
                err.contains("wrap_rule") && err.contains(unsupported),
                "expected wrap_rule rejection for '{}', got: {}",
                unsupported,
                err
            );
        }
    }

    /// #453: every rule type the evaluator actually handles is accepted.
    #[test]
    fn time_window_accepts_supported_wrap_rules() {
        for supported in [
            "TransactionFailed",
            "InsufficientFunds",
            "SorobanInvocation",
            "LargeTransfer",
            "AnyTransaction",
        ] {
            let mut rule = AlertRule::TimeWindow {
                name: None,
                hours_utc: "09:00-17:00".into(),
                weekdays: vec!["Mon".into()],
                wrap_rule: Some(supported.into()),
            };
            assert!(
                rule.validate("test").is_ok(),
                "expected '{}' to be accepted as wrap_rule",
                supported
            );
        }
    }

    /// #268: horizon_url is optional and absent by default.
    /// #269: max_alerts_per_cycle is optional and defaults to unlimited.
    #[test]
    fn max_alerts_per_cycle_defaults_to_none() {
        let mut c = valid_contract();
        assert!(c.max_alerts_per_cycle.is_none());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn alert_cooldown_secs_defaults_to_none_and_parses_from_toml() {
        let raw = r#"
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[rules]]
            type = "AnyTransaction"
        "#;
        let contract: WatchedContract = toml::from_str(raw).unwrap();
        assert_eq!(contract.alert_cooldown_secs, None);

        let contract: WatchedContract = toml::from_str(
            &raw.replace("webhook_url =", "alert_cooldown_secs = 60\nwebhook_url ="),
        )
        .unwrap();
        assert_eq!(contract.alert_cooldown_secs, Some(60));
    }

    #[test]
    fn rejects_zero_alert_cooldown_secs() {
        let mut contract = valid_contract();
        contract.alert_cooldown_secs = Some(0);
        let err = contract.validate().unwrap_err();
        assert!(
            err.to_string().contains("alert_cooldown_secs must be >= 1"),
            "got: {err}"
        );
    }

    /// #269: the global cap and per-contract override both parse from TOML.
    #[test]
    fn max_alerts_per_cycle_is_parsed_globally_and_per_contract() {
        let raw = r#"
            poll_interval_seconds = 10
            max_alerts_per_cycle = 50
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            max_alerts_per_cycle = 5
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.max_alerts_per_cycle, Some(50));
        assert_eq!(cfg.contracts[0].max_alerts_per_cycle, Some(5));
    }

    #[test]
    fn rejects_zero_max_alerts_per_cycle_on_contract() {
        let mut c = valid_contract();
        c.max_alerts_per_cycle = Some(0);
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("max_alerts_per_cycle must be >= 1"), "got: {}", err);
    }

    #[test]
    fn rejects_zero_global_max_alerts_per_cycle() {
        let mut cfg = AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            poll_interval_seconds: 10,
            contracts: vec![valid_contract()],
            rule_templates: HashMap::new(),
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: Some(0),
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            strict_rule_lints: false,
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("max_alerts_per_cycle must be >= 1"), "got: {}", err);
    }

    // ── Issue #462: webhook_timeout_seconds ──────────────────────────────────

    #[test]
    fn webhook_timeout_seconds_defaults_to_15() {
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.webhook_timeout_seconds, Some(15));
        assert_eq!(cfg.contracts[0].webhook_timeout_seconds, None);
    }

    #[test]
    fn webhook_timeout_seconds_parses_global_and_per_contract() {
        let raw = r#"
            poll_interval_seconds = 10
            webhook_timeout_seconds = 30
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            webhook_timeout_seconds = 45
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.webhook_timeout_seconds, Some(30));
        assert_eq!(cfg.contracts[0].webhook_timeout_seconds, Some(45));
    }

    #[test]
    fn rejects_zero_global_webhook_timeout_seconds() {
        let mut cfg = AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            poll_interval_seconds: 10,
            contracts: vec![valid_contract()],
            rule_templates: HashMap::new(),
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            webhook_timeout_seconds: Some(0),
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            strict_rule_lints: false,
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("webhook_timeout_seconds must be >= 1"), "got: {}", err);
    }

    #[test]
    fn rejects_zero_per_contract_webhook_timeout_seconds() {
        let mut c = valid_contract();
        c.webhook_timeout_seconds = Some(0);
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("webhook_timeout_seconds must be >= 1"), "got: {}", err);
    }

    // ── Issue #543: max_alerts_per_minute ────────────────────────────────────

    #[test]
    fn max_alerts_per_minute_defaults_to_none() {
        let mut c = valid_contract();
        assert!(c.max_alerts_per_minute.is_none());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn max_alerts_per_minute_is_parsed_from_toml() {
        let raw = r#"
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            max_alerts_per_minute = 30
            [[rules]]
            type = "AnyTransaction"
        "#;
        let c: WatchedContract = toml::from_str(raw).unwrap();
        assert_eq!(c.max_alerts_per_minute, Some(30));
    }

    #[test]
    fn rejects_zero_max_alerts_per_minute() {
        let mut c = valid_contract();
        c.max_alerts_per_minute = Some(0);
        let err = c.validate().unwrap_err();
        assert!(
            err.to_string().contains("max_alerts_per_minute must be >= 1"),
            "got: {}",
            err
        );
    }

    // ── Issue #547: cursor_alias ─────────────────────────────────────────────

    #[test]
    fn cursor_alias_defaults_to_none() {
        let mut c = valid_contract();
        assert!(c.cursor_alias.is_none());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn cursor_alias_is_parsed_from_toml() {
        let raw = r#"
            label = "NewName"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            cursor_alias = "OldName"
            [[rules]]
            type = "AnyTransaction"
        "#;
        let c: WatchedContract = toml::from_str(raw).unwrap();
        assert_eq!(c.cursor_alias.as_deref(), Some("OldName"));
    }

    #[test]
    fn horizon_page_size_is_parsed_from_toml() {
        let raw = r#"
            poll_interval_seconds = 10
            horizon_page_size = 75
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.horizon_page_size, 75);
    }

    #[test]
    fn accepts_cursor_alias_differing_from_label() {
        let mut c = valid_contract();
        c.cursor_alias = Some("OldLabel".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_empty_cursor_alias() {
        let mut c = valid_contract();
        c.cursor_alias = Some("   ".into());
        let err = c.validate().unwrap_err();
        assert!(
            err.to_string().contains("cursor_alias must not be empty"),
            "got: {}",
            err
        );
    }

    #[test]
    fn rejects_cursor_alias_equal_to_label() {
        let mut c = valid_contract();
        c.cursor_alias = Some(c.label.clone());
        let err = c.validate().unwrap_err();
        assert!(
            err.to_string().contains("cursor_alias must differ from the contract label"),
            "got: {}",
            err
        );
    }

    // ── Issue #646: cursor_alias cross-contract validation ───────────────────

    #[test]
    fn accepts_cursor_alias_referencing_existing_contract_label() {
        let old = valid_contract();
        let mut new = valid_contract();
        new.label = "NewName".into();
        new.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
        new.cursor_alias = Some(old.label.clone());
        assert!(config_with(vec![old, new]).validate().is_ok());
    }

    #[test]
    fn accepts_cursor_alias_referencing_existing_contract_id() {
        let old = valid_contract();
        let mut new = valid_contract();
        new.label = "NewName".into();
        new.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
        new.cursor_alias = Some(old.contract_id.clone());
        assert!(config_with(vec![old, new]).validate().is_ok());
    }

    #[test]
    fn rejects_dangling_cursor_alias() {
        let mut c = valid_contract();
        c.cursor_alias = Some("NoSuchContract".into());
        let err = config_with(vec![c]).validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("cursor_alias"), "got: {}", msg);
        assert!(msg.contains("NoSuchContract"), "got: {}", msg);
    }

    #[test]
    fn rejects_cursor_alias_collision() {
        let first = valid_contract();
        let mut second = valid_contract();
        second.label = "Second".into();
        second.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
        let mut third = valid_contract();
        third.label = "Third".into();
        third.contract_id = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC".into();
        second.cursor_alias = Some(first.label.clone());
        third.cursor_alias = Some(first.label.clone());
        let err = config_with(vec![first, second, third]).validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("cursor_alias"), "got: {}", msg);
        assert!(msg.contains("collision") || msg.contains("already claimed"), "got: {}", msg);
    }

    #[test]
    fn rejects_cursor_alias_self_reference_by_contract_id() {
        let mut c = valid_contract();
        c.cursor_alias = Some(c.contract_id.clone());
        let err = config_with(vec![c]).validate().unwrap_err();
        assert!(err.to_string().contains("cursor_alias"), "got: {}", err);
    }

    #[test]
    fn horizon_url_defaults_to_none() {
        let mut c = valid_contract();
        assert!(c.horizon_url.is_none());
        assert!(c.validate().is_ok());
    }

    /// #268: horizon_url is parsed from TOML.
    #[test]
    fn horizon_url_is_parsed_from_toml() {
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            horizon_url = "https://my-private-horizon.example.com"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(
            cfg.contracts[0].horizon_url.as_deref(),
            Some("https://my-private-horizon.example.com")
        );
    }

    // ── Issue #553: webhook_rule_filter ──────────────────────────────────────

    #[test]
    fn webhook_rule_filter_defaults_to_empty() {
        let raw = r#"
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[rules]]
            type = "AnyTransaction"
        "#;
        let mut c: WatchedContract = toml::from_str(raw).unwrap();
        assert!(c.webhook_rule_filter.is_empty());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn webhook_rule_filter_parses_from_toml() {
        let raw = r#"
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            webhook_rule_filter = ["LargeTransfer", "HighFee"]
            [[rules]]
            type = "AnyTransaction"
        "#;
        let mut c: WatchedContract = toml::from_str(raw).unwrap();
        assert_eq!(c.webhook_rule_filter, vec!["LargeTransfer", "HighFee"]);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn empty_webhook_rule_filter_accepts_all_rule_types() {
        let c = valid_contract();
        assert!(c.webhook_accepts_rule_type("AnyTransaction"));
        assert!(c.webhook_accepts_rule_type("LargeTransfer"));
        assert!(c.webhook_accepts_rule_type("HighFee"));
    }

    #[test]
    fn webhook_rule_filter_only_accepts_listed_rule_types() {
        let mut c = valid_contract();
        c.webhook_rule_filter = vec!["LargeTransfer".into()];
        assert!(c.webhook_accepts_rule_type("LargeTransfer"));
        assert!(!c.webhook_accepts_rule_type("HighFee"));
        assert!(!c.webhook_accepts_rule_type("AnyTransaction"));
    }

    #[test]
    fn webhook_rule_filter_matches_rule_type_labels() {
        let mut c = valid_contract();
        c.rules = vec![
            RuleEntry::Inline(AlertRule::LargeTransfer { name: None, threshold_xlm: Some(100), threshold_stroops: None, asset_code: None }),
            RuleEntry::Inline(AlertRule::HighFee { name: None, threshold_stroops: 100, threshold_xlm: None }),
        ];
        let rule_types: Vec<String> = c
            .rules
            .iter()
            .map(|entry| match entry {
                RuleEntry::Inline(rule) => rule.rule_type(),
                RuleEntry::Template(name) => name.clone(),
            })
            .collect();
        c.webhook_rule_filter = vec![rule_types[1].clone()];
        assert!(!c.webhook_accepts_rule_type(&rule_types[0]));
        assert!(c.webhook_accepts_rule_type(&rule_types[1]));
    }

    #[test]
    fn rejects_blank_webhook_rule_filter_entry() {
        let mut c = valid_contract();
        c.webhook_rule_filter = vec!["  ".into()];
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("webhook_rule_filter"), "got: {}", err);
    }

    #[test]
    fn rejects_unknown_webhook_rule_filter_entry_with_contract_label() {
        let mut c = valid_contract();
        c.label = "FilteredContract".into();
        c.webhook_rule_filter = vec!["HighFee".into(), "HighFeee".into()];
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("FilteredContract"), "got: {}", err);
        assert!(err.contains("webhook_rule_filter"), "got: {}", err);
        assert!(err.contains("HighFeee"), "got: {}", err);
    }

    #[test]
    fn accepts_known_webhook_rule_filter_entries() {
        let mut c = valid_contract();
        c.webhook_rule_filter = vec![
            "AnyTransaction".into(),
            "TransactionFailed".into(),
            "InsufficientFunds".into(),
            "SorobanInvocation".into(),
            "LargeTransfer".into(),
            "FunctionCalled".into(),
            "FunctionCallCount".into(),
            "AdminFunctionCalled".into(),
            "HighFee".into(),
            "SourceAccountMatch".into(),
            "MultiSigThreshold".into(),
            "TimeWindow".into(),
            "LedgerSequenceRange".into(),
        ];
        assert!(c.validate().is_ok());
    }

    #[test]
    fn accepts_valid_https_horizon_url() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://my-private-horizon.example.com".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn accepts_valid_http_horizon_url_for_local_replica() {
        let mut c = valid_contract();
        c.horizon_url = Some("http://127.0.0.1:8000".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_horizon_url_that_is_not_a_url() {
        let mut c = valid_contract();
        c.horizon_url = Some("not a url".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
    }

    #[test]
    fn rejects_horizon_url_with_ftp_scheme() {
        let mut c = valid_contract();
        c.horizon_url = Some("ftp://horizon.example.com".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("must use http or https"), "got: {}", err);
    }

    // ── Issue #738: strict horizon_url override validation ───────────────────

    #[test]
    fn rejects_horizon_url_with_ws_scheme() {
        let mut c = valid_contract();
        c.horizon_url = Some("ws://horizon.example.com".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
        assert!(err.to_string().contains("must use http or https"), "got: {}", err);
    }

    #[test]
    fn rejects_horizon_url_with_path_prefix() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://horizon.example.com/api/v1".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
        assert!(err.to_string().contains("must not include a path"), "got: {}", err);
    }

    #[test]
    fn rejects_horizon_url_with_query_string() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://horizon.example.com?foo=bar".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
        assert!(err.to_string().contains("must not include a query"), "got: {}", err);
    }

    #[test]
    fn rejects_horizon_url_with_fragment() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://horizon.example.com#frag".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
        assert!(err.to_string().contains("must not include a fragment"), "got: {}", err);
    }

    #[test]
    fn rejects_horizon_url_with_empty_host() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://".into());
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("horizon_url"), "got: {}", err);
    }

    #[test]
    fn accepts_horizon_url_with_trailing_slash_and_port() {
        let mut c = valid_contract();
        c.horizon_url = Some("https://horizon.example.com:8443/".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn divergent_horizon_host_emits_warning() {
        let buf = BufWriter::default();
        let sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let mut c = valid_contract();
        c.horizon_url = Some("https://my-private-horizon.example.com".into());
        tracing::subscriber::with_default(sub, || c.validate().unwrap());
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(out.contains("horizon_url override host differs"), "got: {out}");
        assert!(out.contains("my-private-horizon.example.com"), "got: {out}");
        assert!(out.contains("horizon-testnet.stellar.org"), "got: {out}");
    }

    #[test]
    fn official_horizon_host_emits_no_warning() {
        let buf = BufWriter::default();
        let sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let mut c = valid_contract();
        c.horizon_url = Some(Network::Testnet.horizon_base_url().into());
        tracing::subscriber::with_default(sub, || c.validate().unwrap());
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(!out.contains("horizon_url override host differs"), "got: {out}");
    }

    #[test]
    fn rejects_short_contract_id() {
        let mut c = valid_contract();
        c.contract_id = "CSHORT".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_contract_id_with_lowercase_letters() {
        let mut c = valid_contract();
        c.contract_id = format!("Ca{}", "A".repeat(54));
        assert_eq!(c.contract_id.len(), 56);
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("A-Z and 2-7"), "unexpected error: {}", err);
    }

    #[test]
    fn rejects_contract_id_with_digits_outside_base32() {
        let mut c = valid_contract();
        c.contract_id = format!("C1{}", "A".repeat(54));
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_non_c_contract_id() {
        let mut c = valid_contract();
        c.contract_id = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_contract_id_with_bad_checksum() {
        // Right shape (prefix/length/charset) but the trailing checksum bytes
        // don't match a CRC16-XModem over the rest — a single mistyped
        // character, which the old shape-only check let through (issue #678).
        let mut c = valid_contract();
        c.contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("StrKey checksum"), "{err}");
    }

    #[test]
    fn strkey_checksum_accepts_valid_address() {
        assert!(verify_strkey_checksum(
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            STRKEY_VERSION_CONTRACT
        )
        .is_ok());
    }

    #[test]
    fn rejects_bad_webhook_url() {
        let mut c = valid_contract();
        c.webhook_url = "ftp://bad".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_webhook_url_with_no_host() {
        let mut c = valid_contract();
        c.webhook_url = "https://".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_webhook_url_with_spaces() {
        let mut c = valid_contract();
        c.webhook_url = "https://example .com/hook".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_webhook_url_that_is_not_a_url() {
        let mut c = valid_contract();
        c.webhook_url = "not-a-url-at-all".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_webhook_url_with_ftp_scheme() {
        let mut c = valid_contract();
        c.webhook_url = "ftp://files.example.com/hook".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn accepts_valid_http_webhook_url() {
        let mut c = valid_contract();
        c.webhook_url = "http://hooks.example.com/my-webhook".into();
        assert!(c.validate().is_ok());
    }

    #[test]
    fn accepts_valid_https_webhook_url_with_path_and_query() {
        let mut c = valid_contract();
        c.webhook_url = "https://hooks.example.com/alerts?token=abc123".into();
        assert!(c.validate().is_ok());
    }

    // ── Issue #278: mTLS config ──────────────────────────────────────────────

    fn fixture_path(name: &str) -> String {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../notifier/tests/fixtures")
            .join(name)
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn tls_section_parses_from_toml_with_optional_ca() {
        let raw = format!(
            r#"
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[rules]]
            type = "AnyTransaction"
            [tls]
            client_cert = "{}"
            client_key = "{}"
            "#,
            fixture_path("client-cert.pem"),
            fixture_path("client-key.pem"),
        );
        let mut c: WatchedContract = toml::from_str(&raw).unwrap();
        assert!(c.tls.as_ref().unwrap().ca_cert.is_none());
        c.validate().unwrap();
    }

    #[test]
    fn tls_rejects_missing_client_cert_file() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: "/nonexistent/client.pem".into(),
            client_key: fixture_path("client-key.pem"),
            ca_cert: None,
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.client_cert"), "got: {}", err);
    }

    #[test]
    fn tls_rejects_missing_ca_cert_file() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: Some("/nonexistent/ca.pem".into()),
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.ca_cert"), "got: {}", err);
    }

    #[test]
    fn tls_rejects_empty_key_path() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: "  ".into(),
            ca_cert: None,
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.client_key must not be empty"), "got: {}", err);
    }

    #[test]
    fn tls_accepts_existing_files() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: Some(fixture_path("client-cert.pem")),
        });
        assert!(c.validate().is_ok());
    }

    /// #457: a cert file that exists but is not a parseable PEM certificate must
    /// be rejected by `validate`, not deferred to webhook delivery time.
    #[test]
    fn tls_rejects_unparseable_client_cert() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("not-a-certificate.txt"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: None,
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.client_cert"), "got: {}", err);
    }

    /// #457: a key file that exists but is not a parseable PKCS#8 PEM key must be
    /// rejected by `validate`.
    #[test]
    fn tls_rejects_unparseable_client_key() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("not-a-certificate.txt"),
            ca_cert: None,
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.client_key"), "got: {}", err);
    }

    /// #457: a `ca_cert` file that exists but is not a parseable PEM certificate
    /// must be rejected by `validate`.
    #[test]
    fn tls_rejects_unparseable_ca_cert() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: Some(fixture_path("not-a-certificate.txt")),
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.ca_cert"), "got: {}", err);
    }

    // ── Issue #279: cursor_file validation ───────────────────────────────────

    fn cursor_test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "txwatch-cursor-{}-{}",
            name,
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn app_config_with_cursor(cursor_file: String) -> AppConfig {
        AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            max_alerts_per_cycle: None,
            poll_interval_seconds: 10,
            contracts: vec![valid_contract()],
            rule_templates: HashMap::new(),
            cursor_file: Some(cursor_file),
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            dead_letter_file: None,
            dead_letter_max_bytes: None,
        }
    }

    #[test]
    fn cursor_file_existing_valid_json_is_accepted() {
        let dir = cursor_test_dir("valid-json");
        let file = dir.join("cursors.json");
        fs::write(&file, r#"{"CABC": "123-1"}"#).unwrap();
        let mut cfg = app_config_with_cursor(file.to_string_lossy().into_owned());
        assert!(cfg.validate().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cursor_file_round_trip_preserves_aliased_cursor() {
        let dir = cursor_test_dir("alias-round-trip");
        let file = dir.join("cursors.json");
        let old = valid_contract();
        let mut new = valid_contract();
        new.label = "Renamed".into();
        new.contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into();
        new.cursor_alias = Some(old.label.clone());
        let mut cfg = config_with(vec![old, new]);
        cfg.cursor_file = Some(file.to_string_lossy().into_owned());
        cfg.validate().unwrap();
        // Persist a cursor keyed by the alias target and reload it.
        fs::write(&file, r#"{"Test": "123-1"}"#).unwrap();
        let reloaded = AppConfig::from_file(&file);
        assert!(reloaded.is_err(), "cursor file is not a config file");
        let contents = fs::read_to_string(&file).unwrap();
        assert!(contents.contains("\"Test\""), "got: {}", contents);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cursor_file_existing_invalid_json_is_rejected() {
        let dir = cursor_test_dir("invalid-json");
        let file = dir.join("cursors.json");
        fs::write(&file, "{ not json").unwrap();
        let mut cfg = app_config_with_cursor(file.to_string_lossy().into_owned());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("is not valid JSON"), "got: {}", err);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cursor_file_missing_file_in_existing_dir_is_accepted() {
        let dir = cursor_test_dir("missing-file");
        let file = dir.join("not-yet-created.json");
        let mut cfg = app_config_with_cursor(file.to_string_lossy().into_owned());
        assert!(cfg.validate().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cursor_file_missing_directory_is_rejected() {
        let dir = cursor_test_dir("missing-dir").join("no-such-subdir");
        let file = dir.join("cursors.json");
        let mut cfg = app_config_with_cursor(file.to_string_lossy().into_owned());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("does not exist"), "got: {}", err);
    }

    #[cfg(unix)]
    #[test]
    fn cursor_file_unwritable_directory_fails_with_clear_message() {
        use std::os::unix::fs::PermissionsExt;

        let dir = cursor_test_dir("readonly-dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        let file = dir.join("cursors.json");
        let mut cfg = app_config_with_cursor(file.to_string_lossy().into_owned());
        let err = cfg.validate().unwrap_err().to_string();
        // Restore permissions so cleanup succeeds.
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        let _ = fs::remove_dir_all(&dir);
        assert!(err.contains("is not writable"), "got: {}", err);
    }

    /// #438: `label()` for a stroops-configured `LargeTransfer` rule must match
    /// `large_transfer_label`'s output exactly.
    #[test]
    fn large_transfer_label_matches_helper_for_stroops() {
        let rule = AlertRule::LargeTransfer {
            name: None,
            threshold_xlm: None,
            threshold_stroops: Some(5_000_000),
            asset_code: None,
        };
        assert_eq!(rule.label(), large_transfer_label(None, Some(5_000_000)));
        assert_eq!(rule.label(), "LargeTransfer(>=5000000 stroops / 0.5 XLM)");
    }

    /// #572: stroop labels show both the raw stroop value and the XLM equivalent.
    #[test]
    fn large_transfer_label_shows_stroops_and_xlm() {
        assert_eq!(
            large_transfer_label(None, Some(5_000_000)),
            "LargeTransfer(>=5000000 stroops / 0.5 XLM)"
        );
        assert_eq!(
            large_transfer_label(None, Some(10_000_000)),
            "LargeTransfer(>=10000000 stroops / 1 XLM)"
        );
        assert_eq!(
            large_transfer_label(None, Some(1)),
            "LargeTransfer(>=1 stroops / 0.0000001 XLM)"
        );
    }

    /// #572: XLM-configured thresholds keep the original label format.
    #[test]
    fn large_transfer_label_xlm_format_unchanged() {
        assert_eq!(large_transfer_label(Some(10_000), None), "LargeTransfer(>=10000XLM)");
        assert_eq!(large_transfer_label(None, None), "LargeTransfer");
    }

    #[test]
    fn insufficient_funds_rule_parses_from_toml() {
        let rule: AlertRule = toml::from_str("type = \"InsufficientFunds\"").unwrap();
        assert!(matches!(rule, AlertRule::InsufficientFunds { .. }));
        assert_eq!(rule.label(), "InsufficientFunds");
    }

    #[test]
    fn multi_sig_threshold_rule_parses_from_toml() {
        let rule: AlertRule = toml::from_str(
            "type = \"MultiSigThreshold\"\nmin_signers = 2",
        )
        .unwrap();
        assert!(matches!(rule, AlertRule::MultiSigThreshold { min_signers: 2, .. }));
        assert_eq!(rule.label(), "MultiSigThreshold(>2 signers)");
        assert_eq!(rule.rule_type(), "MultiSigThreshold");
    }

    #[test]
    fn multi_sig_threshold_rejects_zero_min_signers() {
        let mut contract = valid_contract();
        contract.rules = vec![RuleEntry::Inline(AlertRule::MultiSigThreshold { name: None, min_signers: 0 })];
        let error = contract.validate().unwrap_err();
        assert!(error.to_string().contains("min_signers must be > 0"));
    }

    #[test]
    fn rejects_empty_rules() {
        let mut c = valid_contract();
        c.rules = vec![];
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_zero_threshold() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::LargeTransfer { name: None, threshold_xlm: Some(0), threshold_stroops: None, asset_code: None })];
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_too_large_large_transfer_threshold() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::LargeTransfer { name: None, threshold_xlm: Some(MAX_LARGE_TRANSFER_THRESHOLD_XLM + 1), threshold_stroops: None, asset_code: None })];
        let err = c.validate().unwrap_err();
        assert!(err
            .to_string()
            .contains("LargeTransfer threshold_xlm must be <="));
    }

    #[test]
    fn rejects_empty_function_name() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::FunctionCalled {
            name: None,
            function_name: "  ".into(),
        })];
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_empty_admin_function_names() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::AdminFunctionCalled {
            name: None,
            function_names: vec![],
        })];
        assert!(c.validate().is_err());
    }

    /// Issue #18: blank entry in function_names should fail validation.
    #[test]
    fn rejects_blank_entry_in_admin_function_names() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::AdminFunctionCalled {
            name: None,
            function_names: vec!["set_admin".into(), " ".into()],
        })];
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("blank"), "expected 'blank' in error, got: {}", err);
    }

    /// Issue #18: single valid entry in function_names should pass validation.
    #[test]
    fn accepts_single_valid_admin_function_name() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::AdminFunctionCalled {
            name: None,
            function_names: vec!["set_admin".into()],
        })];
        assert!(c.validate().is_ok());
    }

    #[test]
    fn admin_function_names_normalised_to_lowercase() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::AdminFunctionCalled {
            name: None,
            function_names: vec!["Set_Admin".into(), "UPGRADE".into()],
        })];
        c.validate().unwrap();
        if let RuleEntry::Inline(AlertRule::AdminFunctionCalled { function_names, .. }) = &c.rules[0] {
            assert_eq!(function_names, &["set_admin", "upgrade"]);
        } else {
            panic!("expected AdminFunctionCalled");
        }
    }

    // ── ContractType ─────────────────────────────────────────────────────────

    #[test]
    fn contract_type_derives_from_contract_id_prefix() {
        assert_eq!(
            ContractType::from_contract_id("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"),
            Some(ContractType::Soroban)
        );
        assert_eq!(
            ContractType::from_contract_id("GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
            Some(ContractType::Classic)
        );
        assert_eq!(ContractType::from_contract_id("XABC"), None);
        assert_eq!(ContractType::from_contract_id(""), None);
    }

    #[test]
    fn contract_type_serializes_as_lowercase() {
        assert_eq!(serde_json::to_string(&ContractType::Soroban).unwrap(), "\"soroban\"");
        assert_eq!(serde_json::to_string(&ContractType::Classic).unwrap(), "\"classic\"");
        assert_eq!(
            serde_json::from_str::<ContractType>("\"soroban\"").unwrap(),
            ContractType::Soroban
        );
        assert_eq!(
            serde_json::from_str::<ContractType>("\"classic\"").unwrap(),
            ContractType::Classic
        );
    }

    #[test]
    fn watched_contract_contract_type_matches_id() {
        let c = valid_contract();
        assert_eq!(c.contract_type(), ContractType::Soroban);

        let mut classic = valid_contract();
        classic.contract_id = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into();
        assert_eq!(classic.contract_type(), ContractType::Classic);
    }

    #[test]
    fn network_urls() {
        assert!(Network::Mainnet.horizon_base_url().contains("horizon.stellar.org"));
        assert!(Network::Testnet.horizon_base_url().contains("testnet"));
        assert!(Network::Futurenet.horizon_base_url().contains("futurenet"));
    }

    #[test]
    fn network_display_names() {
        assert_eq!(Network::Mainnet.display_name(), "Stellar Mainnet");
        assert_eq!(Network::Testnet.display_name(), "Stellar Testnet");
        assert_eq!(Network::Futurenet.display_name(), "Stellar Futurenet");
    }

    #[test]
    fn network_explorer_urls() {
        assert!(Network::Mainnet.explorer_base_url().contains("public"));
        assert!(Network::Testnet.explorer_base_url().contains("testnet"));
    }

    #[test]
    fn futurenet_explorer_url_points_to_futurenet_path() {
        assert_eq!(
            Network::Futurenet.explorer_base_url(),
            "https://stellar.expert/explorer/futurenet"
        );
    }

    #[test]
    fn rejects_duplicate_labels() {
        let c = valid_contract();
        let mut cfg = AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            poll_interval_seconds: 10,
            contracts: vec![c.clone(), c],
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            cursor_file: None,
            max_alerts_per_cycle: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            strict_rule_lints: false,
            horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            dead_letter_file: None,
            dead_letter_max_bytes: None,
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("duplicate contract label"));
    }

    #[test]
    fn horizon_page_size_is_included_in_schema() {
        let schema = schemars::schema_for!(AppConfig);
        let json = serde_json::to_string(&schema).unwrap();
        assert!(json.contains("horizon_page_size"), "schema missing field: {}", json);
    }

    fn config_with(contracts: Vec<WatchedContract>) -> AppConfig {
        AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            max_alerts_per_cycle: None,
            poll_interval_seconds: 10,
            contracts,
            rule_templates: HashMap::new(),
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            dead_letter_file: None,
            dead_letter_max_bytes: None,
        }
    }

    #[test]
    fn rejects_same_label_with_different_contract_ids() {
        let first = valid_contract();
        let mut second = valid_contract();
        second.contract_id = "CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ".into();
        let err = config_with(vec![first, second]).validate().unwrap_err();
        assert!(
            err.to_string().contains("duplicate contract label 'Test'"),
            "error should name the label, got: {}",
            err
        );
    }

    #[test]
    fn accepts_same_contract_id_on_different_networks() {
        let testnet = valid_contract();
        let mut mainnet = valid_contract();
        mainnet.label = "Mainnet copy".into();
        mainnet.network = Network::Mainnet;
        assert!(config_with(vec![testnet, mainnet]).validate().is_ok());
    }

    #[test]
    fn rejects_same_contract_id_on_same_network() {
        let first = valid_contract();
        let mut second = valid_contract();
        second.label = "Other label".into();
        let err = config_with(vec![first, second]).validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("duplicate contract_id"), "got: {}", msg);
        assert!(msg.contains("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"), "got: {}", msg);
        assert!(msg.contains("testnet"), "got: {}", msg);
    }

    #[test]
    fn appconfig_validate_rejects_empty_contracts() {
        let mut cfg = AppConfig {
            include_suppressed_annotations: None,
            http_user_agent: None,
            poll_interval_seconds: 10,
            contracts: vec![],
            rule_templates: HashMap::new(),
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            cursor_file: None,
            max_alerts_per_cycle: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            strict_rule_lints: false,
            horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            dead_letter_file: None,
            dead_letter_max_bytes: None,
        };
        let err = cfg.validate().unwrap_err();
        assert!(
            err.to_string().contains("at least one"),
            "error should mention 'at least one', got: {}",
            err
        );
    }

    #[test]
    fn high_fee_threshold_xlm_normalises_to_stroops() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::HighFee { name: None, threshold_stroops: 0, threshold_xlm: Some(1) })];
        c.validate().unwrap();
        if let RuleEntry::Inline(AlertRule::HighFee { threshold_stroops, .. }) = &c.rules[0] {
            assert_eq!(*threshold_stroops, 10_000_000, "1 XLM should become 10_000_000 stroops");
        } else {
            panic!("expected HighFee");
        }
    }

    #[test]
    fn high_fee_threshold_xlm_zero_is_rejected() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::HighFee { name: None, threshold_stroops: 0, threshold_xlm: Some(0) })];
        assert!(c.validate().is_err());
    }

    #[test]
    fn high_fee_both_thresholds_is_rejected() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::HighFee { name: None, threshold_stroops: 100, threshold_xlm: Some(1) })];
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("not both"));
    }

    #[test]
    fn high_fee_neither_threshold_is_rejected() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::HighFee { name: None, threshold_stroops: 0, threshold_xlm: None })];
        assert!(c.validate().is_err());
    }

    #[test]
    fn source_account_match_accepts_valid_g_address() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::SourceAccountMatch {
            name: None,
            source_account: "G".to_string() + &"A".repeat(55),
        })];
        assert!(c.validate().is_ok());
    }

    #[test]
    fn source_account_match_rejects_wrong_length() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::SourceAccountMatch {
            name: None,
            source_account: "G".to_string() + &"A".repeat(54),
        })];
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("SourceAccountMatch"));
    }

    #[test]
    fn source_account_match_rejects_wrong_prefix() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::SourceAccountMatch {
            name: None,
            source_account: "C".to_string() + &"A".repeat(55),
        })];
        assert!(c.validate().is_err());
    }

    #[test]
    fn tags_accept_valid_key_values() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([
            ("team".to_string(), "defi".to_string()),
            ("severity".to_string(), "high".to_string()),
        ]));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn tags_accept_exactly_64_chars() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([("k".repeat(64), "v".repeat(64))]));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn tags_reject_empty_key() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([("".to_string(), "defi".to_string())]));
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("tag key must not be empty"));
    }

    #[test]
    fn tags_reject_blank_value() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([("team".to_string(), "   ".to_string())]));
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("tag value must not be empty"));
    }

    #[test]
    fn tags_reject_key_over_64_chars() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([("k".repeat(65), "v".to_string())]));
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("tag key"));
        assert!(err.to_string().contains("at most 64 characters"));
    }

    #[test]
    fn tags_reject_value_over_64_chars() {
        let mut c = valid_contract();
        c.tags = Some(HashMap::from([("team".to_string(), "v".repeat(65))]));
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("tag value"));
    }

    #[test]
    fn tags_deserialise_from_toml() {
        let raw = r#"
            label = "My Contract"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            tags = { team = "defi", env = "prod", severity = "high" }
            [[rules]]
            type = "AnyTransaction"
        "#;
        let c: WatchedContract = toml::from_str(raw).unwrap();
        let tags = c.tags.unwrap();
        assert_eq!(tags.get("team").map(String::as_str), Some("defi"));
        assert_eq!(tags.len(), 3);
    }

    #[test]
    fn source_account_match_deserialises_from_toml() {
        let raw = r#"
            type = "SourceAccountMatch"
            source_account = "GABC"
        "#;
        let rule: AlertRule = toml::from_str(raw).unwrap();
        assert!(matches!(
            rule,
            AlertRule::SourceAccountMatch { ref source_account, .. } if source_account == "GABC"
        ));
    }

    #[test]
    fn rejects_poll_interval_too_low() {
        for val in 0u64..5 {
            let mut cfg = AppConfig {
                include_suppressed_annotations: None,
                poll_interval_seconds: val,
                contracts: vec![],
                rule_templates: HashMap::new(),
                cursor_file: None,
                http_pool_max_idle_per_host: None,
                http_tcp_keepalive_secs: None,
                http_connection_verbose: None,
                max_alerts_per_cycle: None,
                http_user_agent: None,
                webhook_timeout_seconds: None,
                allow_internal_webhook_urls: None,
                horizon_startup_check: false,
                horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            };
            let err = cfg.validate().unwrap_err();
            assert!(
                err.to_string().contains("poll_interval_seconds must be >= 5"),
                "val={} should be rejected: {}", val, err
            );
        }
    }

    #[test]
    fn rejects_poll_interval_over_max() {
        let raw = r#"
            poll_interval_seconds = 9999
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        assert!(cfg.validate().is_err());
    }

    // ── Issue #653: horizon_page_size ────────────────────────────────────────

    #[test]
    fn horizon_page_size_defaults_to_200() {
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.horizon_page_size, DEFAULT_HORIZON_PAGE_SIZE);
        assert_eq!(cfg.horizon_page_size, 200);
    }

    #[test]
    fn horizon_page_size_accepts_valid_range() {
        for size in [50u32, 100, 200] {
            let raw = format!(
                r#"
                poll_interval_seconds = 10
                horizon_page_size = {}
                [[contracts]]
                label = "x"
                contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                network = "testnet"
                webhook_url = "https://example.com/hook"
                [[contracts.rules]]
                type = "AnyTransaction"
                "#,
                size
            );
            let mut cfg: AppConfig = toml::from_str(&raw).unwrap();
            assert_eq!(cfg.horizon_page_size, size);
            assert!(cfg.validate().is_ok(), "size={} should be valid", size);
        }
    }

    #[test]
    fn horizon_page_size_rejects_out_of_range() {
        for size in [0u32, 49, 201, 1000] {
            let raw = format!(
                r#"
                poll_interval_seconds = 10
                horizon_page_size = {}
                [[contracts]]
                label = "x"
                contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                network = "testnet"
                webhook_url = "https://example.com/hook"
                [[contracts.rules]]
                type = "AnyTransaction"
                "#,
                size
            );
            let mut cfg: AppConfig = toml::from_str(&raw).unwrap();
            let err = cfg.validate().unwrap_err().to_string();
            assert!(
                err.contains("horizon_page_size"),
                "size={} error should be labelled, got: {}",
                size,
                err
            );
        }
    }

    #[test]
    fn from_file_returns_err_for_missing_file() {
        let nonexistent_path = std::path::Path::new("/tmp/txwatch_nonexistent_test_config.toml");
        let result = AppConfig::from_file(nonexistent_path);
        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("txwatch_nonexistent_test_config.toml"));
    }

    #[test]
    fn from_file_handles_utf8_bom_prefix() {
        let path = std::env::temp_dir().join("txwatch_utf8_bom_test_config.toml");
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;

        let mut bytes = vec![0xEF, 0xBB, 0xBF];
        bytes.extend_from_slice(raw.as_bytes());
        std::fs::write(&path, &bytes).unwrap();
        let result = AppConfig::from_file(&path);
        let _ = std::fs::remove_file(&path);

        let cfg = result.expect("config with a leading UTF-8 BOM should parse");
        assert_eq!(cfg.poll_interval_seconds, 10);
    }

    #[test]
    fn from_file_returns_err_for_wrong_type_field() {
        let path = std::env::temp_dir().join("txwatch_wrong_type_field_test_config.toml");
        let raw = r#"
            poll_interval_seconds = "ten"
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;

        std::fs::write(&path, raw).unwrap();
        let result = AppConfig::from_file(&path);
        let _ = std::fs::remove_file(&path);

        assert!(result.is_err());
        // `{:#}` renders the full context chain, including the field path.
        let error_msg = format!("{:#}", result.unwrap_err());
        assert!(error_msg.contains("failed to parse config file"));
        assert!(error_msg.contains("field: poll_interval_seconds"));
    }

    // ── #256: MaxContractCheck tests ──────────────────────────────────────────

    /// Build an AppConfig with `n` distinct contracts for limit testing.
    fn cfg_with_n_contracts(n: usize) -> AppConfig {
        let contracts = (0..n)
            .map(|i| {
                // Generate a unique 56-char contract ID starting with 'C'.
                let suffix = format!("{:0>55}", i); // 55 zero-padded digits
                let contract_id = format!("C{}", &suffix[..55]);
                WatchedContract {
                    label: format!("Contract {}", i),
                    contract_id,
                    network: Network::Testnet,
                    rules: vec![RuleEntry::Inline(AlertRule::AnyTransaction { name: None })],
                    webhook_url: "https://example.com/hook".into(),
                    webhook_secret: None,
                    webhook_headers: Default::default(),
                    max_alerts_per_minute: None,
                    cursor_alias: None,
                    test_horizon_base_url: None,
                    horizon_url: None,
                    max_alerts_per_cycle: None,
                    alert_cooldown_secs: None,
                    rule_cooldown_overrides_secs: std::collections::HashMap::new(),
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
                }
            })
            .collect();

        AppConfig {
            include_suppressed_annotations: None,

            http_user_agent: None,
            poll_interval_seconds: 10,
            contracts,
            rule_templates: HashMap::new(),
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
            strict_rule_lints: false,
            horizon_page_size: DEFAULT_HORIZON_PAGE_SIZE,
            dead_letter_file: None,
            dead_letter_max_bytes: None,
        }
    }

    /// #256: Exactly MAX_CONTRACTS contracts should be accepted.
    #[test]
    fn accepts_exactly_max_contracts() {
        let mut cfg = cfg_with_n_contracts(MAX_CONTRACTS);
        assert!(
            cfg.validate().is_ok(),
            "exactly {} contracts should be valid",
            MAX_CONTRACTS
        );
    }

    /// #256: Exceeding MAX_CONTRACTS must return a clear error.
    #[test]
    fn rejects_more_than_max_contracts() {
        let mut cfg = cfg_with_n_contracts(MAX_CONTRACTS + 1);
        let err = cfg.validate().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("too many contracts"),
            "error should mention 'too many contracts', got: {}",
            msg
        );
        assert!(
            msg.contains(&MAX_CONTRACTS.to_string()),
            "error should mention the limit ({}), got: {}",
            MAX_CONTRACTS,
            msg
        );
    }

    /// #256: The warn threshold is 80% of MAX_CONTRACTS = 80.
    /// This test documents the threshold value so it doesn't drift silently.
    #[test]
    fn warn_threshold_is_80_percent_of_max_contracts() {
        let warn_threshold = (MAX_CONTRACTS * 80) / 100;
        assert_eq!(
            warn_threshold, 80,
            "80%% of MAX_CONTRACTS ({}) should be 80",
            MAX_CONTRACTS
        );
    }

    /// #256: A config with exactly MAX_CONTRACTS * 80 / 100 + 1 contracts (81)
    /// is valid (it should pass validation and only log a warning at startup).
    #[test]
    fn accepts_81_contracts_warn_threshold_config_is_valid() {
        let warn_threshold = (MAX_CONTRACTS * 80) / 100; // 80
        let mut cfg = cfg_with_n_contracts(warn_threshold + 1); // 81
        assert!(
            cfg.validate().is_ok(),
            "{} contracts should be valid (only a warning is emitted at startup)",
            warn_threshold + 1
        );
    }

    // ── Issue #538: config file watching ─────────────────────────────────────

    fn write_event(path: &Path) -> Event {
        Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Any),
            paths: vec![path.to_path_buf()],
            attrs: Default::default(),
        }
    }

    #[test]
    fn is_relevant_event_filters_by_path_and_kind() {
        let target = Path::new("/tmp/txwatch/config.toml");
        let other = Path::new("/tmp/txwatch/other.toml");

        assert!(is_relevant_event(&write_event(target), target));
        assert!(!is_relevant_event(&write_event(other), target));

        let access = Event {
            kind: EventKind::Access(notify::event::AccessKind::Any),
            paths: vec![target.to_path_buf()],
            attrs: Default::default(),
        };
        assert!(!is_relevant_event(&access, target));

        let create = Event {
            kind: EventKind::Create(notify::event::CreateKind::Any),
            paths: vec![target.to_path_buf()],
            attrs: Default::default(),
        };
        assert!(is_relevant_event(&create, target));
    }

    #[test]
    fn debouncer_coalesces_rapid_events_into_one_reload() {
        let target = PathBuf::from("/tmp/txwatch/config.toml");
        let (tx, rx) = mpsc::channel();
        // Three rapid writes.
        for _ in 0..3 {
            tx.send(write_event(&target)).unwrap();
        }
        let debouncer = Debouncer::new(Duration::from_millis(50));
        assert!(debouncer.wait_for_reload(&rx, &target).is_some());
        // All three events were consumed by the single debounced reload.
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn debouncer_ignores_irrelevant_events() {
        let target = PathBuf::from("/tmp/txwatch/config.toml");
        let other = PathBuf::from("/tmp/txwatch/other.toml");
        let (tx, rx) = mpsc::channel();
        tx.send(write_event(&other)).unwrap();
        tx.send(write_event(&target)).unwrap();
        let debouncer = Debouncer::new(Duration::from_millis(50));
        assert!(debouncer.wait_for_reload(&rx, &target).is_some());
    }

    #[test]
    fn debouncer_returns_none_when_channel_closes() {
        let target = PathBuf::from("/tmp/txwatch/config.toml");
        let (tx, rx) = mpsc::channel::<Event>();
        drop(tx);
        let debouncer = Debouncer::new(Duration::from_millis(50));
        assert!(debouncer.wait_for_reload(&rx, &target).is_none());
    }

    #[test]
    fn config_watcher_errors_on_missing_path() {
        let missing = std::env::temp_dir().join("txwatch-no-such-config-538.toml");
        let err = ConfigWatcher::new(&missing).err().expect("missing config must fail");
        assert!(
            format!("{:#}", err).contains("cannot resolve config path"),
            "got: {:#}",
            err
        );
    }

    #[test]
    fn config_watcher_detects_write() {
        let dir = std::env::temp_dir().join(format!("txwatch-watch-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("config.toml");
        fs::write(&file, "poll_interval_seconds = 10\n").unwrap();

        let watcher = ConfigWatcher::with_debounce(&file, Duration::from_millis(50)).unwrap();
        assert_eq!(watcher.path(), file.canonicalize().unwrap());

        fs::write(&file, "poll_interval_seconds = 20\n").unwrap();
        assert!(watcher.wait_for_reload(), "expected a reload signal");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_watcher_detects_rename_save() {
        let dir = std::env::temp_dir().join(format!("txwatch-watch-rename-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("config.toml");
        fs::write(&file, "poll_interval_seconds = 10\n").unwrap();

        let watcher = ConfigWatcher::with_debounce(&file, Duration::from_millis(100)).unwrap();

        // Simulate editor save via rename: write to temp file, then atomically rename
        let temp_file = dir.join(".config.toml.tmp");
        fs::write(&temp_file, "poll_interval_seconds = 25\n").unwrap();
        fs::rename(&temp_file, &file).unwrap();

        // Rename-save should trigger reload
        assert!(watcher.wait_for_reload(), "rename-save should trigger reload signal");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_watcher_coalesces_burst_edits() {
        let dir = std::env::temp_dir().join(format!("txwatch-watch-burst-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("config.toml");
        fs::write(&file, "poll_interval_seconds = 10\n").unwrap();

        let watcher = ConfigWatcher::with_debounce(&file, Duration::from_millis(100)).unwrap();

        // Rapid successive edits (burst)
        for i in 0..3 {
            fs::write(&file, format!("poll_interval_seconds = {}\n", 10 + i * 5)).unwrap();
            std::thread::sleep(Duration::from_millis(20)); // Write within debounce window
        }

        // All rapid edits should be coalesced into a single reload signal
        assert!(watcher.wait_for_reload(), "burst edits should produce one reload signal");

        // No additional reload should be pending (all were coalesced)
        assert!(!watcher.try_recv(), "no second reload should be pending after coalescing");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_watcher_ignores_invalid_rename_keeps_prior_state() {
        let dir = std::env::temp_dir().join(format!("txwatch-watch-invalid-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("config.toml");
        let original_content = "poll_interval_seconds = 10\n";
        fs::write(&file, original_content).unwrap();

        let watcher = ConfigWatcher::with_debounce(&file, Duration::from_millis(100)).unwrap();

        // Write invalid TOML to temp file and attempt rename
        let temp_file = dir.join(".config.toml.tmp");
        fs::write(&temp_file, "not valid toml [\n").unwrap();
        fs::rename(&temp_file, &file).unwrap();

        // The config file now contains invalid content, but watcher should still trigger a reload
        // (it's the application's responsibility to validate the new content)
        assert!(watcher.wait_for_reload(), "rename of invalid content should still trigger reload");

        // Verify the file contains the invalid content (the rename did happen)
        let contents = fs::read_to_string(&file).unwrap();
        assert!(contents.contains("not valid toml"), "file should contain the renamed invalid content");

        let _ = fs::remove_dir_all(&dir);
    }

    #[derive(Clone, Default)]
    struct BufWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for BufWriter {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
        type Writer = BufWriter;
        fn make_writer(&'a self) -> Self::Writer { self.clone() }
    }

    #[test]
    fn webhook_secret_env_var_is_logged_by_name_only() {
        std::env::set_var("TXWATCH_TEST_LOG_SECRET", "super-secret-value");
        let buf = BufWriter::default();
        let sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let mut c = valid_contract();
        c.webhook_secret = Some("${TXWATCH_TEST_LOG_SECRET}".into());
        let mut cfg = config_with(vec![c]);
        tracing::subscriber::with_default(sub, || cfg.resolve_env_vars().unwrap());
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(out.contains("webhook secret loaded from env var TXWATCH_TEST_LOG_SECRET"), "got: {out}");
        assert!(!out.contains("super-secret-value"), "secret leaked: {out}");
    }

    // ── Issue #656: contracts_dir fragments ──────────────────────────────────

    fn fragment_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "txwatch-fragments-{}-{}",
            name,
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn fragment_contract(label: &str, id: &str) -> String {
        format!(
            r#"
            [[contracts]]
            label = "{}"
            contract_id = "{}"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#,
            label, id
        )
    }

    #[test]
    fn contracts_dir_merges_fragments_after_inline_contracts_in_sorted_order() {
        let dir = fragment_dir("merge");
        let conf_d = dir.join("conf.d");
        fs::create_dir_all(&conf_d).unwrap();
        fs::write(
            conf_d.join("20-second.toml"),
            fragment_contract("Second", "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
        )
        .unwrap();
        fs::write(
            conf_d.join("10-first.toml"),
            fragment_contract("First", "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        )
        .unwrap();
        // Non-toml files are ignored.
        fs::write(conf_d.join("README.md"), "ignored").unwrap();

        let main = dir.join("config.toml");
        fs::write(
            &main,
            r#"
            poll_interval_seconds = 10
            contracts_dir = "conf.d"
            [[contracts]]
            label = "Inline"
            contract_id = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#,
        )
        .unwrap();

        let cfg = AppConfig::from_file(&main).unwrap();
        let labels: Vec<&str> = cfg.contracts.iter().map(|c| c.label.as_str()).collect();
        assert_eq!(labels, vec!["Inline", "First", "Second"]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn contracts_dir_rejects_duplicate_labels_naming_fragment() {
        let dir = fragment_dir("dup-label");
        let conf_d = dir.join("conf.d");
        fs::create_dir_all(&conf_d).unwrap();
        fs::write(
            conf_d.join("10-a.toml"),
            fragment_contract("Dup", "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        )
        .unwrap();
        fs::write(
            conf_d.join("20-b.toml"),
            fragment_contract("Dup", "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
        )
        .unwrap();
        let main = dir.join("config.toml");
        fs::write(&main, "poll_interval_seconds = 10\ncontracts_dir = \"conf.d\"\n").unwrap();

        let err = AppConfig::from_file(&main).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("20-b.toml"), "got: {msg}");
        assert!(msg.contains("Dup"), "got: {msg}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn contracts_dir_rejects_duplicate_contract_ids_naming_fragment() {
        let dir = fragment_dir("dup-id");
        let conf_d = dir.join("conf.d");
        fs::create_dir_all(&conf_d).unwrap();
        let id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        fs::write(conf_d.join("10-a.toml"), fragment_contract("A", id)).unwrap();
        fs::write(conf_d.join("20-b.toml"), fragment_contract("B", id)).unwrap();
        let main = dir.join("config.toml");
        fs::write(&main, "poll_interval_seconds = 10\ncontracts_dir = \"conf.d\"\n").unwrap();

        let err = AppConfig::from_file(&main).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("20-b.toml"), "got: {msg}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn contracts_dir_missing_directory_is_rejected() {
        let dir = fragment_dir("missing-dir");
        let main = dir.join("config.toml");
        fs::write(&main, "poll_interval_seconds = 10\ncontracts_dir = \"nope\"\n").unwrap();
        let err = AppConfig::from_file(&main).unwrap_err();
        assert!(format!("{:#}", err).contains("contracts_dir"), "got: {:#}", err);
        let _ = fs::remove_dir_all(&dir);
    }

    // ── Issue #657: require_https_webhooks ───────────────────────────────────

    #[test]
    fn http_webhook_rejected_when_global_require_https_is_on() {
        let mut c = valid_contract();
        c.webhook_url = "http://hooks.example.com/hook".into();
        let mut cfg = config_with(vec![c]);
        cfg.require_https_webhooks = true;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("http"), "got: {err}");
        assert!(err.contains("webhook_url"), "got: {err}");
    }

    #[test]
    fn per_contract_webhook_require_https_overrides_global_both_directions() {
        // Global off, per-contract on → rejected.
        let mut c = valid_contract();
        c.webhook_url = "http://hooks.example.com/hook".into();
        c.webhook_require_https = Some(true);
        let mut cfg = config_with(vec![c]);
        cfg.require_https_webhooks = false;
        assert!(cfg.validate().is_err());

        // Global on, per-contract off → accepted.
        let mut c = valid_contract();
        c.webhook_url = "http://hooks.example.com/hook".into();
        c.webhook_require_https = Some(false);
        let mut cfg = config_with(vec![c]);
        cfg.require_https_webhooks = true;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn require_https_webhooks_defaults_to_false() {
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "http://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert!(!cfg.require_https_webhooks);
        assert!(cfg.contracts[0].webhook_require_https.is_none());
    }

    // ── Issue #658: TLS material hardening ───────────────────────────────────

    #[cfg(unix)]
    #[test]
    fn tls_rejects_world_readable_client_key_with_mode_in_message() {
        use std::os::unix::fs::PermissionsExt;

        let dir = fragment_dir("tls-perms");
        let key = dir.join("client-key.pem");
        fs::copy(fixture_path("client-key.pem"), &key).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();

        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: key.to_string_lossy().into_owned(),
            ca_cert: None,
        });
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("tls.client_key"), "got: {err}");
        assert!(err.contains("644"), "expected octal mode in error, got: {err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn tls_accepts_0600_client_key() {
        use std::os::unix::fs::PermissionsExt;

        let dir = fragment_dir("tls-perms-ok");
        let key = dir.join("client-key.pem");
        fs::copy(fixture_path("client-key.pem"), &key).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();

        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: key.to_string_lossy().into_owned(),
            ca_cert: None,
        });
        assert!(c.validate().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tls_paths_are_canonicalised_after_validation() {
        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: None,
        });
        c.validate().unwrap();
        let tls = c.tls.as_ref().unwrap();
        assert_eq!(
            tls.client_cert,
            Path::new(&fixture_path("client-cert.pem")).canonicalize().unwrap().to_string_lossy()
        );
        assert_eq!(
            tls.client_key,
            Path::new(&fixture_path("client-key.pem")).canonicalize().unwrap().to_string_lossy()
        );
    }

    #[test]
    fn tls_debug_output_does_not_contain_key_material() {
        let key_bytes = fs::read(fixture_path("client-key.pem")).unwrap();
        let key_text = String::from_utf8_lossy(&key_bytes);
        let canary = key_text
            .lines()
            .find(|l| !l.starts_with("-----") && !l.trim().is_empty())
            .unwrap_or("")
            .trim()
            .to_string();
        assert!(!canary.is_empty());

        let mut c = valid_contract();
        c.tls = Some(TlsConfig {
            client_cert: fixture_path("client-cert.pem"),
            client_key: fixture_path("client-key.pem"),
            ca_cert: None,
        });
        let debug = format!("{:?}", c);
        assert!(!debug.contains(&canary), "key material leaked in Debug output");
    }
}

#[cfg(test)]
mod issue_regressions {
    use super::*;

    fn contract_for_url(webhook_url: &str) -> WatchedContract {
        toml::from_str(&format!(
            r#"
            label = "test"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = {webhook_url:?}
            rules = [{{ type = "AnyTransaction" }}]
            "#
        ))
        .expect("test contract should deserialize")
    }

    #[test]
    fn function_call_count_rejects_invalid_configuration() {
        for (name, min_count) in [(" ", 1), ("transfer", 0)] {
            assert!(AlertRule::FunctionCallCount {
                name: None,
                function_name: name.into(), min_count,
            }.validate("example").is_err());
        }
        assert!(AlertRule::FunctionCallCount {
            name: None,
            function_name: "transfer".into(), min_count: 2,
        }.validate("example").is_ok());
    }

    #[test]
    fn rule_templates_expand_to_identical_validated_rules_as_inline() {
        let raw = r#"
            poll_interval_seconds = 10

            [rule_templates]
            admin-watch = [
                { type = "AdminFunctionCalled", function_names = ["set_admin"] },
                { type = "LargeTransfer", threshold_xlm = 100 },
            ]

            [[contracts]]
            label = "Templated"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            rules = ["admin-watch", { type = "AnyTransaction" }]

            [[contracts]]
            label = "Inline"
            contract_id = "CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            rules = [
                { type = "AdminFunctionCalled", function_names = ["set_admin"] },
                { type = "LargeTransfer", threshold_xlm = 100 },
                { type = "AnyTransaction" },
            ]
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        cfg.validate().unwrap();

        let templated = &cfg.contracts[0].rules;
        let inline = &cfg.contracts[1].rules;
        assert_eq!(templated.len(), 3);
        assert_eq!(inline.len(), 3);
        for (a, b) in templated.iter().zip(inline.iter()) {
            match (a, b) {
                (RuleEntry::Inline(ra), RuleEntry::Inline(rb)) => {
                    assert_eq!(ra.label(), rb.label());
                    assert_eq!(ra.rule_type(), rb.rule_type());
                }
                _ => panic!("expected expanded inline rules after validation"),
            }
        }
    }

    #[test]
    fn unknown_rule_template_reference_names_contract() {
        let raw = r#"
            poll_interval_seconds = 10

            [[contracts]]
            label = "MyContract"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            rules = ["does-not-exist"]
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("MyContract"), "got: {err}");
        assert!(err.contains("does-not-exist"), "got: {err}");
    }

    #[test]
    fn duplicate_rule_template_names_are_rejected_with_label() {
        let raw = r#"
            poll_interval_seconds = 10

            [rule_templates]
            admin-watch = [{ type = "AnyTransaction" }]
            admin-watch = [{ type = "TransactionFailed" }]

            [[contracts]]
            label = "MyContract"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            rules = ["admin-watch"]
        "#;
        let err = toml::from_str::<AppConfig>(raw).unwrap_err().to_string();
        assert!(err.contains("admin-watch"), "got: {err}");
    }

    #[test]
    fn unknown_webhook_rule_filter_entry_fails_validation_naming_contract() {
        let raw = r#"
            poll_interval_seconds = 10

            [[contracts]]
            label = "MultiRuleContract"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            webhook_rule_filter = ["HighFee", "NotARule"]
            rules = [
                { type = "AnyTransaction" },
                { type = "HighFee", threshold_stroops = 100 },
            ]
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("MultiRuleContract"), "got: {err}");
        assert!(err.contains("webhook_rule_filter"), "got: {err}");
        assert!(err.contains("NotARule"), "got: {err}");
    }

    #[test]
    fn validates_header_names_values_and_transport_fields() {
        for (name, value) in [("Bad Name", "x"), ("X-Api-Key", "x\r\ny"), ("X-TxWatch-Signature", "x"), ("Host", "x")] {
            assert!(validate_webhook_headers(&HashMap::from([(name.into(), value.into())])).is_err());
        }
        for value in [
            "x\r",
            "x\n",
            "x\r\ny",
            "x\tvalue",
            "x\0value",
            "x\u{7f}",
            "x\u{0085}value",
        ] {
            let error = validate_webhook_headers(&HashMap::from([("X-Api-Key".into(), value.into())]))
                .expect_err("control characters must not be accepted in header values");
            assert!(error.to_string().contains("X-Api-Key"));
            assert!(error.to_string().contains("control character"));
        }
        assert!(validate_webhook_headers(&HashMap::from([("X-Api-Key".into(), "secret".into())])).is_ok());
        
        // Test case-insensitive duplicate detection with both spellings in error message
        let dup_error = validate_webhook_headers(&HashMap::from([
            ("X-Api-Key".into(), "first".into()), ("x-api-key".into(), "second".into()),
        ])).unwrap_err();
        let err_msg = dup_error.to_string();
        assert!(err_msg.contains("X-Api-Key") && err_msg.contains("x-api-key"),
            "error should mention both header spellings, got: {}", err_msg);
    }

    #[test]
    fn rejects_hostname_resolving_to_private_address() {
        let contract = contract_for_url("https://private-hook.example.test/path");
        let mut resolutions = 0;
        let error = resolve_webhook_hosts_with(&[contract], |host| {
            resolutions += 1;
            assert_eq!(host, "private-hook.example.test");
            Ok(vec!["10.23.4.5".parse().expect("valid IP")])
        })
        .expect_err("private DNS results should be rejected by default");

        assert!(error.to_string().contains("resolves to localhost or a private IP range"));
        assert_eq!(resolutions, 1, "the host should be resolved only once");
    }

    #[test]
    fn allows_and_pins_internal_dns_results_when_explicitly_enabled() {
        let mut first = contract_for_url("https://internal-hook.example.test/path");
        first.allow_internal_webhook_urls = Some(true);
        let mut second = first.clone();
        second.label = "second".into();

        let mut resolutions = 0;
        let overrides = resolve_webhook_hosts_with(&[first, second], |_| {
            resolutions += 1;
            Ok(vec!["192.168.10.12".parse().expect("valid IP")])
        })
        .expect("internal host should be allowed with explicit opt-in");

        assert_eq!(resolutions, 1, "duplicate hostnames should resolve only once");
        assert_eq!(
            overrides["internal-hook.example.test"],
            vec!["192.168.10.12:0".parse().expect("valid socket address")]
        );
    }

    #[test]
    fn toml_deserialization_errors_retain_source_spans() {
        for source in [
            include_str!("../tests/fixtures/type-mismatch.toml"),
            include_str!("../tests/fixtures/duplicate-key.toml"),
            include_str!("../tests/fixtures/malformed-toml.toml"),
        ] {
            let error = deserialize_toml_with_field_context::<AppConfig>(source)
                .expect_err("fixture should fail to deserialize");
            let span = error
                .chain()
                .find_map(|cause| cause.downcast_ref::<TomlSourceSpan>())
                .expect("deserialization error should retain its source span");
            assert!(span.range.start <= span.range.end);
            assert!(span.range.end <= source.len());
        }
    fn horizon_max_requests_per_minute_is_validated() {
        let raw = r#"
            poll_interval_seconds = 10
            horizon_max_requests_per_minute = 1
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("horizon_max_requests_per_minute must be >="),
            "got: {err}"
        );

        let raw_ok = r#"
            poll_interval_seconds = 10
            horizon_max_requests_per_minute = 60
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let mut cfg_ok: AppConfig = toml::from_str(raw_ok).unwrap();
        cfg_ok.validate().unwrap();
        assert_eq!(cfg_ok.horizon_max_requests_per_minute, Some(60));
    }

    #[test]
    fn large_transfer_asset_code_requires_threshold_stroops() {
        let mut c = valid_contract();
        c.rules = vec![RuleEntry::Inline(AlertRule::LargeTransfer {
            name: None,
            threshold_xlm: Some(100),
            threshold_stroops: None,
            asset_code: Some("USDC".into()),
        })];
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("asset_code"), "got: {err}");

        let mut ok = valid_contract();
        ok.rules = vec![RuleEntry::Inline(AlertRule::LargeTransfer {
            name: None,
            threshold_xlm: None,
            threshold_stroops: Some(5_000_000),
            asset_code: Some("USDC".into()),
        })];
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn large_transfer_asset_code_is_validated() {
        for code in ["", "   ", "TOO-LONG-ASSET", "US DC"] {
            let mut c = valid_contract();
            c.rules = vec![RuleEntry::Inline(AlertRule::LargeTransfer {
                name: None,
                threshold_xlm: None,
                threshold_stroops: Some(1),
                asset_code: Some(code.into()),
            })];
            assert!(c.validate().is_err(), "code {code:?} should be rejected");
        }
    }

    #[test]
    fn dead_letter_config_defaults_to_disabled() {
        let raw = r#"
            poll_interval_seconds = 10
            [[contracts]]
            label = "x"
            contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            network = "testnet"
            webhook_url = "https://example.com/hook"
            [[contracts.rules]]
            type = "AnyTransaction"
        "#;
        let mut cfg: AppConfig = toml::from_str(raw).unwrap();
        assert!(cfg.dead_letter_file.is_none());
        assert!(cfg.dead_letter_max_bytes.is_none());
        cfg.validate().unwrap();
    }

    #[test]
    fn dead_letter_config_accepts_valid_file_and_size() {
        let dir = std::env::temp_dir().join(format!(
            "txwatch-dead-letter-{}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("dead-letter.jsonl");
        let mut cfg = config_with(vec![valid_contract()]);
        cfg.dead_letter_file = Some(file.clone());
        cfg.dead_letter_max_bytes = Some(1024 * 1024);
        assert!(cfg.validate().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dead_letter_config_rejects_missing_directory() {
        let dir = std::env::temp_dir()
            .join(format!("txwatch-dead-letter-missing-{}", std::process::id()))
            .join("no-such-subdir");
        let mut cfg = config_with(vec![valid_contract()]);
        cfg.dead_letter_file = Some(dir.join("dead-letter.jsonl"));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("dead_letter_file"), "got: {err}");
    }

    #[test]
    fn dead_letter_config_rejects_zero_max_bytes() {
        let mut cfg = config_with(vec![valid_contract()]);
        cfg.dead_letter_file = Some(std::env::temp_dir().join("dead-letter.jsonl"));
        cfg.dead_letter_max_bytes = Some(0);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("dead_letter_max_bytes"), "got: {err}");
    }

    /// Issue #633: a TOML rule with `name = "..."` validates, includes the
    /// name in `label()`, and round-trips through JSON Schema export.
    #[test]
    fn rule_name_validates_labels_and_appears_in_schema() {
        let raw = r#"
            type = "AdminFunctionCalled"
            name = "Escrow admin drain watch"
            function_names = ["drain"]
        "#;
        let mut rule: AlertRule = toml::from_str(raw).unwrap();
        rule.validate("Escrow").unwrap();
        assert_eq!(rule.name(), Some("Escrow admin drain watch"));
        assert_eq!(
            rule.label(),
            "Escrow admin drain watch: AdminFunctionCalled([drain])"
        );
        assert_eq!(rule.rule_type(), "AdminFunctionCalled");

        let serialized = toml::to_string(&rule).unwrap();
        let round_tripped: AlertRule = toml::from_str(&serialized).unwrap();
        assert_eq!(round_tripped, rule);

        let schema = AppConfig::json_schema();
        let schema_json = serde_json::to_string(&schema).unwrap();
        assert!(
            schema_json.contains("\"name\""),
            "exported JSON schema should include rule `name` property"
        );
    }

    /// Issue #633: rule names longer than `MAX_RULE_NAME_LEN` or blank are rejected.
    #[test]
    fn rule_name_enforces_nonempty_and_max_length() {
        let mut blank = AlertRule::AnyTransaction {
            name: Some("   ".into()),
        };
        assert!(blank.validate("Test").unwrap_err().to_string().contains("rules.name"));

        let mut exact = AlertRule::AnyTransaction {
            name: Some("a".repeat(MAX_RULE_NAME_LEN)),
        };
        assert!(exact.validate("Test").is_ok());

        let mut too_long = AlertRule::AnyTransaction {
            name: Some("a".repeat(MAX_RULE_NAME_LEN + 1)),
        };
        let err = too_long.validate("Test").unwrap_err().to_string();
        assert!(err.contains("rules.name") && err.contains("60"), "got: {err}");
    }

    /// Issue #633: duplicate rule names within one contract are rejected with a
    /// labelled validation error, while different contracts may reuse names.
    #[test]
    fn duplicate_rule_names_within_contract_are_rejected() {
        let mut c = valid_contract();
        c.label = "Escrow".into();
        c.rules = vec![
            RuleEntry::Inline(AlertRule::AnyTransaction {
                name: Some("Primary watch".into()),
            }),
            RuleEntry::Inline(AlertRule::TransactionFailed {
                name: Some("Primary watch".into()),
            }),
        ];
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("contract 'Escrow'") && err.contains("duplicate rule name"),
            "expected labelled duplicate rule name error, got: {err}"
        );
    }
}
