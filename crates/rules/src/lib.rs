//! Pure rule-evaluation engine for TxWatch.
//!
//! This crate has no I/O: it deserialises Horizon transaction/operation
//! records, enriches them into [`EnrichedTransaction`] values, evaluates
//! [`AlertRule`]s, and produces [`AlertPayload`]s ready for webhook delivery.
//!
//! Issue #703: payloads always carry the decoded Horizon `result_code`
//! (nullable), and optionally append raw `envelope_xdr_ref` / `result_xdr_ref`
//! strings when the contract (or the global config) enables
//! `include_xdr_refs`. The XDR fields are appended only when Horizon actually
//! supplied them, because raw XDR materially increases payload size for
//! high-frequency rules.

use anyhow::Result;
use base64::Engine as _;
use chrono::{DateTime, Datelike, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use txwatch_config::{AlertRule, ContractType, Network};

/// Deterministic fixture timestamp helper (avoids deprecated chrono APIs).
pub(crate) fn utc(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> DateTime<Utc> {
    use chrono::TimeZone;
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .expect("valid fixture timestamp")
}

// ── Horizon wire types ────────────────────────────────────────────────────────

/// A Horizon transaction record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct HorizonTransaction {
    pub hash: String,
    pub created_at: String,
    pub successful: bool,
    pub paging_token: String,
    #[serde(default)]
    pub fee_charged: Option<String>,
    #[serde(default)]
    pub operation_count: Option<u32>,
    /// Raw base64 transaction envelope, when Horizon supplied it.
    #[serde(default)]
    pub envelope_xdr: Option<String>,
    /// Raw base64 transaction result, when Horizon supplied it.
    #[serde(default)]
    pub result_xdr: Option<String>,
    #[serde(default)]
    pub memo_type: Option<String>,
    #[serde(default)]
    pub memo: Option<String>,
    #[serde(default)]
    pub source_account: Option<String>,
    /// Ledger sequence; Horizon may emit it as a JSON string.
    #[serde(default, deserialize_with = "deserialize_optional_u32")]
    pub ledger: Option<u32>,
    /// Decorated signatures attached to the submitted envelope. Only the
    /// count is consumed (for `MultiSigThreshold`).
    #[serde(default)]
    pub signatures: Option<Vec<serde_json::Value>>,
}

fn deserialize_optional_u32<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<serde_json::Value> = Option::deserialize(deserializer)?;
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(number)) => number
            .as_u64()
            .and_then(|raw| u32::try_from(raw).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("ledger must fit in u32")),
        Some(serde_json::Value::String(raw)) => raw
            .parse::<u32>()
            .map(Some)
            .map_err(|_| serde::de::Error::custom("ledger must be a u32 in string form")),
        Some(_) => Err(serde::de::Error::custom(
            "ledger must be a number or string",
        )),
    }
}

/// A Horizon operation record (inline via `join=operations` or fetched from
/// the per-transaction operations endpoint).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct HorizonOperation {
    #[serde(rename = "type")]
    pub op_type: String,
    #[serde(default)]
    pub function: Option<String>,
    #[serde(default)]
    pub amount: Option<String>,
}

/// Extract Soroban function names and payment amounts from operation records.
///
/// Returns `(function_names, amount_stroops)`: every `invoke_host_function`
/// record contributes its function name, and the first `payment` record
/// contributes its stroop amount.
pub fn extract_soroban_details(ops: Vec<HorizonOperation>) -> (Vec<String>, Option<u64>) {
    let mut function_names = Vec::new();
    let mut amount_stroops = None;
    for op in ops {
        match op.op_type.as_str() {
            "invoke_host_function" => {
                if let Some(name) = op.function.as_deref() {
                    if !name.is_empty() && !function_names.iter().any(|f| f == name) {
                        function_names.push(name.to_string());
                    }
                }
            }
            "payment" => {
                if amount_stroops.is_none() {
                    amount_stroops = op.amount.as_deref().and_then(stroops_from_amount);
                }
            }
            _ => {}
        }
    }
    (function_names, amount_stroops)
}

/// Parse a Horizon decimal amount string ("5000.0000000") into stroops.
pub fn stroops_from_amount(amount: &str) -> Option<u64> {
    let (units, fraction) = match amount.split_once('.') {
        Some((units, fraction)) => (units, fraction),
        None => (amount, ""),
    };
    let units: u64 = units.parse().ok()?;
    let digits: Vec<char> = fraction.chars().collect();
    if digits.len() > 7 && digits[7..].iter().any(|c| *c != '0') {
        // More precision than a stroop: refuse rather than truncate silently.
        return None;
    }
    let mut padded = String::with_capacity(7);
    for digit in digits.iter().take(7) {
        padded.push(*digit);
    }
    while padded.len() < 7 {
        padded.push('0');
    }
    let fraction: u64 = padded.parse().ok()?;
    units.checked_mul(10_000_000)?.checked_add(fraction)
}

// ── Result-code decoding (#703) ──────────────────────────────────────────────

/// Horizon `txINSUFFICIENT_BALANCE` result code (decoded from `result_xdr`).
pub const TX_INSUFFICIENT_BALANCE: i32 = -7;

/// Decode the transaction result code from a base64 `result_xdr` string.
///
/// The `TransactionResult` XDR body stores `ext` (union tag) and `feeCharged`
/// before the result code, so the code occupies bytes 8..12 (big endian) of
/// the decoded envelope. Returns `None` when the XDR is absent or too short.
pub fn transaction_result_code(result_xdr: Option<&str>) -> Option<i32> {
    let raw = result_xdr?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(raw.as_bytes())
        .ok()?;
    if bytes.len() < 12 {
        return None;
    }
    Some(i32::from_be_bytes([
        bytes[8], bytes[9], bytes[10], bytes[11],
    ]))
}

// ── Enriched transactions ─────────────────────────────────────────────────────

/// A transaction enriched with everything rule evaluation needs.
#[derive(Debug, Clone, PartialEq)]
pub struct EnrichedTransaction {
    pub hash: String,
    pub timestamp: DateTime<Utc>,
    pub successful: bool,
    pub paging_token: String,
    pub function_names: Vec<String>,
    pub amount_stroops: Option<u64>,
    pub fee_charged_stroops: Option<u64>,
    pub operation_count: Option<u32>,
    pub memo_type: Option<String>,
    pub memo: Option<String>,
    pub envelope_xdr: Option<String>,
    pub result_xdr: Option<String>,
    /// Decoded Horizon result code; `None` when Horizon supplied no result XDR.
    pub result_code: Option<i32>,
    pub source_account: Option<String>,
    pub ledger_sequence: Option<u32>,
    /// Number of signatures attached to the submitted envelope.
    pub signer_count: Option<u32>,
}

impl EnrichedTransaction {
    /// Build an enriched transaction from a Horizon record plus operation
    /// details extracted by the poller.
    pub fn from_horizon(
        tx: HorizonTransaction,
        function_names: Vec<String>,
        amount_stroops: Option<u64>,
    ) -> Result<Self> {
        let timestamp = parse_created_at(&tx.created_at)?;
        let fee_charged_stroops = tx.fee_charged.as_deref().and_then(|raw| raw.parse().ok());
        let signer_count = tx
            .signatures
            .as_ref()
            .map(|signatures| signatures.len() as u32);
        Ok(Self {
            hash: tx.hash,
            timestamp,
            successful: tx.successful,
            paging_token: tx.paging_token,
            function_names,
            amount_stroops,
            fee_charged_stroops,
            operation_count: tx.operation_count,
            memo_type: tx.memo_type,
            memo: tx.memo,
            envelope_xdr: tx.envelope_xdr,
            result_code: transaction_result_code(tx.result_xdr.as_deref()),
            result_xdr: None,
            source_account: tx.source_account,
            ledger_sequence: tx.ledger,
            signer_count,
        })
    }
}

fn parse_created_at(created_at: &str) -> Result<DateTime<Utc>> {
    chrono::NaiveDateTime::parse_from_str(created_at, "%Y-%m-%dT%H:%M:%SZ")
        .map(|naive| naive.and_utc())
        .map_err(|e| anyhow::anyhow!("invalid created_at '{}': {}", created_at, e))
}

// ── Success-rate tracking (rolling window helper) ────────────────────────────

/// Rolling success-rate window for a contract.
///
/// Retained as a public helper for dashboard-side evaluation of windowed
/// health; rule evaluation itself only needs per-transaction data today.
#[derive(Debug, Clone, PartialEq)]
pub struct SuccessRateTracker {
    window: std::collections::VecDeque<bool>,
    capacity: usize,
}

impl SuccessRateTracker {
    /// Build a tracker holding the most recent `window_size` observations.
    pub fn new(window_size: usize) -> Self {
        Self {
            window: std::collections::VecDeque::with_capacity(window_size),
            capacity: window_size,
        }
    }

    /// Record one transaction outcome and return the tracker so callers can
    /// chain reads.
    pub fn record(&mut self, successful: bool) -> &Self {
        if self.window.len() == self.capacity {
            self.window.pop_front();
        }
        self.window.push_back(successful);
        self
    }

    /// Observed success ratio, or `None` before the window fills.
    pub fn success_rate(&self) -> Option<f64> {
        if self.window.len() < self.capacity || self.window.is_empty() {
            return None;
        }
        let successes = self.window.iter().filter(|ok| **ok).count();
        Some(successes as f64 / self.window.len() as f64)
    }
}

// ── Alert payloads (#703) ────────────────────────────────────────────────────

/// Context used to build alert payloads without reaching back into config.
#[derive(Debug, Clone)]
pub struct PayloadContext<'a> {
    pub contract_label: &'a str,
    pub contract_id: &'a str,
    pub network: &'a Network,
    pub horizon_base: &'a str,
    pub explorer_base: &'a str,
    pub tags: Option<&'a HashMap<String, String>>,
    /// #703: append raw `envelope_xdr_ref` / `result_xdr_ref` when true.
    pub include_xdr_refs: bool,
}

/// The webhook payload delivered for each matched rule.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AlertPayload {
    pub label: String,
    pub contract_id: String,
    #[serde(rename = "contract_type")]
    pub contract_type: String,
    pub network: String,
    pub network_passphrase: String,
    pub rule_type: String,
    pub rule_triggered: String,
    pub transaction_hash: String,
    pub function_name: Option<String>,
    pub function_names: Vec<String>,
    #[serde(rename = "amount_xlm")]
    pub amount_xlm: Option<u64>,
    pub amount_stroops: Option<u64>,
    pub fee_charged_stroops: Option<u64>,
    pub operation_count: Option<u32>,
    pub memo_type: Option<String>,
    pub memo: Option<String>,
    pub timestamp: i64,
    pub timestamp_iso: String,
    pub horizon_link: String,
    pub explorer_link: String,
    pub ledger_sequence: Option<u32>,
    pub source_account: Option<String>,
    /// #703: decoded Horizon result code, always present (nullable) so
    /// receivers can route failure taxonomies without re-fetching Horizon.
    pub result_code: Option<i32>,
    /// #703: raw base64 envelope XDR, present only when `include_xdr_refs`
    /// is enabled and Horizon supplied the envelope.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub envelope_xdr_ref: Option<String>,
    /// #703: raw base64 result XDR, gated exactly like `envelope_xdr_ref`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_xdr_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, String>>,
}

impl AlertPayload {
    /// Build the payload for one matched rule.
    pub fn new(ctx: &PayloadContext<'_>, tx: &EnrichedTransaction, rule: &AlertRule) -> Self {
        let amount_stroops = tx.amount_stroops;
        let function_name = tx.function_names.first().cloned();
        let horizon_base = ctx.horizon_base.trim_end_matches('/');
        let explorer_base = ctx.explorer_base.trim_end_matches('/');
        Self {
            label: ctx.contract_label.to_string(),
            contract_id: ctx.contract_id.to_string(),
            contract_type: ContractType::from_contract_id(ctx.contract_id)
                .map(ContractType::as_str)
                .unwrap_or("unknown")
                .to_string(),
            network: ctx.network.as_str().to_string(),
            network_passphrase: ctx.network.passphrase().to_string(),
            rule_type: rule.rule_type(),
            rule_triggered: rule.label(),
            transaction_hash: tx.hash.clone(),
            function_name,
            function_names: tx.function_names.clone(),
            amount_xlm: amount_stroops.map(|stroops| stroops / 10_000_000),
            amount_stroops,
            fee_charged_stroops: tx.fee_charged_stroops,
            operation_count: tx.operation_count,
            memo_type: tx.memo_type.clone(),
            memo: tx.memo.clone(),
            timestamp: tx.timestamp.timestamp(),
            timestamp_iso: tx.timestamp.to_rfc3339(),
            horizon_link: format!("{horizon_base}/transactions/{}", tx.hash),
            explorer_link: format!("{explorer_base}/tx/{}", tx.hash),
            ledger_sequence: tx.ledger_sequence,
            source_account: tx.source_account.clone(),
            result_code: tx.result_code,
            envelope_xdr_ref: ctx
                .include_xdr_refs
                .then(|| tx.envelope_xdr.clone())
                .flatten(),
            result_xdr_ref: ctx
                .include_xdr_refs
                .then(|| tx.result_xdr.clone())
                .flatten(),
            tags: ctx.tags.cloned(),
        }
    }
}

// ── Rule evaluation ──────────────────────────────────────────────────────────

/// Evaluate every rule against one enriched transaction and build a payload
/// for each match.
///
/// `include_xdr_refs` (#703) controls whether raw XDR reference fields are
/// appended to the produced payloads.
pub fn evaluate(
    label: &str,
    contract_id: &str,
    network: &Network,
    horizon_base: &str,
    explorer_base: &str,
    rules: &[AlertRule],
    tags: Option<&HashMap<String, String>>,
    include_xdr_refs: bool,
    tx: &EnrichedTransaction,
) -> Vec<AlertPayload> {
    let ctx = PayloadContext {
        contract_label: label,
        contract_id,
        network,
        horizon_base,
        explorer_base,
        tags,
        include_xdr_refs,
    };
    rules
        .iter()
        .filter(|rule| eval_rule(rule, tx))
        .map(|rule| AlertPayload::new(&ctx, tx, rule))
        .collect()
}

/// Evaluate a single rule against a transaction.
pub fn eval_rule(rule: &AlertRule, tx: &EnrichedTransaction) -> bool {
    use AlertRule::*;
    match rule {
        AnyTransaction => true,
        TransactionFailed => !tx.successful,
        InsufficientFunds => !tx.successful && tx.result_code == Some(TX_INSUFFICIENT_BALANCE),
        SorobanInvocation => !tx.function_names.is_empty(),
        LargeTransfer {
            threshold_stroops,
            threshold_xlm,
        } => {
            let amount = tx.amount_stroops.unwrap_or(0);
            match (threshold_stroops, threshold_xlm) {
                (Some(stroops), _) => amount >= *stroops,
                (None, Some(xlm)) => amount >= xlm.saturating_mul(10_000_000),
                (None, None) => false,
            }
        }
        FunctionCalled { function_name } => {
            tx.function_names.iter().any(|name| name == function_name)
        }
        FunctionCallCount {
            function_name,
            min_count,
        } => {
            let observed = tx
                .function_names
                .iter()
                .filter(|name| *name == function_name)
                .count() as u32;
            observed >= *min_count
        }
        AdminFunctionCalled { function_names } => {
            let lowered: Vec<String> = function_names
                .iter()
                .map(|name| name.to_lowercase())
                .collect();
            tx.function_names
                .iter()
                .any(|name| lowered.contains(&name.to_lowercase()))
        }
        HighFee {
            threshold_stroops,
            threshold_xlm,
        } => {
            let fee = tx.fee_charged_stroops.unwrap_or(0);
            match (threshold_stroops, threshold_xlm) {
                (Some(stroops), _) => fee >= *stroops,
                (None, Some(xlm)) => fee >= xlm.saturating_mul(10_000_000),
                (None, None) => false,
            }
        }
        SourceAccountMatch { source_account } => {
            tx.source_account.as_deref() == Some(source_account)
        }
        MultiSigThreshold { min_signers } => tx.signer_count.unwrap_or(0) > *min_signers,
        TimeWindow {
            hours_utc,
            weekdays,
            wrap_rule,
        } => {
            let in_hours = time_window_contains(hours_utc, tx.timestamp);
            let in_days = weekdays_is_empty_or_contains(weekdays, tx.timestamp);
            if !(in_hours && in_days) {
                return false;
            }
            match wrap_rule.as_deref() {
                None => true,
                Some("TransactionFailed") => !tx.successful,
                Some("InsufficientFunds") => {
                    !tx.successful && tx.result_code == Some(TX_INSUFFICIENT_BALANCE)
                }
                Some("SorobanInvocation") => !tx.function_names.is_empty(),
                Some("LargeTransfer") => eval_rule(
                    &AlertRule::LargeTransfer {
                        threshold_stroops: Some(1),
                        threshold_xlm: None,
                    },
                    tx,
                ),
                Some("AnyTransaction") => true,
                Some(_) => false,
            }
        }
        LedgerSequenceRange { from, to } => tx
            .ledger_sequence
            .map(|ledger| ledger >= *from && ledger <= *to)
            .unwrap_or(false),
    }
}

fn time_window_contains(hours_utc: &str, timestamp: DateTime<Utc>) -> bool {
    let Some((start, end)) = hours_utc.split_once('-') else {
        return false;
    };
    let parse = |value: &str| -> Option<(u32, u32)> {
        let (h, m) = value.split_once(':')?;
        Some((h.parse().ok()?, m.parse().ok()?))
    };
    let (Some((sh, sm)), Some((eh, em))) = (parse(start), parse(end)) else {
        return false;
    };
    let minute = timestamp.hour() as u32 * 60 + timestamp.minute() as u32;
    let window_start = sh * 60 + sm;
    let window_end = eh * 60 + em;
    if window_start <= window_end {
        minute >= window_start && minute <= window_end
    } else {
        // Overnight window wraps midnight.
        minute >= window_start || minute <= window_end
    }
}

fn weekdays_is_empty_or_contains(weekdays: &[String], timestamp: DateTime<Utc>) -> bool {
    if weekdays.is_empty() {
        return true;
    }
    let day = match timestamp.weekday() {
        chrono::Weekday::Mon => "mon",
        chrono::Weekday::Tue => "tue",
        chrono::Weekday::Wed => "wed",
        chrono::Weekday::Thu => "thu",
        chrono::Weekday::Fri => "fri",
        chrono::Weekday::Sat => "sat",
        chrono::Weekday::Sun => "sun",
    };
    weekdays.iter().any(|weekday| weekday.to_lowercase() == day)
}

// ── Golden contract fixtures (#702) ───────────────────────────────────────────

/// One representative rule of every variant, in catalogue order.
///
/// Used by the contract-fixture tests to generate `rules-v1.toml`, keeping
/// core and the sibling web dashboard aligned on rule wire shapes.
pub fn golden_rules_fixture() -> Vec<AlertRule> {
    use AlertRule::*;
    vec![
        AnyTransaction,
        TransactionFailed,
        InsufficientFunds,
        SorobanInvocation,
        LargeTransfer {
            threshold_xlm: Some(10_000),
            threshold_stroops: None,
        },
        FunctionCalled {
            function_name: "withdraw".into(),
        },
        FunctionCallCount {
            function_name: "deposit".into(),
            min_count: 2,
        },
        AdminFunctionCalled {
            function_names: vec!["set_admin".into()],
        },
        HighFee {
            threshold_stroops: Some(100_000),
            threshold_xlm: None,
        },
        SourceAccountMatch {
            source_account: "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF".into(),
        },
        MultiSigThreshold { min_signers: 2 },
        TimeWindow {
            hours_utc: "09:00-17:00".into(),
            weekdays: vec!["Mon".into()],
            wrap_rule: None,
        },
        LedgerSequenceRange {
            from: 1_000,
            to: 2_000,
        },
    ]
}

/// A representative enriched transaction used to generate `payload-v1.json`.
///
/// Every optional field is populated so the fixture pins the full payload
/// wire shape, including the #703 `result_code` and XDR reference fields.
pub fn golden_transaction_fixture() -> EnrichedTransaction {
    EnrichedTransaction {
        hash: "fixture-hash-0001".into(),
        timestamp: utc(2026, 12, 21, 12, 0, 0),
        successful: false,
        paging_token: "424242".into(),
        function_names: vec!["withdraw".into()],
        amount_stroops: Some(150_000_000_000),
        fee_charged_stroops: Some(50_000),
        operation_count: Some(2),
        memo_type: Some("text".into()),
        memo: Some("fixture-memo".into()),
        envelope_xdr: Some("fixture-envelope-xdr".into()),
        result_xdr: Some("fixture-result-xdr".into()),
        result_code: Some(TX_INSUFFICIENT_BALANCE),
        source_account: Some("GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF".into()),
        ledger_sequence: Some(123_456),
        signer_count: Some(3),
    }
}

/// Golden payload context used to generate `payload-v1.json`.
pub fn golden_payload_context_fixture<'a>(
    network: &'a Network,
    tags: &'a HashMap<String, String>,
) -> PayloadContext<'a> {
    PayloadContext {
        contract_label: "Fixture Contract",
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        network,
        horizon_base: "https://horizon-testnet.stellar.org",
        explorer_base: "https://stellar.expert/explorer/testnet",
        tags: Some(tags),
        include_xdr_refs: true,
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    const NETWORK: Network = Network::Testnet;
    const HORIZON: &str = "https://horizon-testnet.stellar.org";
    const EXPLORER: &str = "https://stellar.expert/explorer/testnet";
    const ACCOUNT: &str = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";

    fn horizon_tx(hash: &str, successful: bool) -> HorizonTransaction {
        HorizonTransaction {
            hash: hash.into(),
            created_at: "2024-06-01T10:00:00Z".into(),
            successful,
            paging_token: "1".into(),
            fee_charged: Some("50000".into()),
            operation_count: Some(2),
            envelope_xdr: None,
            result_xdr: None,
            memo_type: Some("text".into()),
            memo: Some("order-1234".into()),
            source_account: Some(ACCOUNT.into()),
            ledger: Some(123_456),
            signatures: Some(vec![
                serde_json::json!({ "hint": "aaaa" }),
                serde_json::json!({ "hint": "bbbb" }),
                serde_json::json!({ "hint": "cccc" }),
            ]),
        }
    }

    fn make_tx(successful: bool) -> EnrichedTransaction {
        EnrichedTransaction::from_horizon(horizon_tx("abc123", successful), vec![], None)
            .expect("enrichment should succeed")
    }

    fn evaluate_fixture(
        rules: &[AlertRule],
        tx: &EnrichedTransaction,
        include_xdr_refs: bool,
    ) -> Vec<AlertPayload> {
        evaluate(
            "Fixture Contract",
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            &NETWORK,
            HORIZON,
            EXPLORER,
            rules,
            None,
            include_xdr_refs,
            tx,
        )
    }

    // ── Enrichment ───────────────────────────────────────────────────────────

    #[test]
    fn from_horizon_populates_fee_ledger_signers_and_result_code() {
        let mut tx = horizon_tx("abc123", true);
        tx.result_xdr = Some(result_xdr_with_code(0));
        let enriched =
            EnrichedTransaction::from_horizon(tx, vec!["withdraw".into()], Some(1_000)).unwrap();
        assert_eq!(enriched.fee_charged_stroops, Some(50_000));
        assert_eq!(enriched.operation_count, Some(2));
        assert_eq!(enriched.ledger_sequence, Some(123_456));
        assert_eq!(enriched.signer_count, Some(3));
        assert_eq!(enriched.result_code, Some(0));
        assert_eq!(enriched.timestamp.to_rfc3339(), "2024-06-01T10:00:00+00:00");
    }

    #[test]
    fn from_horizon_rejects_invalid_created_at() {
        let mut tx = horizon_tx("abc123", true);
        tx.created_at = "not-a-timestamp".into();
        assert!(EnrichedTransaction::from_horizon(tx, vec![], None).is_err());
    }

    #[test]
    fn ledger_deserialises_from_string_or_number() {
        let base = serde_json::to_value(horizon_tx("abc123", true)).unwrap();
        let as_number: HorizonTransaction =
            serde_json::from_value(base.clone()).expect("numeric ledger parses");
        assert_eq!(as_number.ledger, Some(123_456));
        base.as_object_mut()
            .unwrap()
            .insert("ledger".to_string(), serde_json::json!("123456"));
        let as_string: HorizonTransaction =
            serde_json::from_value(base).expect("string ledger parses");
        assert_eq!(as_string.ledger, Some(123_456));
    }

    fn result_xdr_with_code(code: i32) -> String {
        let mut bytes = vec![0u8; 8];
        bytes.extend_from_slice(&code.to_be_bytes());
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    // ── result_code decoding (#703) ──────────────────────────────────────────

    #[test]
    fn result_code_decodes_insufficient_balance() {
        assert_eq!(
            transaction_result_code(Some(&result_xdr_with_code(TX_INSUFFICIENT_BALANCE))),
            Some(TX_INSUFFICIENT_BALANCE)
        );
    }

    #[test]
    fn result_code_is_none_for_missing_or_short_xdr() {
        assert_eq!(transaction_result_code(None), None);
        assert_eq!(transaction_result_code(Some("AAAA")), None);
        assert_eq!(transaction_result_code(Some("not base64 !!!")), None);
    }

    // ── Rule evaluation ──────────────────────────────────────────────────────

    #[test]
    fn insufficient_funds_fires_only_for_code_neg7_failures() {
        let mut tx = make_tx(false);
        assert!(evaluate_fixture(&[AlertRule::InsufficientFunds], &tx, false).is_empty());
        tx.result_code = Some(TX_INSUFFICIENT_BALANCE);
        assert_eq!(
            evaluate_fixture(&[AlertRule::InsufficientFunds], &tx, false).len(),
            1
        );
        tx.successful = true;
        assert!(evaluate_fixture(&[AlertRule::InsufficientFunds], &tx, false).is_empty());
    }

    #[test]
    fn multi_sig_threshold_counts_envelope_signatures_strictly_above() {
        let mut tx = make_tx(true);
        tx.signer_count = Some(3);
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::MultiSigThreshold { min_signers: 2 }],
                &tx,
                false
            )
            .len(),
            1
        );
        tx.signer_count = Some(2);
        assert!(evaluate_fixture(
            &[AlertRule::MultiSigThreshold { min_signers: 2 }],
            &tx,
            false
        )
        .is_empty());
        tx.signer_count = None;
        assert!(evaluate_fixture(
            &[AlertRule::MultiSigThreshold { min_signers: 0 }],
            &tx,
            false
        )
        .is_empty());
    }

    #[test]
    fn large_transfer_thresholds_compare_in_stroops() {
        let mut tx = make_tx(true);
        tx.amount_stroops = Some(10_000_000);
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::LargeTransfer {
                    threshold_xlm: Some(1),
                    threshold_stroops: None
                }],
                &tx,
                false
            )
            .len(),
            1,
            "equality fires for threshold_xlm"
        );
        assert!(evaluate_fixture(
            &[AlertRule::LargeTransfer {
                threshold_xlm: Some(2),
                threshold_stroops: None
            }],
            &tx,
            false
        )
        .is_empty());
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::LargeTransfer {
                    threshold_xlm: None,
                    threshold_stroops: Some(10_000_000)
                }],
                &tx,
                false
            )
            .len(),
            1
        );
    }

    #[test]
    fn high_fee_compares_fee_charged_stroops() {
        let mut tx = make_tx(true);
        tx.fee_charged_stroops = Some(50_000);
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::HighFee {
                    threshold_stroops: Some(50_000),
                    threshold_xlm: None
                }],
                &tx,
                false
            )
            .len(),
            1
        );
        assert!(evaluate_fixture(
            &[AlertRule::HighFee {
                threshold_stroops: Some(50_001),
                threshold_xlm: None
            }],
            &tx,
            false
        )
        .is_empty());
    }

    #[test]
    fn function_rules_match_exact_and_admin_case_insensitive() {
        let mut tx = make_tx(true);
        tx.function_names = vec!["withdraw".into(), "Set_Admin".into()];
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::FunctionCalled {
                    function_name: "withdraw".into()
                }],
                &tx,
                false
            )
            .len(),
            1
        );
        assert!(evaluate_fixture(
            &[AlertRule::FunctionCalled {
                function_name: "Withdraw".into()
            }],
            &tx,
            false
        )
        .is_empty());
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::AdminFunctionCalled {
                    function_names: vec!["set_admin".into()]
                }],
                &tx,
                false
            )
            .len(),
            1
        );
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::FunctionCallCount {
                    function_name: "withdraw".into(),
                    min_count: 1
                }],
                &tx,
                false
            )
            .len(),
            1
        );
    }

    #[test]
    fn soroban_invocation_requires_function_names() {
        let mut tx = make_tx(true);
        assert!(evaluate_fixture(&[AlertRule::SorobanInvocation], &tx, false).is_empty());
        tx.function_names = vec!["withdraw".into()];
        assert_eq!(
            evaluate_fixture(&[AlertRule::SorobanInvocation], &tx, false).len(),
            1
        );
    }

    #[test]
    fn source_account_match_compares_exact_account() {
        let tx = make_tx(true);
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::SourceAccountMatch {
                    source_account: ACCOUNT.into()
                }],
                &tx,
                false
            )
            .len(),
            1
        );
        assert!(evaluate_fixture(
            &[AlertRule::SourceAccountMatch {
                source_account: "GAAA".into()
            }],
            &tx,
            false
        )
        .is_empty());
    }

    #[test]
    fn ledger_sequence_range_is_inclusive() {
        let mut tx = make_tx(true);
        tx.ledger_sequence = Some(1_500);
        assert_eq!(
            evaluate_fixture(
                &[AlertRule::LedgerSequenceRange {
                    from: 1_000,
                    to: 2_000
                }],
                &tx,
                false
            )
            .len(),
            1
        );
        tx.ledger_sequence = Some(999);
        assert!(evaluate_fixture(
            &[AlertRule::LedgerSequenceRange {
                from: 1_000,
                to: 2_000
            }],
            &tx,
            false
        )
        .is_empty());
        tx.ledger_sequence = None;
        assert!(evaluate_fixture(
            &[AlertRule::LedgerSequenceRange {
                from: 0,
                to: u32::MAX
            }],
            &tx,
            false
        )
        .is_empty());
    }

    #[test]
    fn time_window_wraps_supported_rules_and_respects_hours() {
        let mut tx = make_tx(true);
        tx.timestamp = utc(2026, 12, 21, 12, 0, 0); // Monday noon UTC
        let window = AlertRule::TimeWindow {
            hours_utc: "09:00-17:00".into(),
            weekdays: vec![],
            wrap_rule: None,
        };
        assert_eq!(evaluate_fixture(&[window.clone()], &tx, false).len(), 1);

        let outside = AlertRule::TimeWindow {
            hours_utc: "00:00-01:00".into(),
            weekdays: vec![],
            wrap_rule: None,
        };
        assert!(evaluate_fixture(&[outside], &tx, false).is_empty());

        let wrapped_failed = AlertRule::TimeWindow {
            hours_utc: "09:00-17:00".into(),
            weekdays: vec![],
            wrap_rule: Some("TransactionFailed".into()),
        };
        assert!(evaluate_fixture(&[wrapped_failed], &tx, false).is_empty());
        tx.successful = false;
        assert_eq!(evaluate_fixture(&[wrapped_failed], &tx, false).len(), 1);
    }

    #[test]
    fn overnight_time_window_wraps_midnight() {
        let mut tx = make_tx(true);
        tx.timestamp = utc(2026, 12, 21, 23, 30, 0);
        let overnight = AlertRule::TimeWindow {
            hours_utc: "22:00-06:00".into(),
            weekdays: vec![],
            wrap_rule: None,
        };
        assert_eq!(evaluate_fixture(&[overnight], &tx, false).len(), 1);
    }

    // ── Payload shape (#703 golden fields) ──────────────────────────────────

    const DOCUMENTED_FIELDS: &[&str] = &[
        "label",
        "contract_id",
        "contract_type",
        "network",
        "network_passphrase",
        "rule_type",
        "rule_triggered",
        "transaction_hash",
        "function_name",
        "function_names",
        "amount_xlm",
        "amount_stroops",
        "fee_charged_stroops",
        "operation_count",
        "memo_type",
        "memo",
        "timestamp",
        "timestamp_iso",
        "horizon_link",
        "explorer_link",
        "ledger_sequence",
        "source_account",
        "result_code",
    ];

    #[test]
    fn alert_payload_json_includes_all_documented_fields() {
        let tx = make_tx(true);
        let payload = evaluate_fixture(&[AlertRule::AnyTransaction], &tx, false)
            .first()
            .cloned()
            .expect("payload is produced");
        let obj: serde_json::Value =
            serde_json::to_value(&payload).expect("payload serializes to JSON");
        for field in DOCUMENTED_FIELDS {
            assert!(
                obj.get(*field).is_some(),
                "payload JSON is missing documented field '{field}'"
            );
        }
        assert!(!obj.get("envelope_xdr_ref").is_some());
        assert!(!obj.get("result_xdr_ref").is_some());
        assert_eq!(obj["result_code"], serde_json::json!(null));
        assert_eq!(obj["amount_xlm"], serde_json::json!(null));
    }

    #[test]
    fn xdr_refs_are_appended_only_when_the_knob_is_enabled() {
        let mut tx = make_tx(true);
        tx.envelope_xdr = Some("AAAA-envelope".into());
        tx.result_xdr = Some("AAAA-result".into());
        tx.result_code = Some(0);

        let off = evaluate_fixture(&[AlertRule::AnyTransaction], &tx, false)
            .pop()
            .unwrap();
        assert_eq!(off.result_code, Some(0));
        assert_eq!(off.envelope_xdr_ref, None);
        assert_eq!(off.result_xdr_ref, None);

        let on = evaluate_fixture(&[AlertRule::AnyTransaction], &tx, true)
            .pop()
            .unwrap();
        assert_eq!(on.result_code, Some(0));
        assert_eq!(on.envelope_xdr_ref.as_deref(), Some("AAAA-envelope"));
        assert_eq!(on.result_xdr_ref.as_deref(), Some("AAAA-result"));
    }

    #[test]
    fn xdr_ref_fields_stay_absent_when_horizon_omitted_them() {
        let tx = make_tx(true);
        let on = evaluate_fixture(&[AlertRule::AnyTransaction], &tx, true)
            .pop()
            .unwrap();
        assert_eq!(on.envelope_xdr_ref, None);
        assert_eq!(on.result_xdr_ref, None);
        let obj: serde_json::Value = serde_json::to_value(&on).unwrap();
        assert!(obj.get("envelope_xdr_ref").is_none());
        assert!(obj.get("result_xdr_ref").is_none());
    }

    #[test]
    fn payload_links_and_amounts_are_canonical() {
        let mut tx = make_tx(true);
        tx.amount_stroops = Some(150_000_000_000);
        tx.function_names = vec!["transfer".into()];
        let payload = evaluate_fixture(&[AlertRule::AnyTransaction], &tx, false)
            .pop()
            .unwrap();
        assert_eq!(payload.amount_xlm, Some(15_000));
        assert_eq!(
            payload.horizon_link,
            "https://horizon-testnet.stellar.org/transactions/abc123"
        );
        assert_eq!(
            payload.explorer_link,
            "https://stellar.expert/explorer/testnet/tx/abc123"
        );
        assert_eq!(payload.network, "testnet");
        assert_eq!(
            payload.network_passphrase,
            "Test SDF Network ; September 2015"
        );
        assert_eq!(payload.contract_type, "soroban");
    }

    #[test]
    fn payload_carries_tags_when_configured() {
        let mut tags = HashMap::new();
        tags.insert("team".to_string(), "payments".to_string());
        let ctx = PayloadContext {
            contract_label: "Tagged Contract",
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            network: &NETWORK,
            horizon_base: HORIZON,
            explorer_base: EXPLORER,
            tags: Some(&tags),
            include_xdr_refs: false,
        };
        let payload = AlertPayload::new(&ctx, &make_tx(true), &AlertRule::AnyTransaction);
        assert_eq!(
            payload
                .tags
                .as_ref()
                .and_then(|t| t.get("team"))
                .map(String::as_str),
            Some("payments")
        );
    }

    // ── Enrichment extraction ────────────────────────────────────────────────

    #[test]
    fn extract_soroban_details_pulls_functions_and_payment_amount() {
        let ops = vec![
            HorizonOperation {
                op_type: "invoke_host_function".into(),
                function: Some("withdraw".into()),
                amount: None,
            },
            HorizonOperation {
                op_type: "invoke_host_function".into(),
                function: Some("withdraw".into()),
                amount: None,
            },
            HorizonOperation {
                op_type: "payment".into(),
                function: None,
                amount: Some("5000.0000000".into()),
            },
        ];
        let (functions, amount) = extract_soroban_details(ops);
        assert_eq!(functions, vec!["withdraw".to_string()]);
        assert_eq!(amount, Some(50_000_000_000));
    }

    #[test]
    fn stroops_from_amount_handles_sub_xlm_precision_and_rejects_over_precision() {
        assert_eq!(stroops_from_amount("0.5"), Some(5_000_000));
        assert_eq!(stroops_from_amount("1"), Some(10_000_000));
        assert_eq!(stroops_from_amount("1.00000000"), Some(10_000_000));
        assert_eq!(stroops_from_amount("1.00000001"), None);
        assert_eq!(stroops_from_amount("nonsense"), None);
    }

    // ── Success-rate tracker ─────────────────────────────────────────────────

    #[test]
    fn success_rate_tracker_fills_before_reporting() {
        let mut tracker = SuccessRateTracker::new(3);
        assert_eq!(tracker.success_rate(), None);
        tracker.record(true);
        assert_eq!(tracker.success_rate(), None);
        tracker.record(false);
        tracker.record(true);
        assert!((tracker.success_rate().unwrap() - 2.0 / 3.0).abs() < 1e-9);
        tracker.record(false);
        assert!((tracker.success_rate().unwrap() - 0.5).abs() < 1e-9);
    }
}

// ── Proptest suite ───────────────────────────────────────────────────────────

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn stroops_roundtrip_for_whole_xlm(units in 0u64..1_000_000_000) {
            let amount = format!("{units}.0000000");
            prop_assert_eq!(stroops_from_amount(&amount), Some(units * 10_000_000));
        }

        #[test]
        fn result_code_decode_matches_encoded_vector(code in -1000i32..1000) {
            let mut bytes = vec![0u8; 8];
            bytes.extend_from_slice(&code.to_be_bytes());
            let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
            prop_assert_eq!(transaction_result_code(Some(&encoded)), Some(code));
        }

        #[test]
        fn large_transfer_threshold_matches_amount(amount in 0u64..1_000_000_000_000) {
            let mut tx = EnrichedTransaction {
                hash: "prop".into(),
                timestamp: utc(2026, 12, 21, 0, 0, 0),
                successful: true,
                paging_token: "1".into(),
                function_names: vec![],
                amount_stroops: Some(amount),
                fee_charged_stroops: None,
                operation_count: None,
                memo_type: None,
                memo: None,
                envelope_xdr: None,
                result_xdr: None,
                result_code: None,
                source_account: None,
                ledger_sequence: None,
                signer_count: None,
            };
            let rule = AlertRule::LargeTransfer { threshold_stroops: Some(amount), threshold_xlm: None };
            prop_assert!(eval_rule(&rule, &tx));
            tx.amount_stroops = amount.checked_sub(1);
            prop_assert!(!eval_rule(&rule, &tx) || amount == 0);
        }
    }
}
