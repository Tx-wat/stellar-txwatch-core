#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

//! txwatch-rules evaluates `AlertRule` conditions against enriched Stellar transactions
//! and constructs structured `AlertPayload` webhook bodies.
//!
//! Also exposes `HorizonOperation` and `extract_soroban_details` so that the pure
//! data-extraction logic lives in this crate (no I/O, fully unit-testable) and the
//! poller only handles HTTP concerns.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use txwatch_config::{AlertRule, ContractType, Network};

pub mod clock;
pub use clock::{Clock, FixedClock, IncrementingClock, RealClock};

// ── Constants ──────────────────────────────────────────────────────────────────

/// Maximum XLM supply in stroops: 50 billion XLM × 10^7 stroops/XLM.
/// The total Stellar XLM supply is capped at ~50 billion XLM. This constant serves
/// as a reference for validating that u64 is sufficient for any realistic transaction
/// amount, since 500 trillion is well below u64::MAX (18.4 quintillion).
pub const MAX_XLM_SUPPLY_STROOPS: u64 = 500_000_000_000_000_000;

// ── Network passphrase mapping ────────────────────────────────────────────────

/// Canonical Stellar network passphrases, used as the chain identity string for
/// receiver-side verification (transaction parsing, signature scoping).
///
/// This mirrors the passphrase mapping used by config validation (#525) so that
/// payloads and config agree on the authoritative chain identity.
pub const MAINNET_PASSPHRASE: &str = "Public Global Stellar Network ; September 2015";
pub const TESTNET_PASSPHRASE: &str = "Test SDF Network ; September 2015";
pub const FUTURENET_PASSPHRASE: &str = "Test SDF Future Network ; October 2022";

/// Return the canonical passphrase for a [`Network`].
///
/// Kept as a free function so it can be reused by payload construction and by
/// tests without depending on any config-side helper being public.
pub fn network_passphrase(network: &Network) -> String {
    match network {
        Network::Mainnet => MAINNET_PASSPHRASE.to_string(),
        Network::Testnet => TESTNET_PASSPHRASE.to_string(),
        Network::Futurenet => FUTURENET_PASSPHRASE.to_string(),
    }
}

// ── Horizon operation shape ───────────────────────────────────────────────────

/// A single Horizon operation record.
///
/// Only the fields relevant to Soroban enrichment are captured; unknown fields
/// are ignored by serde so this struct stays forward-compatible with Horizon API changes.
#[derive(Debug, Clone, Deserialize)]
pub struct HorizonOperation {
    /// The operation type string as returned by Horizon (e.g. `"invoke_host_function"`,
    /// `"payment"`, `"path_payment_strict_receive"`, `"create_account"`, `"account_merge"`).
    #[serde(rename = "type")]
    pub op_type: String,
    /// Present on `invoke_host_function` operations — the Soroban function name.
    pub function: Option<String>,
    /// Present on `payment` / path-payment / `create_account` operations — amount as a
    /// decimal string (e.g. `"1000.0000000"`).
    pub amount: Option<String>,
    /// Asset type of the operation's amount (`"native"`, `"credit_alphanum4"`,
    /// `"credit_alphanum12"`). Absent on `create_account` (always native XLM).
    pub asset_type: Option<String>,
    /// Asset code for issued assets (e.g. `"USDC"`). Absent for native XLM.
    pub asset_code: Option<String>,
    /// Asset issuer account for issued assets. Absent for native XLM.
    pub asset_issuer: Option<String>,
    /// Destination account of the operation, when Horizon reports one.
    pub to: Option<String>,
}

/// A single payment leg extracted from a Horizon operation.
///
/// `asset` is `"native"` for XLM, otherwise the asset code (e.g. `"USDC"`).
/// `stroops` is the amount scaled by 10^7 (the same fixed-point scale used for
/// XLM stroops, so issued-asset amounts keep their full 7-digit precision).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentLeg {
    pub asset: String,
    pub stroops: u64,
}

/// Extract Soroban function names and per-asset payment legs from a list of operations.
///
/// This is a pure data transformation with no I/O — it lives in `txwatch-rules` so it
/// can be unit-tested without spinning up mock HTTP servers.
///
/// Recognised amount-bearing operations: `payment`, `path_payment_strict_receive`,
/// `path_payment_strict_send`, `create_account` (always native XLM) and
/// `account_merge` (always native XLM).
///
/// # Returns
/// `(function_names, payment_legs)` where:
/// - `function_names` contains one entry per `invoke_host_function` op that has a
///   `function` field.
/// - `payment_legs` contains one entry per recognised operation whose amount parses
///   successfully, carrying the destination asset and the amount in stroops.
pub fn extract_soroban_details(ops: Vec<HorizonOperation>) -> (Vec<String>, Vec<PaymentLeg>) {
    let mut function_names: Vec<String> = Vec::new();
    let mut legs: Vec<PaymentLeg> = Vec::new();

    for op in ops {
        if op.op_type == "invoke_host_function" {
            if let Some(f) = op.function {
                function_names.push(f);
            }
        }

        let asset = match op.op_type.as_str() {
            "payment" | "path_payment_strict_receive" | "path_payment_strict_send" => {
                match op.asset_type.as_deref() {
                    Some("native") | None => "native".to_string(),
                    Some(_) => op
                        .asset_code
                        .clone()
                        .unwrap_or_else(|| "native".to_string()),
                }
            }
            // create_account and account_merge always move native XLM.
            "create_account" | "account_merge" => "native".to_string(),
            _ => continue,
        };

        if let Some(amt_str) = op.amount {
            if let Some(stroops) = parse_xlm_to_stroops(&amt_str) {
                legs.push(PaymentLeg { asset, stroops });
            }
        }
    }

    (function_names, legs)
}

/// Sum the native-XLM legs of a payment-leg list using saturating arithmetic.
///
/// Returns `None` when there is no native leg at all, preserving the historical
/// `amount_stroops: Option<u64>` semantics for transactions with no XLM movement.
pub fn native_amount_stroops(legs: &[PaymentLeg]) -> Option<u64> {
    let mut total: u64 = 0;
    let mut has_native = false;
    for leg in legs {
        if leg.asset == "native" {
            total = total.saturating_add(leg.stroops);
            has_native = true;
        }
    }
    if has_native {
        Some(total)
    } else {
        None
    }
}

/// Sum the legs for a specific asset code (case-sensitive, matching Horizon's
/// asset codes). Returns `None` when no leg carries that asset.
pub fn asset_amount_stroops(legs: &[PaymentLeg], asset_code: &str) -> Option<u64> {
    let mut total: u64 = 0;
    let mut found = false;
    for leg in legs {
        if leg.asset == asset_code {
            total = total.saturating_add(leg.stroops);
            found = true;
        }
    }
    if found {
        Some(total)
    } else {
        None
    }
}

/// Parse a decimal amount string into an exact stroop count.
///
/// Uses integer/fixed-point arithmetic (never `f64`) so that amounts with up to
/// 7 fractional digits convert to stroops without any rounding drift. The
/// fractional part is padded with zeros to exactly 7 digits.
///
/// **Policy for more than 7 fractional digits:** the amount is rejected (returns
/// `None` and logs at `debug` level). This policy is shared by every enrichment
/// path — inline (`join=operations`) and fallback — because both route through
/// this single function.
///
/// Returns `None` for malformed input (empty, non-numeric, more than one `.`,
/// more than 7 fractional digits, or values that overflow `u64` when scaled).
pub fn parse_xlm_to_stroops(amount: &str) -> Option<u64> {
    const STROOPS_PER_XLM: u64 = 10_000_000;
    const FRACTION_DIGITS: usize = 7;

    let amount = amount.trim();
    if amount.is_empty() {
        return None;
    }

    let (whole_str, frac_str) = match amount.split_once('.') {
        Some((w, f)) => (w, f),
        None => (amount, ""),
    };

    // Reject a second decimal point or any non-digit characters.
    if frac_str.contains('.') {
        return None;
    }
    if !whole_str.chars().all(|c| c.is_ascii_digit())
        || !frac_str.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    if whole_str.is_empty() && frac_str.is_empty() {
        return None;
    }

    // Locked policy: reject amounts with more than 7 fractional digits.
    if frac_str.len() > FRACTION_DIGITS {
        tracing::debug!(
            amount = %amount,
            "rejecting amount with more than 7 fractional digits"
        );
        return None;
    }

    let whole: u64 = if whole_str.is_empty() {
        0
    } else {
        whole_str.parse().ok()?
    };

    // Pad the fractional part to exactly 7 digits.
    let mut frac_digits = [0u8; FRACTION_DIGITS];
    for (i, byte) in frac_str.bytes().enumerate() {
        frac_digits[i] = byte - b'0';
    }
    let mut frac: u64 = 0;
    for digit in frac_digits {
        frac = frac * 10 + u64::from(digit);
    }

    whole
        .checked_mul(STROOPS_PER_XLM)?
        .checked_add(frac)
}

// ── Horizon transaction shape ─────────────────────────────────────────────────

/// Raw Horizon transaction record as returned by the REST API.
///
/// This is the single definition of the Horizon transaction shape. The poller
/// reuses it (via `#[serde(flatten)]`) rather than redeclaring its fields.
#[derive(Debug, Clone, Deserialize)]
pub struct HorizonTransaction {
    pub hash: String,
    pub created_at: String, // RFC 3339
    pub successful: bool,
    pub paging_token: String,
    /// Fee charged in stroops (Horizon returns this as a string).
    pub fee_charged: Option<String>,
    /// Total number of operations in this transaction as reported by Horizon.
    pub operation_count: Option<u32>,
    /// Base64-encoded XDR transaction envelope.
    pub envelope_xdr: Option<String>,
    /// Base64-encoded XDR transaction result.
    pub result_xdr: Option<String>,
    /// Memo type: `"text"`, `"hash"`, `"id"`, `"return"` or `"none"`.
    pub memo_type: Option<String>,
    /// Memo value; absent when `memo_type` is `"none"`.
    pub memo: Option<String>,
    /// Ledger sequence number this transaction was included in.
    ///
    /// Some Horizon versions return this as a JSON string rather than an integer,
    /// so a custom deserializer accepts both forms.
    #[serde(default, deserialize_with = "deserialize_optional_u32")]
    pub ledger: Option<u32>,
    /// Stellar account that signed and submitted this transaction.
    #[serde(default)]
    pub source_account: Option<String>,
}

/// Deserialize an `Option<u32>` from either a JSON integer or a string containing
/// a base-10 integer. Absent or `null` fields yield `None`.
fn deserialize_optional_u32<'de, D>(deserializer: D) -> std::result::Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IntOrString {
        Int(u32),
        Str(String),
    }

    match Option::<IntOrString>::deserialize(deserializer)? {
        None => Ok(None),
        Some(IntOrString::Int(n)) => Ok(Some(n)),
        Some(IntOrString::Str(s)) => s
            .trim()
            .parse::<u32>()
            .map(Some)
            .map_err(|e| D::Error::custom(format!("invalid ledger value '{}': {}", s, e))),
    }
}

// ── Enriched transaction ──────────────────────────────────────────────────────

/// A transaction enriched with Soroban-specific fields extracted from the
/// Horizon `operations` sub-resource JSON (returned inline via `join=operations`
/// or fetched separately). We keep this as a plain struct so rule evaluation
/// stays pure and testable without network calls.
#[derive(Debug, Clone)]
pub struct EnrichedTransaction {
    pub hash: String,
    pub timestamp: DateTime<Utc>,
    pub successful: bool,
    pub paging_token: String,
    /// All Soroban contract functions invoked in this transaction (may be multiple).
    pub function_names: Vec<String>,
    /// Native-XLM transfer amount in stroops (1 XLM = 10_000_000 stroops), if detected.
    /// Uses u64 because the total XLM supply is ~50 billion XLM = ~500 trillion stroops,
    /// which is well within u64::MAX (18.4 quintillion). This type is sufficient for any
    /// realistic transaction amount on the Stellar network.
    ///
    /// Non-native asset amounts are excluded from this sum; see [`Self::payments`].
    pub amount_stroops: Option<u64>,
    /// Per-asset payment legs extracted from the transaction's operations.
    pub payments: Vec<PaymentLeg>,
    /// Fee charged for this transaction in stroops.
    pub fee_charged_stroops: Option<u64>,
    /// Total number of operations in this transaction as reported by Horizon.
    pub operation_count: Option<u32>,
    /// Memo type from Horizon (`"text"`, `"hash"`, `"id"`, `"return"`, `"none"`).
    pub memo_type: Option<String>,
    /// Memo value from Horizon, if the transaction carries one.
    pub memo: Option<String>,
    /// Transaction result code decoded from `result_xdr` (e.g. `-7` for
    /// `txINSUFFICIENT_BALANCE`), if the XDR was present and decodable.
    pub result_code: Option<i32>,
    /// Stellar account that signed and submitted this transaction.
    pub source_account: Option<String>,
    /// Ledger sequence number this transaction was included in.
    pub ledger_sequence: Option<u32>,
    /// Seconds since the last transaction observed for this contract, as tracked
    /// by the poller. `None` when there is no prior history (e.g. the first poll
    /// after startup), which makes `FirstActivityAfterIdle` non-firing.
    pub contract_idle_secs: Option<u64>,
    /// Total signature count extracted from `envelope_xdr` (Issues #518, #632).
    /// For fee-bump envelopes, includes both the inner V1 transaction's
    /// signatures and the outer fee-bump envelope's signatures.
    pub signer_count: Option<u32>,
}

impl EnrichedTransaction {
    /// Attach an operation-type histogram computed from the transaction's raw
    /// operations (Issue #684). Call sites that only have reduced
    /// `function_names`/`amount_stroops` (not raw ops) leave this empty.
    pub fn with_op_type_histogram(mut self, histogram: HashMap<String, u32>) -> Self {
        self.op_type_histogram = histogram;
        self
    }
    /// Build from a raw Horizon record plus optional Soroban operation details.
    ///
    /// # Fee precedence
    /// An explicitly passed `fee_charged_stroops` always takes precedence over
    /// the record's own `fee_charged`. `tx.fee_charged` is parsed only as a
    /// fallback when `fee_charged_stroops` is `None`. The poller passes `None`
    /// (the only call site outside tests), so the Horizon record's value is used.
    pub fn from_horizon(
        tx: HorizonTransaction,
        function_names: Vec<String>,
        amount_stroops: Option<u64>,
        fee_charged_stroops: Option<u64>,
    ) -> Result<Self> {
        let timestamp = tx.created_at.parse::<DateTime<Utc>>().with_context(|| {
            format!(
                "cannot parse timestamp '{}' for tx {}",
                tx.created_at, tx.hash
            )
        })?;

        let signer_count = tx.envelope_xdr.as_deref().and_then(transaction_signer_count);
        let result_code = tx.result_xdr.as_deref().and_then(transaction_result_code);

        Ok(Self {
            hash:          tx.hash,
            timestamp,
            successful:    tx.successful,
            paging_token:  tx.paging_token,
            function_names,
            amount_stroops,
            payments:      Vec::new(),
            fee_charged_stroops: fee_charged_stroops.or_else(|| {
                tx.fee_charged
                    .as_deref()
                    .and_then(|s| s.parse::<u64>().ok())
            }),
            operation_count: tx.operation_count,
            memo_type:     tx.memo_type,
            memo:          tx.memo,
            result_code,
            source_account: tx.source_account,
            ledger_sequence: tx.ledger,
            contract_idle_secs: None,
            signer_count,
        })
    }
}

/// Maximum allowed decoded XDR envelope size in bytes (1 MiB) to bound parsing
/// time and memory on hostile or corrupted Horizon responses (Issue #632).
pub const MAX_ENVELOPE_BYTES: usize = 1024 * 1024;

/// EnvelopeType discriminants from Stellar `Transaction.x`.
const ENVELOPE_TYPE_TX_V0: i32 = 0;
const ENVELOPE_TYPE_TX: i32 = 2;
const ENVELOPE_TYPE_TX_FEE_BUMP: i32 = 5;

/// Bounds-checked big-endian XDR cursor over an immutable byte slice.
struct XdrCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> XdrCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let slice = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn read_i32(&mut self) -> Option<i32> {
        let raw: [u8; 4] = self.read_bytes(4)?.try_into().ok()?;
        Some(i32::from_be_bytes(raw))
    }

    fn read_u32(&mut self) -> Option<u32> {
        let raw: [u8; 4] = self.read_bytes(4)?.try_into().ok()?;
        Some(u32::from_be_bytes(raw))
    }

    fn skip(&mut self, len: usize) -> Option<()> {
        self.read_bytes(len)?;
        Ok(())
    }

    /// Skip a variable-length XDR opaque/string field with 4-byte padding.
    fn skip_opaque(&mut self, max_len: usize) -> Option<()> {
        let len = usize::try_from(self.read_u32()?).ok()?;
        if len > max_len {
            return None;
        }
        let pad = (4 - (len % 4)) % 4;
        self.skip(len.checked_add(pad)?)
    }

    fn skip_muxed_account(&mut self) -> Option<()> {
        match self.read_i32()? {
            0 => self.skip(32),       // KEY_TYPE_ED25519
            256 => self.skip(8 + 32), // KEY_TYPE_MUXED_ED25519 (id + ed25519)
            _ => None,
        }
    }

    fn skip_time_bounds(&mut self) -> Option<()> {
        self.skip(16) // uint64 minTime + uint64 maxTime
    }

    fn skip_optional_time_bounds(&mut self) -> Option<()> {
        match self.read_u32()? {
            0 => Some(()),
            1 => self.skip_time_bounds(),
            _ => None,
        }
    }

    fn skip_signer_key(&mut self) -> Option<()> {
        match self.read_i32()? {
            0 | 1 | 2 => self.skip(32), // ED25519 | PRE_AUTH_TX | HASH_X
            3 => {
                // ED25519_SIGNED_PAYLOAD: 32-byte ed25519 + opaque payload<64>
                self.skip(32)?;
                self.skip_opaque(64)
            }
            _ => None,
        }
    }

    fn skip_preconditions(&mut self) -> Option<()> {
        match self.read_i32()? {
            0 => Some(()),                // PRECOND_NONE
            1 => self.skip_time_bounds(), // PRECOND_TIME
            2 => {
                // PRECOND_V2
                self.skip_optional_time_bounds()?;
                match self.read_u32()? {
                    0 => {}
                    1 => self.skip(8)?, // LedgerBounds (minLedger + maxLedger)
                    _ => return None,
                }
                match self.read_u32()? {
                    0 => {}
                    1 => self.skip(8)?, // SequenceNumber (int64)
                    _ => return None,
                }
                self.skip(8 + 4)?; // minSeqAge (uint64) + minSeqLedgerGap (uint32)
                let extra_signers = self.read_u32()?;
                if extra_signers > 2 {
                    return None;
                }
                for _ in 0..extra_signers {
                    self.skip_signer_key()?;
                }
                Some(())
            }
            _ => None,
        }
    }

    fn skip_memo(&mut self) -> Option<()> {
        match self.read_i32()? {
            0 => Some(()),             // MEMO_NONE
            1 => self.skip_opaque(28), // MEMO_TEXT (max 28 bytes)
            2 => self.skip(8),         // MEMO_ID (uint64)
            3 | 4 => self.skip(32),    // MEMO_HASH | MEMO_RETURN
            _ => None,
        }
    }

    /// Skip the `DecoratedSignature<>` vector and return its entry count.
    fn read_signature_count(&mut self) -> Option<u32> {
        let count = self.read_u32()?;
        const MAX_SIGNATURES_PER_ENVELOPE: u32 = 1_000;
        if count > MAX_SIGNATURES_PER_ENVELOPE {
            return None;
        }
        for _ in 0..count {
            self.skip(4)?;         // SignatureHint (opaque[4])
            self.skip_opaque(64)?; // Signature (opaque<64>)
        }
        Some(count)
    }

    /// Parse a `TransactionV0Envelope` (after its discriminant has been read)
    /// and return its `DecoratedSignature` entry count.
    fn read_v0_envelope_signer_count(&mut self) -> Option<u32> {
        self.skip(32)?; // sourceAccountEd25519
        self.skip(4)?;  // fee (uint32)
        self.skip(8)?;  // seqNum (int64)
        self.skip_optional_time_bounds()?;
        self.skip_memo()?;
        let op_count = self.read_u32()?;
        if op_count != 0 {
            return None;
        }
        let ext = self.read_i32()?;
        if ext != 0 {
            return None;
        }
        self.read_signature_count()
    }

    /// Parse a `TransactionV1Envelope` (after its discriminant has been read)
    /// and return its `DecoratedSignature` entry count.
    fn read_v1_envelope_signer_count(&mut self) -> Option<u32> {
        self.skip_muxed_account()?;
        self.skip(4)?; // fee (uint32)
        self.skip(8)?; // seqNum (int64)
        self.skip_preconditions()?;
        self.skip_memo()?;
        let op_count = self.read_u32()?;
        if op_count != 0 {
            return None;
        }
        match self.read_i32()? {
            0 => {}
            _ => return None,
        }
        self.read_signature_count()
    }
}

/// Extract the total number of attached `DecoratedSignature` entries from a
/// base64-encoded Stellar `TransactionEnvelope` XDR string (Issues #518, #632).
///
/// # Signature populations counted
/// - **`ENVELOPE_TYPE_TX_V0` (0)** and **`ENVELOPE_TYPE_TX` (2)**: counts the
///   entries in the envelope's `signatures` vector.
/// - **`ENVELOPE_TYPE_TX_FEE_BUMP` (5)**: counts **both** the inner V1
///   transaction envelope's `signatures` vector **and** the outer fee-bump
///   envelope's `signatures` vector (summed via checked arithmetic).
/// - **Soroban authorization entries**: `InvokeHostFunction` auth credentials
///   (`SorobanAddressCredentials`) are not currently decoded into the count
///   because arbitrary operation bodies and `SCVal` payloads are not parsed
///   without `stellar-xdr`. Envelopes with non-empty operations or
///   `TransactionExt::V1` return `None` rather than risking a wrong count.
///
/// Returns `None` (and logs at `debug` level with the byte length) for invalid
/// base64, empty/truncated input, or envelopes exceeding [`MAX_ENVELOPE_BYTES`].
pub fn transaction_signer_count(envelope_xdr: &str) -> Option<u32> {
    use base64::Engine;

    let trimmed = envelope_xdr.trim();
    if trimmed.is_empty() {
        tracing::debug!(byte_len = 0, "ignoring empty transaction envelope XDR");
        return None;
    }

    let bytes = match base64::engine::general_purpose::STANDARD.decode(trimmed) {
        Ok(b) => b,
        Err(e) => {
            tracing::debug!(
                byte_len = trimmed.len(),
                error = %e,
                "failed to base64-decode transaction envelope XDR"
            );
            return None;
        }
    };

    if bytes.len() > MAX_ENVELOPE_BYTES {
        tracing::debug!(
            byte_len = bytes.len(),
            max_bytes = MAX_ENVELOPE_BYTES,
            "ignoring oversized transaction envelope XDR"
        );
        return None;
    }

    if bytes.len() < 4 {
        tracing::debug!(
            byte_len = bytes.len(),
            "ignoring truncated transaction envelope XDR (fewer than 4 bytes)"
        );
        return None;
    }

    let mut cursor = XdrCursor::new(&bytes);
    let count = match cursor.read_i32() {
        Some(ENVELOPE_TYPE_TX_V0) => cursor.read_v0_envelope_signer_count(),
        Some(ENVELOPE_TYPE_TX) => cursor.read_v1_envelope_signer_count(),
        Some(ENVELOPE_TYPE_TX_FEE_BUMP) => (|| {
            // FeeBumpTransaction: feeSource, int64 fee, innerTx union, ext(0), signatures.
            cursor.skip_muxed_account()?;
            cursor.skip(8)?; // fee (int64)
            let inner_type = cursor.read_i32()?;
            if inner_type != ENVELOPE_TYPE_TX {
                return None;
            }
            let inner_signers = cursor.read_v1_envelope_signer_count()?;
            let ext = cursor.read_i32()?;
            if ext != 0 {
                return None;
            }
            let outer_signers = cursor.read_signature_count()?;
            inner_signers.checked_add(outer_signers)
        })(),
        _ => None,
    };

    if count.is_none() {
        tracing::debug!(
            byte_len = bytes.len(),
            "could not decode signer count from transaction envelope XDR"
        );
    }
    count
}

/// `TransactionResultCode::txINSUFFICIENT_BALANCE` from Stellar-transaction.x.
pub const TX_INSUFFICIENT_BALANCE: i32 = -7;

/// Extracts the transaction result code from a base64-encoded `TransactionResult`.
///
/// XDR layout: `int64 feeCharged` (8 bytes, big-endian), then the union discriminant
/// `TransactionResultCode` as a big-endian `int32` (bytes 8..12). Returns `None` for
/// invalid base64 or input shorter than 12 bytes.
pub fn transaction_result_code(result_xdr: &str) -> Option<i32> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(result_xdr.trim())
        .ok()?;
    let code: [u8; 4] = bytes.get(8..12)?.try_into().ok()?;
    Some(i32::from_be_bytes(code))
}

// ── AlertPayload ──────────────────────────────────────────────────────────────

/// The JSON body POSTed to the webhook URL when a rule fires.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AlertPayload {
    pub label: String,
    pub contract_id: String,
    /// Whether the monitored address is a Soroban contract (`"soroban"`) or a
    /// classic account (`"classic"`), derived from the `contract_id` prefix.
    pub contract_type: ContractType,
    /// Serialises as the lowercase name (`"mainnet"`, `"testnet"`, `"futurenet"`),
    /// so the webhook wire format is unchanged from the old `String` field.
    pub network: Network,
    /// Canonical Stellar network passphrase for the `network` above, so receivers
    /// can bind a payload to a chain identity string without their own mapping.
    /// Optional-safe: defaults to the empty string when absent from older payloads.
    #[serde(default)]
    pub network_passphrase: String,
    /// Stable machine-readable rule variant (e.g. `"LargeTransfer"`).
    pub rule_type: String,
    /// Optional human-readable rule name configured on the matching rule
    /// (`name = "..."`). Always serialized (as explicit `null` when unset) so
    /// downstream consumers and dashboards can rely on the field being present
    /// (Issue #633).
    #[serde(default)]
    pub rule_name: Option<String>,
    pub rule_triggered: String,
    pub transaction_hash: String,
    /// First invoked function name (backward-compat singular field).
    pub function_name: Option<String>,
    /// All invoked function names in this transaction.
    pub function_names: Vec<String>,
    /// Amount in whole XLM (stroops / 10_000_000), present for LargeTransfer.
    #[serde(rename = "amount_xlm")]
    pub amount_xlm: Option<u64>,
    /// Native-XLM amount in stroops (1 XLM = 10_000_000), present for LargeTransfer.
    /// Full precision alongside the truncated `amount_xlm`.
    pub amount_stroops: Option<u64>,
    /// Per-payment asset/amount legs extracted from the transaction's operations.
    /// Defaults to an empty list for payloads produced before this field existed.
    #[serde(default)]
    pub payments: Vec<PaymentLeg>,
    /// Fee charged in stroops.
    pub fee_charged_stroops: Option<u64>,
    /// Total number of operations in the transaction.
    pub operation_count: Option<u32>,
    /// Memo type of the transaction (`"text"`, `"hash"`, `"id"`, `"return"`, `"none"`).
    pub memo_type: Option<String>,
    /// Memo value of the transaction, if any.
    pub memo: Option<String>,
    /// Unix timestamp (seconds).
    pub timestamp: i64,
    /// ISO 8601 timestamp string.
    pub timestamp_iso: String,
    pub horizon_link: String,
    /// Stellar Expert explorer link for the transaction.
    pub explorer_link: String,
    /// Ledger sequence number this transaction was included in.
    pub ledger_sequence: Option<u32>,
    /// Stellar account that signed and submitted this transaction.
    pub source_account: Option<String>,
    /// Per-contract tags from config, forwarded verbatim for downstream routing
    /// and filtering. Omitted from the wire format when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, String>>,
    /// Counts of alerts for each rule type that were suppressed (per-cycle cap
    /// or rule cooldown) since the last delivered payload for the same contract.
    /// Attached by the poller to the first payload delivered after a
    /// suppression gap and omitted at all other times (Issue #745).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suppressed_since_last: Option<BTreeMap<String, u64>>,
}

// ── Rolling success-rate window ───────────────────────────────────────────────

/// Per-contract rolling window of transaction outcomes (success/failure).
///
/// Used by `AlertRule::SuccessRateThreshold` to compute the success ratio over the
/// last `window_txs` transactions. The window is bounded by the largest
/// `window_txs` seen for that contract, so memory stays proportional to the
/// configured window rather than the number of transactions observed.
#[derive(Debug, Default)]
pub struct SuccessRateTracker {
    windows: HashMap<String, VecDeque<bool>>,
}

impl SuccessRateTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one transaction outcome for `contract_id` and return the current
    /// success ratio over the last `window_size` outcomes.
    ///
    /// Returns `None` when fewer than `window_size` outcomes have been recorded,
    /// so the rule does not fire on an incomplete window.
    pub fn record(&mut self, contract_id: &str, successful: bool, window_size: u32) -> Option<f64> {
        let window = self.windows.entry(contract_id.to_string()).or_default();
        window.push_back(successful);
        let cap = window_size as usize;
        while window.len() > cap {
            window.pop_front();
        }
        if window.len() < cap || cap == 0 {
            return None;
        }
        let successes = window.iter().filter(|&&ok| ok).count();
        Some(successes as f64 / cap as f64)
    }

    /// Drop the tracked window for a contract (e.g. when it is removed from config).
    pub fn forget(&mut self, contract_id: &str) {
        self.windows.remove(contract_id);
    }
}

/// Validate the parameters of a `SuccessRateThreshold` rule.
///
/// `window_txs` must be non-zero and `min_success_ratio` must satisfy
/// `0.0 < r <= 1.0` (and be finite). Returns an error describing the first
/// violated bound.
pub fn validate_success_rate_threshold(window_txs: u32, min_success_ratio: f64) -> Result<()> {
    if window_txs == 0 {
        bail!("SuccessRateThreshold requires window_txs > 0");
    }
    if !min_success_ratio.is_finite() || min_success_ratio <= 0.0 || min_success_ratio > 1.0 {
        bail!(
            "SuccessRateThreshold requires 0 < min_success_ratio <= 1, got {}",
            min_success_ratio
        );
    }
    Ok(())
}

// ── Rule evaluation ───────────────────────────────────────────────────────────

/// Evaluate all rules for one contract against one transaction.
/// Returns one `AlertPayload` per matching rule.
/// Never panics — errors in individual rule evaluation are logged and skipped.
pub fn evaluate(
    label: &str,
    contract_id: &str,
    network: &Network,
    horizon_base: &str,
    explorer_base: &str,
    rules: &[AlertRule],
    tags: Option<&HashMap<String, String>>,
    tx: &EnrichedTransaction,
) -> Vec<AlertPayload> {
    evaluate_with_clock(
        label,
        contract_id,
        network,
        horizon_base,
        explorer_base,
        rules,
        tags,
        tx,
        clock::production_clock(),
    )
}

/// Like [`evaluate`], but uses a caller-supplied [`Clock`] for deterministic time
/// handling in tests (e.g., TimeWindow rules, cooldown checks).
pub fn evaluate_with_clock(
    label: &str,
    contract_id: &str,
    network: &Network,
    horizon_base: &str,
    explorer_base: &str,
    rules: &[AlertRule],
    tags: Option<&HashMap<String, String>>,
    tx: &EnrichedTransaction,
    clock: std::sync::Arc<dyn Clock>,
) -> Vec<AlertPayload> {
    let mut tracker = SuccessRateTracker::new();
    evaluate_with_tracker_and_clock(
        label,
        contract_id,
        network,
        horizon_base,
        explorer_base,
        rules,
        tags,
        tx,
        &mut tracker,
        clock,
    )
}

/// Like [`evaluate`], but uses a caller-supplied [`SuccessRateTracker`] so the
/// rolling success/failure window persists across transactions.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_with_tracker(
    label: &str,
    contract_id: &str,
    network: &Network,
    horizon_base: &str,
    explorer_base: &str,
    rules: &[AlertRule],
    tags: Option<&HashMap<String, String>>,
    tx: &EnrichedTransaction,
    tracker: &mut SuccessRateTracker,
) -> Vec<AlertPayload> {
    // Build the payload context once per transaction; every payload is then
    // produced through the single `AlertPayload::new` construction path.
    let ctx = PayloadContext {
        label,
        contract_id,
        network,
        horizon_base,
        explorer_base,
        tags,
    };

    rules
        .iter()
        .filter_map(|rule| match eval_rule_with_clock(rule, tx, contract_id, tracker, &clock) {
            Ok(true) => Some(AlertPayload {
                label: label.to_string(),
                contract_id: contract_id.to_string(),
                contract_type: ContractType::from_contract_id(contract_id)
                    .unwrap_or(ContractType::Soroban),
                network: network.clone(),
                network_passphrase: passphrase.clone(),
                rule_type: rule.rule_type(),
                rule_name: rule.name().map(str::to_string),
                rule_triggered: rule.label(),
                transaction_hash: tx.hash.clone(),
                function_name: tx.function_names.first().cloned(),
                function_names: tx.function_names.clone(),
                amount_xlm: tx.amount_stroops.map(|s| s / 10_000_000),
                amount_stroops: tx.amount_stroops,
                payments: tx.payments.clone(),
                fee_charged_stroops: tx.fee_charged_stroops,
                operation_count: tx.operation_count,
                memo_type: tx.memo_type.clone(),
                memo: tx.memo.clone(),
                timestamp,
                timestamp_iso: timestamp_iso.clone(),
                horizon_link: horizon_link.clone(),
                explorer_link: explorer_link.clone(),
                ledger_sequence: tx.ledger_sequence,
                source_account: tx.source_account.clone(),
                tags: tags.cloned(),
                suppressed_since_last: None,
            }),
            Ok(false) => None,
            Err(e) => {
                tracing::warn!(
                    tx = %tx.hash,
                    rule = %rule.label(),
                    error = %e,
                    "rule evaluation error — skipping"
                );
                None
            }
        })
        .collect()
}

// NOTE: When adding a new AlertRule variant, update both `eval_rule()` and
// `AlertRule::label()` together. Rust's exhaustive matching catches missing arms,
// but this convention should be preserved for new rule variants.
fn eval_rule(
    rule: &AlertRule,
    tx: &EnrichedTransaction,
    contract_id: &str,
    tracker: &mut SuccessRateTracker,
) -> Result<bool> {
    eval_rule_with_clock(rule, tx, contract_id, tracker, &clock::production_clock())
}

/// Internal rule evaluation with clock injection for testing.
fn eval_rule_with_clock(
    rule: &AlertRule,
    tx: &EnrichedTransaction,
    contract_id: &str,
    tracker: &mut SuccessRateTracker,
    clock: &std::sync::Arc<dyn Clock>,
) -> Result<bool> {
    Ok(match rule {
        AlertRule::AnyTransaction { .. } => true,

        AlertRule::TransactionFailed { .. } => !tx.successful,

        AlertRule::InsufficientFunds { .. } => {
            !tx.successful && tx.result_code == Some(TX_INSUFFICIENT_BALANCE)
        }

        AlertRule::SorobanInvocation { .. } => !tx.function_names.is_empty(),

        AlertRule::LargeTransfer { threshold_xlm, threshold_stroops, asset_code, .. } => {
            let threshold = match (threshold_xlm, threshold_stroops) {
                (Some(xlm), None) => xlm
                    .checked_mul(10_000_000)
                    .context("threshold_xlm overflow when converting to stroops")?,
                (None, Some(stroops)) => *stroops,
                _ => bail!("LargeTransfer requires exactly one of threshold_xlm or threshold_stroops"),
            };
            let amount = match asset_code {
                Some(code) => asset_amount_stroops(&tx.payments, code),
                None => tx.amount_stroops,
            };
            amount
                .map(|s| s >= threshold)
                .unwrap_or(false)
        }

        // Exact, case-sensitive match: Soroban function names are case-sensitive
        // symbols, so `Withdraw` and `withdraw` are different functions.
        // (`AdminFunctionCalled` below is deliberately case-insensitive.)
        AlertRule::FunctionCalled { function_name, .. } => tx
            .function_names
            .iter()
            .any(|f| f == function_name.as_str()),

        AlertRule::FunctionCallCount { function_name, min_count, .. } => {
            *min_count > 0
                && tx.function_names.iter().filter(|name| *name == function_name).count()
                    >= *min_count as usize
        }

        AlertRule::AdminFunctionCalled { function_names, .. } => tx
            .function_names
            .iter()
            .any(|f| {
                let f_lower = f.to_lowercase();
                function_names.iter().any(|n| n.to_lowercase() == f_lower)
            }),

        AlertRule::HighFee { threshold_stroops, threshold_xlm, .. } => {
            // `threshold_xlm` is converted to stroops during validation; derive the
            // effective stroop threshold here so the conversion is exercised at eval time.
            let effective_stroops = match threshold_xlm {
                Some(xlm) => xlm
                    .checked_mul(10_000_000)
                    .context("threshold_xlm overflow when converting to stroops")?,
                None => *threshold_stroops,
            };
            tx.fee_charged_stroops
                .map(|f| f >= effective_stroops)
                .unwrap_or(false)
        }

        AlertRule::SourceAccountMatch { source_account, .. } => {
            tx.source_account.as_deref() == Some(source_account.as_str())
        }

        AlertRule::MultiSigThreshold { min_signers, .. } => tx
            .signer_count
            .map(|count| count > *min_signers)
            .unwrap_or(false),

        AlertRule::TimeWindow { hours_utc, weekdays, wrap_rule, .. } => {
            eval_time_window(hours_utc, weekdays, wrap_rule.as_deref(), tx, clock.now())?
        }

        AlertRule::LedgerSequenceRange { from, to, .. } => {
            if from > to {
                bail!("invalid LedgerSequenceRange: from ({}) > to ({})", from, to);
            }
            // ledger_sequence field not available on EnrichedTransaction in this branch
            false
        }

        AlertRule::FirstActivityAfterIdle { idle_hours } => {
            if *idle_hours < 1 {
                bail!("FirstActivityAfterIdle requires idle_hours >= 1, got {}", idle_hours);
            }
            let threshold_secs = idle_hours
                .checked_mul(3600)
                .context("idle_hours overflow when converting to seconds")?;
            // No prior history (first poll after startup) is defined as non-firing.
            tx.contract_idle_secs
                .map(|idle| idle >= threshold_secs)
                .unwrap_or(false)
        }
    })
}

pub fn eval_time_window(
    hours_utc: &str,
    weekdays: &[String],
    wrap_rule: Option<&str>,
    tx: &EnrichedTransaction,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    use chrono::{Datelike, Timelike};
    if !weekdays.is_empty() {
        let day_str = match now.weekday() {
            chrono::Weekday::Mon => "mon",
            chrono::Weekday::Tue => "tue",
            chrono::Weekday::Wed => "wed",
            chrono::Weekday::Thu => "thu",
            chrono::Weekday::Fri => "fri",
            chrono::Weekday::Sat => "sat",
            chrono::Weekday::Sun => "sun",
        };
        if !weekdays.iter().any(|d| d.to_lowercase() == day_str) {
            return Ok(false);
        }
    }

    let parts: Vec<&str> = hours_utc.split('-').collect();
    if parts.len() == 2 {
        let parse_hm = |s: &str| -> Result<(u32, u32)> {
            let hm: Vec<&str> = s.split(':').collect();
            if hm.len() != 2 {
                bail!("invalid time component '{}'", s);
            }
            Ok((hm[0].parse()?, hm[1].parse()?))
        };
        let (sh, sm) = parse_hm(parts[0])?;
        let (eh, em) = parse_hm(parts[1])?;
        let now_minutes = now.hour() * 60 + now.minute();
        let start_minutes = sh * 60 + sm;
        let end_minutes = eh * 60 + em;

        let in_window = if start_minutes <= end_minutes {
            now_minutes >= start_minutes && now_minutes <= end_minutes
        } else {
            now_minutes >= start_minutes || now_minutes <= end_minutes
        };
        if !in_window {
            return Ok(false);
        }
    }

    if let Some(wrapped) = wrap_rule {
        match wrapped {
            "TransactionFailed" => Ok(!tx.successful),
            "InsufficientFunds" => Ok(!tx.successful && tx.result_code == Some(TX_INSUFFICIENT_BALANCE)),
            "SorobanInvocation" => Ok(!tx.function_names.is_empty()),
            "LargeTransfer" => Ok(tx.amount_stroops.map(|s| s > 0).unwrap_or(false)),
            "AnyTransaction" => Ok(true),
            _ => Ok(true),
        }
    } else {
        Ok(true)
    }
}

/// Per-contract context needed to build an [`AlertPayload`].
///
/// This is the single source of truth for everything a payload needs that is
/// not carried by the transaction or the rule itself. `evaluate()` and
/// `evaluate_with_tracker()` build one of these per transaction and route every
/// payload through [`AlertPayload::new`], so there is exactly one construction
/// site for `AlertPayload`.
#[derive(Debug, Clone, Copy)]
pub struct PayloadContext<'a> {
    pub label: &'a str,
    pub contract_id: &'a str,
    pub network: &'a Network,
    pub horizon_base: &'a str,
    pub explorer_base: &'a str,
    pub tags: Option<&'a HashMap<String, String>>,
}

impl AlertPayload {
    /// Build the webhook payload for `rule` matching `tx` on the contract described by `ctx`.
    ///
    /// This is the **only** place in the crate where an `AlertPayload` is
    /// constructed field-by-field. All other entry points (including
    /// `evaluate()` / `evaluate_with_tracker()`) delegate here.
    pub fn new(ctx: &PayloadContext<'_>, tx: &EnrichedTransaction, rule: &AlertRule) -> Self {
        let horizon_base = ctx.horizon_base.trim_end_matches('/');
        let explorer_base = ctx.explorer_base.trim_end_matches('/');
        Self {
            label: ctx.label.to_string(),
            contract_id: ctx.contract_id.to_string(),
            contract_type: ContractType::from_contract_id(ctx.contract_id)
                .unwrap_or(ContractType::Soroban),
            network: ctx.network.clone(),
            network_passphrase: network_passphrase(ctx.network),
            rule_type: rule.rule_type(),
            rule_name: rule.name().map(str::to_string),
            rule_triggered: rule.label(),
            transaction_hash: tx.hash.clone(),
            function_name: tx.function_names.first().cloned(),
            function_names: tx.function_names.clone(),
            amount_xlm: tx.amount_stroops.map(|s| s / 10_000_000),
            amount_stroops: tx.amount_stroops,
            payments: tx.payments.clone(),
            fee_charged_stroops: tx.fee_charged_stroops,
            operation_count: tx.operation_count,
            memo_type: tx.memo_type.clone(),
            memo: tx.memo.clone(),
            timestamp: tx.timestamp.timestamp(),
            timestamp_iso: tx.timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            horizon_link: format!("{}/transactions/{}", horizon_base, tx.hash),
            explorer_link: format!("{}/tx/{}", explorer_base, tx.hash),
            ledger_sequence: tx.ledger_sequence,
            source_account: tx.source_account.clone(),
            tags: ctx.tags.cloned(),
            suppressed_since_last: None,
        }
    }

    /// Builder helper to override the label (used by test-webhook).
    pub fn with_label(mut self, label: String) -> Self {
        self.label = label;
        self
    }
}

#[cfg(test)]
impl AlertPayload {
    pub fn builder(
        label: impl Into<String>,
        contract_id: impl Into<String>,
        network: Network,
        rule_type: impl Into<String>,
        rule_triggered: impl Into<String>,
        transaction_hash: impl Into<String>,
    ) -> AlertPayloadBuilder {
        AlertPayloadBuilder {
            label: label.into(),
            contract_id: contract_id.into(),
            network,
            rule_type: rule_type.into(),
            rule_name: None,
            rule_triggered: rule_triggered.into(),
            transaction_hash: transaction_hash.into(),
            function_name: None,
            function_names: Vec::new(),
            amount_xlm: None,
            amount_stroops: None,
            payments: Vec::new(),
            fee_charged_stroops: None,
            operation_count: None,
            memo_type: None,
            memo: None,
            timestamp: 0,
            timestamp_iso: "1970-01-01T00:00:00Z".into(),
            horizon_link: String::new(),
            explorer_link: String::new(),
            ledger_sequence: None,
            source_account: None,
            tags: None,
            suppressed_since_last: None,
        }
    }
}

#[cfg(test)]
#[must_use]
pub struct AlertPayloadBuilder {
    label: String,
    contract_id: String,
    network: Network,
    rule_type: String,
    rule_name: Option<String>,
    rule_triggered: String,
    transaction_hash: String,
    function_name: Option<String>,
    function_names: Vec<String>,
    amount_xlm: Option<u64>,
    amount_stroops: Option<u64>,
    payments: Vec<PaymentLeg>,
    fee_charged_stroops: Option<u64>,
    operation_count: Option<u32>,
    memo_type: Option<String>,
    memo: Option<String>,
    timestamp: i64,
    timestamp_iso: String,
    horizon_link: String,
    explorer_link: String,
    ledger_sequence: Option<u32>,
    source_account: Option<String>,
    tags: Option<HashMap<String, String>>,
    suppressed_since_last: Option<BTreeMap<String, u64>>,
}

#[cfg(test)]
impl AlertPayloadBuilder {
    pub fn op_type_histogram(mut self, histogram: HashMap<String, u32>) -> Self {
        self.op_type_histogram = histogram;
        self
    }
    pub fn function_name(mut self, name: impl Into<String>) -> Self {
        let n = name.into();
        self.function_name = Some(n.clone());
        if self.function_names.is_empty() {
            self.function_names.push(n);
        }
        self
    }

    pub fn function_names(mut self, names: Vec<String>) -> Self {
        self.function_names = names;
        self
    }

    pub fn amount_xlm(mut self, xlm: u64) -> Self {
        self.amount_xlm = Some(xlm);
        self
    }

    pub fn amount_stroops(mut self, stroops: u64) -> Self {
        self.amount_stroops = Some(stroops);
        self
    }

    pub fn payments(mut self, payments: Vec<PaymentLeg>) -> Self {
        self.payments = payments;
        self
    }

    pub fn fee_charged_stroops(mut self, fee: u64) -> Self {
        self.fee_charged_stroops = Some(fee);
        self
    }

    pub fn operation_count(mut self, count: u32) -> Self {
        self.operation_count = Some(count);
        self
    }

    pub fn memo(mut self, memo_type: impl Into<String>, memo: impl Into<String>) -> Self {
        self.memo_type = Some(memo_type.into());
        self.memo = Some(memo.into());
        self
    }

    pub fn timestamp(mut self, ts: i64, iso: impl Into<String>) -> Self {
        self.timestamp = ts;
        self.timestamp_iso = iso.into();
        self
    }

    pub fn horizon_link(mut self, link: impl Into<String>) -> Self {
        self.horizon_link = link.into();
        self
    }

    pub fn explorer_link(mut self, link: impl Into<String>) -> Self {
        self.explorer_link = link.into();
        self
    }

    pub fn ledger_sequence(mut self, seq: u32) -> Self {
        self.ledger_sequence = Some(seq);
        self
    }

    pub fn source_account(mut self, account: impl Into<String>) -> Self {
        self.source_account = Some(account.into());
        self
    }

    /// Attach per-rule-type counts of alerts suppressed since the last
    /// delivered payload (Issue #745).
    pub fn suppressed_since_last(mut self, counts: BTreeMap<String, u64>) -> Self {
        self.suppressed_since_last = Some(counts);
        self
    }

    pub fn rule_name(mut self, name: impl Into<String>) -> Self {
        self.rule_name = Some(name.into());
        self
    }

    pub fn build(self) -> AlertPayload {
        AlertPayload {
            contract_type: ContractType::from_contract_id(&self.contract_id)
                .unwrap_or(ContractType::Soroban),
            label: self.label,
            contract_id: self.contract_id,
            network: self.network,
            rule_type: self.rule_type,
            rule_name: self.rule_name,
            rule_triggered: self.rule_triggered,
            transaction_hash: self.transaction_hash,
            function_name: self.function_name,
            function_names: self.function_names,
            amount_xlm: self.amount_xlm,
            amount_stroops: self.amount_stroops,
            payments: self.payments,
            fee_charged_stroops: self.fee_charged_stroops,
            operation_count: self.operation_count,
            memo_type: self.memo_type,
            memo: self.memo,
            timestamp: self.timestamp,
            timestamp_iso: self.timestamp_iso,
            horizon_link: self.horizon_link,
            explorer_link: self.explorer_link,
            ledger_sequence: self.ledger_sequence,
            source_account: self.source_account,
            tags: self.tags,
            suppressed_since_last: self.suppressed_since_last,
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use chrono::Datelike;

    /// Issue #745: the `suppressed_since_last` annotation is omitted from the
    /// wire format unless the poller attached it, so golden payload shapes for
    /// unannotated alerts are unchanged.
    #[test]
    fn suppressed_annotation_serializes_only_when_present() {
        let base = || {
            AlertPayload::builder(
                "c", "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                Network::Testnet, "AnyTransaction", "AnyTransaction", "tx1",
            )
            .build()
        };

        let unannotated = serde_json::to_value(base()).unwrap();
        assert!(unannotated.get("suppressed_since_last").is_none());

        let mut counts = BTreeMap::new();
        counts.insert("AnyTransaction".to_string(), 3);
        let annotated = serde_json::to_value(base().suppressed_since_last(counts)).unwrap();
        assert_eq!(annotated["suppressed_since_last"]["AnyTransaction"], 3);
    }

    #[test]
    fn time_window_evaluates_correctly_with_mocked_time() {
        use chrono::TimeZone;
        let tx = make_tx(true, &[], None);

        // Monday 10:30 UTC - should be inside "09:00-17:00" and ["Mon", "Tue"]
        let monday_morning = chrono::Utc.with_ymd_and_hms(2024, 1, 15, 10, 30, 0).unwrap();
        let res = eval_time_window(
            "09:00-17:00",
            &["Mon".into(), "Tue".into()],
            None,
            &tx,
            monday_morning,
        ).unwrap();
        assert!(res, "Monday 10:30 UTC should match business hours");

        // Monday 18:30 UTC - outside hours
        let monday_evening = chrono::Utc.with_ymd_and_hms(2024, 1, 15, 18, 30, 0).unwrap();
        let res_evening = eval_time_window(
            "09:00-17:00",
            &["Mon".into(), "Tue".into()],
            None,
            &tx,
            monday_evening,
        ).unwrap();
        assert!(!res_evening, "Monday 18:30 UTC should be outside business hours");

        // Sunday 10:30 UTC - wrong weekday
        let sunday = chrono::Utc.with_ymd_and_hms(2024, 1, 14, 10, 30, 0).unwrap();
        let res_sunday = eval_time_window(
            "09:00-17:00",
            &["Mon".into(), "Tue".into()],
            None,
            &tx,
            sunday,
        ).unwrap();
        assert!(!res_sunday, "Sunday should be suppressed");
    }

    // ── Issue #454: wrap_rule must not always fire ───────────────────────────

    /// Issue #454: for every `AlertRule` variant name used as a `wrap_rule`, a
    /// transaction crafted NOT to match that rule's condition must yield
    /// `Ok(false)` from `eval_time_window` — not the always-true fallthrough.
    #[test]
    fn time_window_wrap_rule_does_not_fire_when_inner_rule_does_not_match() {
        use chrono::TimeZone;

        // A transaction that matches none of the wrapped rule conditions:
        // successful, no functions, no amount, no fee, no source account,
        // no result code.
        let tx = make_tx(true, &[], None);

        // A time that is inside the window so the window itself does not
        // short-circuit to false — we want to exercise the wrap_rule matcher.
        let inside = chrono::Utc.with_ymd_and_hms(2024, 1, 15, 10, 30, 0).unwrap();

        let variants = [
            "AnyTransaction",
            "TransactionFailed",
            "InsufficientFunds",
            "SorobanInvocation",
            "LargeTransfer",
            "FunctionCalled",
            "AdminFunctionCalled",
            "HighFee",
            "SourceAccountMatch",
        ];

        for variant in variants {
            // AnyTransaction always matches by definition, so skip it here.
            if variant == "AnyTransaction" {
                continue;
            }
            let result = eval_time_window(
                "09:00-17:00",
                &[],
                Some(variant),
                &tx,
                inside,
            )
            .unwrap_or_else(|e| panic!("eval_time_window errored for {}: {}", variant, e));
            assert!(
                !result,
                "wrap_rule {:?} fired for a non-matching transaction (should be false)",
                variant
            );
        }
    }

    use txwatch_config::{AlertRule, Network};

    #[test]
    fn function_call_count_matches_exact_name_at_or_above_minimum() {
        for (names, expected) in [(&["transfer", "Transfer"][..], false), (&["transfer", "transfer"][..], true), (&["transfer", "transfer", "transfer"][..], true)] {
            let tx = make_tx(true, names, None);
            let alerts = run(&[AlertRule::FunctionCallCount {
                function_name: "transfer".into(), min_count: 2,
            }], &tx);
            assert_eq!(!alerts.is_empty(), expected);
        }
    }

    #[test]
    fn multi_sig_threshold_fires_only_above_minimum() {
        let rule = AlertRule::MultiSigThreshold { name: None, min_signers: 2 };

        for (signer_count, expected) in [
            (Some(1), false),
            (Some(2), false),
            (Some(3), true),
            (None, false),
        ] {
            let mut tx = make_tx(true, &[], None);
            tx.signer_count = signer_count;
            let alerts = run(std::slice::from_ref(&rule), &tx);
            assert_eq!(
                !alerts.is_empty(),
                expected,
                "unexpected result for signer_count {:?}",
                signer_count
            );
        }
    }

    #[test]
    fn transaction_signer_count_reads_signature_vector_from_envelope_xdr() {
        let envelope = test_envelope_xdr_with_signatures(3);
        assert_eq!(transaction_signer_count(&envelope), Some(3));
        assert_eq!(transaction_signer_count("not base64 XDR"), None);
    }

    /// Issue #632: fee-bump envelopes count both the inner V1 transaction's
    /// signatures and the outer fee-bump envelope's signatures, and malformed
    /// / truncated / oversized envelopes safely return `None`.
    #[test]
    fn transaction_signer_count_handles_fee_bump_and_malformed_envelopes() {
        // Plain multi-sig V1 envelope: 2 signatures.
        let plain = test_envelope_xdr_with_signatures(2);
        assert_eq!(transaction_signer_count(&plain), Some(2));

        // Fee-bump envelope wrapping a 2-sig inner V1 tx with 1 outer fee signer = 3 total.
        let fee_bump = test_fee_bump_envelope_xdr(2, 1);
        assert_eq!(transaction_signer_count(&fee_bump), Some(3));

        // Boundary check: MultiSigThreshold { min_signers: 2 } does not fire at 2, fires at 3.
        let rule = AlertRule::MultiSigThreshold { name: None, min_signers: 2 };
        let mut tx_at_bound = make_tx(true, &[], None);
        tx_at_bound.signer_count = transaction_signer_count(&plain);
        assert!(run(std::slice::from_ref(&rule), &tx_at_bound).is_empty());

        let mut tx_above_bound = make_tx(true, &[], None);
        tx_above_bound.signer_count = transaction_signer_count(&fee_bump);
        assert_eq!(run(std::slice::from_ref(&rule), &tx_above_bound).len(), 1);

        // Malformed / empty / truncated envelopes return None.
        assert_eq!(transaction_signer_count(""), None);
        assert_eq!(transaction_signer_count("AAAA"), None);
        use base64::Engine;
        let truncated = base64::engine::general_purpose::STANDARD.encode([0_u8, 0, 0, 2, 0, 0]);
        assert_eq!(transaction_signer_count(&truncated), None);
        let oversized = base64::engine::general_purpose::STANDARD.encode(vec![0_u8; MAX_ENVELOPE_BYTES + 1]);
        assert_eq!(transaction_signer_count(&oversized), None);
    }

    /// Issue #633: `rule_name` propagates (or serializes as explicit `null`)
    /// across multiple rule variants.
    #[test]
    fn rule_name_propagates_into_alert_payloads() {
        let tx = make_tx(false, &["drain"], Some(50_000_000_000));
        let rules = vec![
            AlertRule::AnyTransaction {
                name: Some("All traffic".into()),
            },
            AlertRule::TransactionFailed {
                name: None,
            },
            AlertRule::FunctionCalled {
                name: Some("Escrow admin drain watch".into()),
                function_name: "drain".into(),
            },
        ];
        let payloads = run(&rules, &tx);
        assert_eq!(payloads.len(), 3);

        assert_eq!(payloads[0].rule_name.as_deref(), Some("All traffic"));
        assert_eq!(payloads[1].rule_name, None);
        assert_eq!(payloads[2].rule_name.as_deref(), Some("Escrow admin drain watch"));

        // Verify explicit `null` is present on the wire when unset.
        let unnamed_json = serde_json::to_value(&payloads[1]).unwrap();
        assert!(unnamed_json.as_object().unwrap().contains_key("rule_name"));
        assert!(unnamed_json["rule_name"].is_null());

        let named_json = serde_json::to_value(&payloads[2]).unwrap();
        assert_eq!(named_json["rule_name"], "Escrow admin drain watch");
    }

    /// Appends `signature_count` minimal `DecoratedSignature` entries to `xdr`.
    fn push_test_signatures(xdr: &mut Vec<u8>, signature_count: u32) {
        xdr.extend_from_slice(&signature_count.to_be_bytes());
        for _ in 0..signature_count {
            xdr.extend_from_slice(&[0; 4]); // SignatureHint
            xdr.extend_from_slice(&1_u32.to_be_bytes()); // one-byte signature
            xdr.push(0);
            xdr.extend_from_slice(&[0; 3]); // XDR padding
        }
    }

    /// Appends a minimal `TransactionV1Envelope` body (after its discriminant).
    fn push_test_v1_envelope_body(xdr: &mut Vec<u8>, signature_count: u32) {
        // MuxedAccount::Ed25519, followed by the key bytes.
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        xdr.extend_from_slice(&[0; 32]);
        // Transaction fee and sequence number.
        xdr.extend_from_slice(&0_u32.to_be_bytes());
        xdr.extend_from_slice(&0_i64.to_be_bytes());
        // Preconditions::None, Memo::None, empty operations, TransactionExt::V0.
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        xdr.extend_from_slice(&0_u32.to_be_bytes());
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        push_test_signatures(xdr, signature_count);
    }

    /// Builds a minimal valid V1 transaction envelope with the requested number
    /// of decorated signatures. Its transaction has no operations or preconditions.
    fn test_envelope_xdr_with_signatures(signature_count: u32) -> String {
        use base64::Engine;

        let mut xdr = Vec::new();
        // TransactionEnvelope::Tx discriminant.
        xdr.extend_from_slice(&2_i32.to_be_bytes());
        push_test_v1_envelope_body(&mut xdr, signature_count);

        base64::engine::general_purpose::STANDARD.encode(xdr)
    }

    /// Builds a minimal valid `FeeBumpTransactionEnvelope` wrapping a V1 inner
    /// transaction with `inner_signatures` and carrying `outer_signatures`.
    fn test_fee_bump_envelope_xdr(inner_signatures: u32, outer_signatures: u32) -> String {
        use base64::Engine;

        let mut xdr = Vec::new();
        // TransactionEnvelope::TxFeeBump discriminant.
        xdr.extend_from_slice(&5_i32.to_be_bytes());
        // FeeBumpTransaction.feeSource (MuxedAccount::Ed25519).
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        xdr.extend_from_slice(&[0; 32]);
        // FeeBumpTransaction.fee (int64).
        xdr.extend_from_slice(&200_i64.to_be_bytes());
        // FeeBumpTransaction.innerTx discriminant (ENVELOPE_TYPE_TX = 2) + V1 envelope.
        xdr.extend_from_slice(&2_i32.to_be_bytes());
        push_test_v1_envelope_body(&mut xdr, inner_signatures);
        // FeeBumpTransaction.ext (0 = void).
        xdr.extend_from_slice(&0_i32.to_be_bytes());
        // Outer FeeBumpTransactionEnvelope signatures.
        push_test_signatures(&mut xdr, outer_signatures);

        base64::engine::general_purpose::STANDARD.encode(xdr)
    }

    fn make_tx(
        successful: bool,
        function_names: &[&str],
        amount_stroops: Option<u64>,
    ) -> EnrichedTransaction {
        let function_names: Vec<String> = function_names.iter().map(|s| s.to_string()).collect();

        EnrichedTransaction {
            hash:           "abc123".into(),
            timestamp:      "2024-01-15T12:00:00Z".parse().unwrap(),
            successful,
            paging_token: "100".into(),
            function_names: function_names.iter().map(|s| s.to_string()).collect(),
            amount_stroops,
            payments: Vec::new(),
            fee_charged_stroops: None,
            operation_count: None,
            memo_type: None,
            memo: None,
            result_code: None,
            source_account: None,
            signer_count: None,
            contract_idle_secs: None,
        }
    }

    fn run(rules: &[AlertRule], tx: &EnrichedTransaction) -> Vec<AlertPayload> {
        evaluate(
            "Label",
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            &Network::Testnet,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            rules,
            None,
            tx,
        )
    }

    /// Issue #272: a payload built by `evaluate` serializes to exactly the
    /// fields documented in the README webhook payload section.
    #[test]
    fn alert_payload_json_includes_all_documented_fields() {
        let tx = make_tx(true, &["transfer"], Some(150_000_000_000));
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None }], &tx);
        assert_eq!(payloads.len(), 1);

        let json = serde_json::to_value(&payloads[0]).unwrap();
        let object = json.as_object().unwrap();

        let documented = [
            "label",
            "contract_id",
            "contract_type",
            "network",
            "rule_type",
            "rule_triggered",
            "transaction_hash",
            "function_name",
            "function_names",
            "amount_xlm",
            "amount_stroops",
            "payments",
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
            "op_type_histogram",
        ];
        for field in documented {
            assert!(object.contains_key(field), "missing documented field: {}", field);
        }
        assert_eq!(object.len(), documented.len(), "undocumented fields present: {:?}", object.keys());
    }

    // ── Issue #351: contract_type routing field ──────────────────────────────

    #[test]
    fn contract_type_serializes_as_soroban_for_c_address() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(
            payloads[0].contract_id,
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
        );
        assert_eq!(payloads[0].contract_type, ContractType::Soroban);
        let json = serde_json::to_value(&payloads[0]).unwrap();
        assert_eq!(json["contract_type"], "soroban");
    }

    #[test]
    fn contract_type_serializes_as_classic_for_g_address() {
        let tx = make_tx(true, &[], None);
        let payloads = evaluate(
            "Label",
            "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            &Network::Testnet,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &[AlertRule::AnyTransaction],
            None,
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].contract_type, ContractType::Classic);
        let json = serde_json::to_value(&payloads[0]).unwrap();
        assert_eq!(json["contract_type"], "classic");
    }

    #[test]
    fn alert_payload_new_derives_contract_type_from_contract_id() {
        let tx = make_tx(true, &[], None);
        for (contract_id, expected) in [
            ("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4", ContractType::Soroban),
            ("GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", ContractType::Classic),
        ] {
            let ctx = PayloadContext {
                label: "Label",
                contract_id,
                network: "testnet",
                horizon_base: "https://horizon-testnet.stellar.org",
                explorer_base: "https://stellar.expert/explorer/testnet",
                tags: None,
            };
            let payload = AlertPayload::new(&ctx, &tx, &AlertRule::AnyTransaction);
            assert_eq!(payload.contract_type, expected);
        }
    }

    #[test]
    fn any_transaction_always_fires() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_triggered, "AnyTransaction");
    }

    #[test]
    fn any_transaction_fires_on_failed_transaction() {
        let tx = make_tx(false, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_triggered, "AnyTransaction");
    }

    /// Issue #444: every README-documented payload field round-trips through
    /// `AlertPayload::new()` for a fully-populated `EnrichedTransaction`.
    #[test]
    fn alert_payload_new_populates_all_documented_fields() {
        let ctx = PayloadContext {
            label: "Label",
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            network: "testnet",
            horizon_base: "https://horizon-testnet.stellar.org",
            explorer_base: "https://stellar.expert/explorer/testnet",
            tags: None,
        };
        let mut tx = make_tx(true, &["transfer", "withdraw"], Some(150_000_000_000));
        tx.fee_charged_stroops = Some(500);
        tx.operation_count = Some(3);
        tx.memo_type = Some("text".into());
        tx.memo = Some("order-1234".into());
        tx.ledger_sequence = Some(99887766);
        tx.source_account = Some("GABC1234567890".into());

        let payload = AlertPayload::new(&ctx, &tx, &AlertRule::AnyTransaction);

        assert_eq!(payload.label, "Label");
        assert_eq!(payload.contract_id, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4");
        assert_eq!(payload.contract_type, ContractType::Soroban);
        assert_eq!(payload.network, "testnet");
        assert_eq!(payload.rule_type, "AnyTransaction");
        assert_eq!(payload.rule_triggered, "AnyTransaction");
        assert_eq!(payload.transaction_hash, "abc123");
        assert_eq!(payload.function_name.as_deref(), Some("transfer"));
        assert_eq!(payload.function_names, vec!["transfer", "withdraw"]);
        assert_eq!(payload.amount_xlm, Some(15_000));
        assert_eq!(payload.amount_stroops, Some(150_000_000_000));
        assert_eq!(payload.fee_charged_stroops, Some(500));
        assert_eq!(payload.operation_count, Some(3));
        assert_eq!(payload.memo_type.as_deref(), Some("text"));
        assert_eq!(payload.memo.as_deref(), Some("order-1234"));
        assert_eq!(payload.timestamp, tx.timestamp.timestamp());
        assert_eq!(payload.timestamp_iso, "2024-01-15T12:00:00Z");
        assert_eq!(
            payload.horizon_link,
            "https://horizon-testnet.stellar.org/transactions/abc123"
        );
        assert_eq!(
            payload.explorer_link,
            "https://stellar.expert/explorer/testnet/tx/abc123"
        );
        assert_eq!(payload.ledger_sequence, Some(99887766));
        assert_eq!(payload.source_account.as_deref(), Some("GABC1234567890"));

        // The serialized JSON must contain every documented field.
        let json = serde_json::to_value(&payload).unwrap();
        let object = json.as_object().unwrap();
        let documented = [
            "label",
            "contract_id",
            "contract_type",
            "network",
            "rule_type",
            "rule_triggered",
            "transaction_hash",
            "function_name",
            "function_names",
            "amount_xlm",
            "amount_stroops",
            "payments",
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
            "op_type_histogram",
        ];
        for field in documented {
            assert!(object.contains_key(field), "missing documented field: {}", field);
        }
        assert_eq!(object.len(), documented.len(), "undocumented fields present: {:?}", object.keys());
    }

    #[test]
    fn alert_payload_new_populates_fields_from_context_and_transaction() {
        let ctx = PayloadContext {
            label: "Label",
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            network: "testnet",
            horizon_base: "https://horizon-testnet.stellar.org",
            explorer_base: "https://stellar.expert/explorer/testnet",
            tags: None,
        };
        let mut tx = make_tx(true, &["transfer", "withdraw"], Some(15_000 * 10_000_000));
        tx.fee_charged_stroops = Some(500);

        let payload = AlertPayload::new(&ctx, &tx, &AlertRule::AnyTransaction);

        assert_eq!(payload.label, "Label");
        assert_eq!(payload.network, "testnet");
        assert_eq!(payload.rule_type, "AnyTransaction");
        assert_eq!(payload.rule_triggered, "AnyTransaction");
        assert_eq!(payload.transaction_hash, "abc123");
        assert_eq!(payload.function_name.as_deref(), Some("transfer"));
        assert_eq!(payload.function_names, vec!["transfer", "withdraw"]);
        assert_eq!(payload.amount_xlm, Some(15_000));
        assert_eq!(payload.fee_charged_stroops, Some(500));
        assert_eq!(payload.timestamp_iso, "2024-01-15T12:00:00Z");
        assert_eq!(
            payload.horizon_link,
            "https://horizon-testnet.stellar.org/transactions/abc123"
        );
        assert_eq!(
            payload.explorer_link,
            "https://stellar.expert/explorer/testnet/tx/abc123"
        );
    }

    #[test]
    fn evaluate_forwards_contract_tags_to_every_payload() {
        let tags = HashMap::from([
            ("team".to_string(), "defi".to_string()),
            ("severity".to_string(), "high".to_string()),
        ]);
        let tx = make_tx(false, &[], None);
        let payloads = evaluate(
            "Label",
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            "testnet",
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &[AlertRule::AnyTransaction, AlertRule::TransactionFailed],
            Some(&tags),
            &tx,
        );
        assert_eq!(payloads.len(), 2);
        for payload in &payloads {
            assert_eq!(payload.tags.as_ref(), Some(&tags));
        }
    }

    #[test]
    fn evaluate_without_tags_yields_none() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(payloads[0].tags, None);
    }

    #[test]
    fn rule_label_formats_are_stable() {
        assert_eq!(AlertRule::AnyTransaction { name: None }.label(), "AnyTransaction");
        assert_eq!(AlertRule::TransactionFailed { name: None }.label(), "TransactionFailed");
        assert_eq!(AlertRule::LargeTransfer { name: None, threshold_xlm: Some(10_000), threshold_stroops: None, asset_code: None }.label(), "LargeTransfer(>=10000XLM)");
        assert_eq!(AlertRule::FunctionCalled { name: None, function_name: "withdraw".into() }.label(), "FunctionCalled(withdraw)");
        assert_eq!(AlertRule::AdminFunctionCalled { name: None, function_names: vec!["set_admin".into(), "upgrade".into()] }.label(), "AdminFunctionCalled([set_admin, upgrade])");
        assert_eq!(AlertRule::HighFee { name: None, threshold_stroops: 10_000, threshold_xlm: None }.label(), "HighFee(>=10000 stroops)");
    }

    #[test]
    fn transaction_failed_fires_on_failure() {
        let tx = make_tx(false, &[], None);
        let payloads = run(&[AlertRule::TransactionFailed], &tx);
        assert_eq!(payloads.len(), 1);
    }

    // ── Issue #280: InsufficientFunds ────────────────────────────────────────

    /// Base64 `TransactionResult` for txINSUFFICIENT_BALANCE: fee 100 stroops,
    /// result code -7, ext 0. Hand-encoded from the XDR spec, not captured from testnet.
    const INSUFFICIENT_BALANCE_XDR: &str = "AAAAAAAAAGT////5AAAAAA==";
    /// txFAILED (-1) with an empty operation-result array.
    const TX_FAILED_XDR: &str = "AAAAAAAAAGT/////AAAAAAAAAAA=";
    /// txBAD_SEQ (-5).
    const BAD_SEQ_XDR: &str = "AAAAAAAAAGT////7AAAAAA==";

    fn make_tx_with_result(successful: bool, result_xdr: &str) -> EnrichedTransaction {
        let raw = horizon_tx_with_result(successful, result_xdr);
        EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap()
    }

    fn horizon_tx_with_result(successful: bool, result_xdr: &str) -> HorizonTransaction {
        HorizonTransaction {
            hash: "insufficient".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful,
            paging_token: "1".into(),
            fee_charged: Some("100".into()),
            operation_count: None,
            envelope_xdr: None,
            result_xdr: Some(result_xdr.into()),
            memo_type: None,
            memo: None,
            source_account: None,
        }
    }

    #[test]
    fn insufficient_funds_fires_on_insufficient_balance_result() {
        let tx = make_tx_with_result(false, INSUFFICIENT_BALANCE_XDR);
        assert_eq!(tx.result_code, Some(TX_INSUFFICIENT_BALANCE));
        let payloads = run(&[AlertRule::InsufficientFunds], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_triggered, "InsufficientFunds");
        assert_eq!(payloads[0].rule_type, "InsufficientFunds");
    }

    #[test]
    fn insufficient_funds_does_not_fire_on_other_failure_codes() {
        for xdr in [TX_FAILED_XDR, BAD_SEQ_XDR] {
            let tx = make_tx_with_result(false, xdr);
            let payloads = run(&[AlertRule::InsufficientFunds], &tx);
            assert!(payloads.is_empty(), "should not fire for {}", xdr);
        }
    }

    #[test]
    fn insufficient_funds_does_not_fire_on_success() {
        let tx = make_tx_with_result(true, INSUFFICIENT_BALANCE_XDR);
        let payloads = run(&[AlertRule::InsufficientFunds], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn insufficient_funds_does_not_fire_without_result_xdr() {
        let tx = make_tx(false, &[], None);
        let payloads = run(&[AlertRule::InsufficientFunds], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn transaction_result_code_decodes_known_samples() {
        assert_eq!(transaction_result_code(INSUFFICIENT_BALANCE_XDR), Some(-7));
        assert_eq!(transaction_result_code(TX_FAILED_XDR), Some(-1));
        assert_eq!(transaction_result_code(BAD_SEQ_XDR), Some(-5));
    }

    #[test]
    fn transaction_result_code_returns_none_for_bad_input() {
        assert_eq!(transaction_result_code("%%% not base64 %%%"), None);
        assert_eq!(transaction_result_code("AAAAAAAAAGQ="), None); // 8 bytes only
        assert_eq!(transaction_result_code(""), None);
    }

    // ── Issue #647: boundary-length inputs for the result-code decoder ────────

    /// Encode `len` zero bytes as standard base64.
    fn zero_bytes_b64(len: usize) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(vec![0u8; len])
    }

    #[test]
    fn transaction_result_code_boundary_lengths_around_12_bytes() {
        // 11 bytes: one byte short of the 12-byte minimum → None.
        assert_eq!(transaction_result_code(&zero_bytes_b64(11)), None);
        // 12 bytes: exactly the minimum → Some(0) (all-zero discriminant).
        assert_eq!(transaction_result_code(&zero_bytes_b64(12)), Some(0));
        // 13 bytes: one byte above the minimum → still Some(0).
        assert_eq!(transaction_result_code(&zero_bytes_b64(13)), Some(0));
        // 8 bytes (feeCharged only) → None.
        assert_eq!(transaction_result_code(&zero_bytes_b64(8)), None);
        // 0 bytes → None.
        assert_eq!(transaction_result_code(&zero_bytes_b64(0)), None);
    }

    #[test]
    fn transaction_result_code_reads_discriminant_from_bytes_8_to_12() {
        use base64::Engine;
        let mut bytes = vec![0u8; 12];
        bytes[8..12].copy_from_slice(&(-7_i32).to_be_bytes());
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        assert_eq!(transaction_result_code(&encoded), Some(-7));
    }

    // ── Issue #640: SuccessRateThreshold rule ────────────────────────────────

    fn success_rate_rule(window_txs: u32, min_success_ratio: f64) -> AlertRule {
        AlertRule::SuccessRateThreshold { window_txs, min_success_ratio }
    }

    #[test]
    fn success_rate_threshold_validation_accepts_valid_bounds() {
        assert!(validate_success_rate_threshold(1, 1.0).is_ok());
        assert!(validate_success_rate_threshold(10, 0.5).is_ok());
        assert!(validate_success_rate_threshold(100, 0.0001).is_ok());
    }

    #[test]
    fn success_rate_threshold_validation_rejects_invalid_bounds() {
        assert!(validate_success_rate_threshold(0, 0.5).is_err());
        assert!(validate_success_rate_threshold(10, 0.0).is_err());
        assert!(validate_success_rate_threshold(10, -0.1).is_err());
        assert!(validate_success_rate_threshold(10, 1.0001).is_err());
        assert!(validate_success_rate_threshold(10, f64::NAN).is_err());
        assert!(validate_success_rate_threshold(10, f64::INFINITY).is_err());
    }

    #[test]
    fn success_rate_threshold_does_not_fire_on_incomplete_window() {
        let mut tracker = SuccessRateTracker::new();
        let rule = success_rate_rule(3, 0.9);
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        // Two failures recorded, window is 3 → incomplete, must not fire.
        let failed = make_tx(false, &[], None);
        for _ in 0..2 {
            assert!(!eval_rule(&rule, &failed, contract, &mut tracker).unwrap());
        }
        // Third failure completes the window: ratio 0.0 < 0.9 → fires.
        assert!(eval_rule(&rule, &failed, contract, &mut tracker).unwrap());
    }

    #[test]
    fn success_rate_threshold_fires_when_ratio_below_minimum() {
        let mut tracker = SuccessRateTracker::new();
        let rule = success_rate_rule(4, 0.75);
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        let ok = make_tx(true, &[], None);
        let bad = make_tx(false, &[], None);

        // 3 successes, 1 failure → ratio 0.75, not strictly below 0.75 → no fire.
        for tx in [&ok, &ok, &ok, &bad] {
            assert!(!eval_rule(&rule, tx, contract, &mut tracker).unwrap());
        }
        // Another failure rolls the window to 2/4 = 0.5 < 0.75 → fires.
        assert!(eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
    }

    #[test]
    fn success_rate_threshold_does_not_fire_when_ratio_at_or_above_minimum() {
        let mut tracker = SuccessRateTracker::new();
        let rule = success_rate_rule(2, 0.5);
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        let ok = make_tx(true, &[], None);
        let bad = make_tx(false, &[], None);

        // 1 success + 1 failure → ratio 0.5, not below 0.5 → no fire.
        assert!(!eval_rule(&rule, &ok, contract, &mut tracker).unwrap());
        assert!(!eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
        // 1 success + 1 failure again → ratio 0.5 → still no fire.
        assert!(!eval_rule(&rule, &ok, contract, &mut tracker).unwrap());
        assert!(!eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
    }

    #[test]
    fn success_rate_threshold_invalid_params_are_eval_time_errors() {
        let mut tracker = SuccessRateTracker::new();
        let tx = make_tx(true, &[], None);
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        for rule in [
            success_rate_rule(0, 0.5),
            success_rate_rule(5, 0.0),
            success_rate_rule(5, 1.5),
        ] {
            assert!(
                eval_rule(&rule, &tx, contract, &mut tracker).is_err(),
                "invalid SuccessRateThreshold params must be an eval-time error"
            );
        }
    }

    #[test]
    fn success_rate_threshold_windows_are_isolated_per_contract() {
        let mut tracker = SuccessRateTracker::new();
        let rule = success_rate_rule(2, 0.9);
        let contract_a = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let contract_b = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

        let bad = make_tx(false, &[], None);
        // One failure on A, one on B — neither window is complete.
        assert!(!eval_rule(&rule, &bad, contract_a, &mut tracker).unwrap());
        assert!(!eval_rule(&rule, &bad, contract_b, &mut tracker).unwrap());
        // Second failure on A completes A's window → fires for A only.
        assert!(eval_rule(&rule, &bad, contract_a, &mut tracker).unwrap());
        assert!(!eval_rule(&rule, &bad, contract_b, &mut tracker).unwrap());
    }

    #[test]
    fn success_rate_threshold_forget_resets_window() {
        let mut tracker = SuccessRateTracker::new();
        let rule = success_rate_rule(2, 0.9);
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let bad = make_tx(false, &[], None);

        assert!(!eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
        tracker.forget(contract);
        // Window was dropped, so this is again the first sample → no fire.
        assert!(!eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
        // Second sample completes the window → fires.
        assert!(eval_rule(&rule, &bad, contract, &mut tracker).unwrap());
    }

    #[test]
    fn success_rate_threshold_fires_through_evaluate_with_tracker() {
        let contract = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let rule = success_rate_rule(2, 0.9);
        let bad = make_tx(false, &[], None);
        let mut tracker = SuccessRateTracker::new();

        let first = evaluate_with_tracker(
            "Label",
            contract,
            &Network::Testnet,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            std::slice::from_ref(&rule),
            None,
            &bad,
            &mut tracker,
        );
        assert!(first.is_empty(), "incomplete window must not emit a payload");

        let second = evaluate_with_tracker(
            "Label",
            contract,
            &Network::Testnet,
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            std::slice::from_ref(&rule),
            None,
            &bad,
            &mut tracker,
        );
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].rule_type, "SuccessRateThreshold");
    }

    // ── Issue #281: SorobanInvocation ────────────────────────────────────────

    #[test]
    fn soroban_invocation_fires_with_one_function_name() {
        let tx = make_tx(true, &["deposit"], None);
        let payloads = run(&[AlertRule::SorobanInvocation], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_triggered, "SorobanInvocation");
        assert_eq!(payloads[0].rule_type, "SorobanInvocation");
    }

    #[test]
    fn soroban_invocation_fires_with_multiple_function_names() {
        let tx = make_tx(true, &["deposit", "withdraw"], None);
        let payloads = run(&[AlertRule::SorobanInvocation], &tx);
        assert_eq!(payloads.len(), 1);
    }

    #[test]
    fn soroban_invocation_does_not_fire_for_native_only_transaction() {
        let tx = make_tx(true, &[], Some(100_000_000));
        let payloads = run(&[AlertRule::SorobanInvocation], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn transaction_failed_does_not_fire_on_success() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::TransactionFailed], &tx);
        assert!(payloads.is_empty());
    }

    // ── Issue #499: LedgerSequenceRange ──────────────────────────────────────

    fn ledger_rule(from: u32, to: u32) -> AlertRule {
        AlertRule::LedgerSequenceRange { from, to }
    }

    #[test]
    fn ledger_sequence_range_fires_inside_range() {
        let tx = EnrichedTransaction {
            ledger_sequence: Some(500),
            ..make_tx(true, &[], None)
        };
        let payloads = run(&[ledger_rule(100, 1000)], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_type, "LedgerSequenceRange");
    }

    #[test]
    fn ledger_sequence_range_does_not_fire_outside_range() {
        let tx = EnrichedTransaction {
            ledger_sequence: Some(50),
            ..make_tx(true, &[], None)
        };
        assert!(run(&[ledger_rule(100, 1000)], &tx).is_empty());

        let tx = EnrichedTransaction {
            ledger_sequence: Some(2000),
            ..make_tx(true, &[], None)
        };
        assert!(run(&[ledger_rule(100, 1000)], &tx).is_empty());
    }

    #[test]
    fn ledger_sequence_range_fires_on_boundaries() {
        for seq in [100u32, 1000u32] {
            let tx = EnrichedTransaction {
                ledger_sequence: Some(seq),
                ..make_tx(true, &[], None)
            };
            let payloads = run(&[ledger_rule(100, 1000)], &tx);
            assert_eq!(payloads.len(), 1, "boundary ledger {} should fire", seq);
        }
    }

    #[test]
    fn ledger_sequence_range_fires_on_single_ledger_range() {
        let tx = EnrichedTransaction {
            ledger_sequence: Some(42),
            ..make_tx(true, &[], None)
        };
        assert_eq!(run(&[ledger_rule(42, 42)], &tx).len(), 1);
    }

    #[test]
    fn ledger_sequence_range_does_not_fire_when_ledger_missing() {
        let tx = make_tx(true, &[], None);
        assert!(run(&[ledger_rule(0, u32::MAX)], &tx).is_empty());
    }

    #[test]
    fn ledger_sequence_range_invalid_range_does_not_fire() {
        let tx = EnrichedTransaction {
            ledger_sequence: Some(500),
            ..make_tx(true, &[], None)
        };
        // from > to is invalid and must not fire even though 500 is "between" them.
        assert!(run(&[ledger_rule(1000, 100)], &tx).is_empty());
    }

    // ── Issue #541: TimeWindow wrapping LargeTransfer ────────────────────────

    /// Issue #724: audit test verifying that AlertPayload field population
    /// is consistent across all rule variants and both construction paths
    /// (evaluate inline vs AlertPayload::new).
    #[test]
    fn parity_audit_all_rule_variants_populate_documented_fields() {
        // Fully-populated fixture transaction with memo, source account, ledger,
        // fees, and operation count set.
        let mut tx = make_tx(true, &["transfer", "withdraw"], Some(150_000_000_000));
        tx.fee_charged_stroops = Some(1_000);
        tx.operation_count = Some(5);
        tx.memo_type = Some("text".into());
        tx.memo = Some("transaction-id".into());
        tx.ledger_sequence = Some(50_000_000);
        tx.source_account = Some("GBUQWP3BOUZX34ULNQG23RQ6F4BVWCIYU2ISTAD5HLHEBDN34UV5DCJH".into());

        let ctx = PayloadContext {
            label: "Test Contract",
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            network: &Network::Testnet,
            horizon_base: "https://horizon-testnet.stellar.org",
            explorer_base: "https://stellar.expert/explorer/testnet",
            tags: None,
        };

        // For each rule variant, build payloads via both construction paths
        // and assert field equality.
        let all_rules = vec![
            AlertRule::AnyTransaction,
            AlertRule::TransactionFailed,
            AlertRule::InsufficientFunds,
            AlertRule::SorobanInvocation,
            AlertRule::LargeTransfer { threshold_xlm: Some(100), threshold_stroops: None },
            AlertRule::FunctionCalled { function_name: "transfer".into() },
            AlertRule::FunctionCallCount { function_name: "transfer".into(), min_count: 1 },
            AlertRule::AdminFunctionCalled { function_names: vec!["transfer".into()] },
            AlertRule::HighFee { threshold_stroops: 100, threshold_xlm: None },
            AlertRule::SourceAccountMatch { source_account: "GBUQWP3BOUZX34ULNQG23RQ6F4BVWCIYU2ISTAD5HLHEBDN34UV5DCJH".into() },
            AlertRule::MultiSigThreshold { min_signers: 0 },
            AlertRule::TimeWindow { hours_utc: "09:00-17:00".into(), weekdays: vec![], wrap_rule: None },
            AlertRule::LedgerSequenceRange { from: 0, to: 100_000_000 },
        ];

        for rule in all_rules {
            // Path 1: via AlertPayload::new()
            let payload_via_new = AlertPayload::new(&ctx, &tx, &rule);

            // Path 2: via evaluate() inline construction
            let payloads_via_evaluate = evaluate(
                ctx.label,
                ctx.contract_id,
                ctx.network,
                ctx.horizon_base,
                ctx.explorer_base,
                &[rule.clone()],
                None,
                &tx,
            );

            // Ensure at least one payload was generated (the rule matched).
            assert!(!payloads_via_evaluate.is_empty(), "rule {:?} should fire for the fixture tx", rule.rule_type());
            let payload_via_evaluate = &payloads_via_evaluate[0];

            // Assert full field equality between construction paths.
            assert_eq!(
                payload_via_new, payload_via_evaluate,
                "field mismatch for rule {:?} between new() and evaluate() paths",
                rule.rule_type()
            );

            // Verify documented fields are populated for the fixture (except rule-specific optionals).
            assert_eq!(payload_via_new.label, "Test Contract");
            assert_eq!(payload_via_new.contract_id, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
            assert_eq!(payload_via_new.contract_type, ContractType::Soroban);
            assert_eq!(payload_via_new.network, Network::Testnet);
            assert_eq!(payload_via_new.transaction_hash, "abc123");
            assert_eq!(payload_via_new.function_names, vec!["transfer", "withdraw"]);
            assert_eq!(payload_via_new.amount_xlm, Some(15_000));
            assert_eq!(payload_via_new.amount_stroops, Some(150_000_000_000));
            assert_eq!(payload_via_new.fee_charged_stroops, Some(1_000), "fee must always be populated from fixture");
            assert_eq!(payload_via_new.operation_count, Some(5), "operation_count must always be populated from fixture");
            assert_eq!(payload_via_new.memo_type, Some("text".into()), "memo_type must always be populated from fixture");
            assert_eq!(payload_via_new.memo, Some("transaction-id".into()), "memo must always be populated from fixture");
            assert_eq!(payload_via_new.ledger_sequence, Some(50_000_000), "ledger_sequence must always be populated from fixture");
            assert_eq!(
                payload_via_new.source_account,
                Some("GBUQWP3BOUZX34ULNQG23RQ6F4BVWCIYU2ISTAD5HLHEBDN34UV5DCJH".into()),
                "source_account must always be populated from fixture"
            );
        }
    }

    #[test]
    fn time_window_with_large_transfer_wrap_fires_inside_hours() {
        use chrono::TimeZone;
        let tx = make_tx(true, &[], Some(200_000_000_000));
        let monday_morning = chrono::Utc.with_ymd_and_hms(2024, 1, 15, 10, 30, 0).unwrap();
        let res = eval_time_window(
            "09:00-17:00",
            &["Mon".into()],
            Some("LargeTransfer"),
            &tx,
            monday_morning,
        ).unwrap();
        assert!(res, "inside business hours with LargeTransfer match should fire");
    }

    #[test]
    fn time_window_with_large_transfer_wrap_does_not_fire_outside_hours() {
        use chrono::TimeZone;
        let tx = make_tx(true, &[], Some(200_000_000_000));
        let monday_evening = chrono::Utc.with_ymd_and_hms(2024, 1, 15, 18, 30, 0).unwrap();
        let res = eval_time_window(
            "09:00-17:00",
            &["Mon".into()],
            Some("LargeTransfer"),
            &tx,
            monday_evening,
        ).unwrap();
        assert!(!res, "outside business hours must not fire even if LargeTransfer matches");
    }

    #[test]
    fn time_window_rule_uses_transaction_timestamp_not_wall_clock() {
        let rule = AlertRule::TimeWindow {
            hours_utc: "09:00-17:00".into(),
            weekdays: vec!["Mon".into()],
            wrap_rule: None,
        };

        // 2024-01-15 is a Monday and 2024-01-14 is a Sunday. If rule evaluation
        // used the wall clock, both transactions would get the same result.
        let mut monday = make_tx(true, &[], None);
        monday.timestamp = "2024-01-15T10:00:00Z".parse().unwrap();
        let mut sunday = make_tx(true, &[], None);
        sunday.timestamp = "2024-01-14T10:00:00Z".parse().unwrap();

        assert_eq!(run(std::slice::from_ref(&rule), &monday).len(), 1);
        assert!(run(&[rule], &sunday).is_empty());
    }

    #[test]
    fn large_transfer_fires_at_threshold() {
        // exactly 10_000 XLM = 100_000_000_000 stroops
        let tx = make_tx(true, &[], Some(100_000_000_000));
        let payloads = run(
            &[AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].amount_xlm, Some(10_000));
    }

    #[test]
    fn large_transfer_does_not_fire_below_threshold() {
        let tx = make_tx(true, &[], Some(9_999 * 10_000_000));
        let payloads = run(
            &[AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn large_transfer_no_amount_does_not_fire() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: Some(1), threshold_stroops: None }], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn large_transfer_overflow_is_handled_gracefully() {
        let tx = make_tx(true, &[], Some(1_000_000_000_000_000));
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: Some(u64::MAX), threshold_stroops: None }], &tx);
        assert!(payloads.is_empty(), "overflowing LargeTransfer thresholds should not panic");
    }

    #[test]
    fn large_transfer_payload_keeps_sub_xlm_precision() {
        let tx = make_tx(true, &[], Some(5_000_001));
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: None, threshold_stroops: Some(5_000_000) }], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].amount_xlm, Some(0));
        assert_eq!(payloads[0].amount_stroops, Some(5_000_001));
    }

    #[test]
    fn large_transfer_fires_at_exact_threshold() {
        let tx = make_tx(true, &[], Some(10_000 * 10_000_000));
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None }], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].amount_xlm, Some(10_000));
    }

    #[test]
    fn large_transfer_does_not_fire_one_stroop_below_threshold() {
        let tx = make_tx(true, &[], Some(10_000 * 10_000_000 - 1));
        let payloads = run(&[AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None }], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn function_called_fires_on_match() {
        let tx = make_tx(true, &["withdraw"], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "withdraw".into(),
            }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].function_name.as_deref(), Some("withdraw"));
    }

    #[test]
    fn function_called_does_not_fire_on_mismatch() {
        let tx = make_tx(true, &["deposit"], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "withdraw".into(),
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn function_called_is_case_sensitive() {
        let tx = make_tx(true, &["withdraw"], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "Withdraw".into(),
            }],
            &tx,
        );
        assert!(
            payloads.is_empty(),
            "FunctionCalled must not match a different casing"
        );
    }

    #[test]
    fn explicit_fee_takes_precedence_over_record_fee() {
        let raw = |fee: Option<&str>| HorizonTransaction {
            hash: "h".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: fee.map(Into::into),
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: None,
        };

        let explicit = EnrichedTransaction::from_horizon(raw(Some("100")), vec![], None, Some(999)).unwrap();
        assert_eq!(explicit.fee_charged_stroops, Some(999));

        let fallback = EnrichedTransaction::from_horizon(raw(Some("100")), vec![], None, None).unwrap();
        assert_eq!(fallback.fee_charged_stroops, Some(100));
    }

    #[test]
    fn admin_function_called_fires_on_any_match() {
        let tx = make_tx(true, &["upgrade"], None);
        let payloads = run(
            &[AlertRule::AdminFunctionCalled {
                function_names: vec!["set_admin".into(), "upgrade".into()],
            }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert!(payloads[0].rule_triggered.contains("upgrade"));
    }

    // ── Issue #546: AdminFunctionCalled is case-insensitive at eval time ──────

    #[test]
    fn admin_function_called_matches_case_insensitively_set_admin() {
        let tx = make_tx(true, &["set_admin"], None);
        let payloads = run(
            &[AlertRule::AdminFunctionCalled {
                function_names: vec!["Set_Admin".into()],
            }],
            &tx,
        );
        assert_eq!(
            payloads.len(),
            1,
            "AdminFunctionCalled('Set_Admin') should match invoked 'set_admin'"
        );
        assert_eq!(payloads[0].rule_type, "AdminFunctionCalled");
    }

    #[test]
    fn admin_function_called_matches_case_insensitively_upgrade() {
        let tx = make_tx(true, &["upgrade"], None);
        let payloads = run(
            &[AlertRule::AdminFunctionCalled {
                function_names: vec!["UPGRADE".into()],
            }],
            &tx,
        );
        assert_eq!(
            payloads.len(),
            1,
            "AdminFunctionCalled('UPGRADE') should match invoked 'upgrade'"
        );
        assert_eq!(payloads[0].rule_type, "AdminFunctionCalled");
    }

    #[test]
    fn function_called_does_not_fire_when_function_name_is_none() {
        let tx = make_tx(true, &[], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "withdraw".into(),
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn admin_function_called_does_not_fire_when_function_name_is_none() {
        let tx = make_tx(true, &[], None);
        let payloads = run(
            &[AlertRule::AdminFunctionCalled {
                function_names: vec!["set_admin".into(), "upgrade".into()],
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn multiple_rules_can_fire_on_same_tx() {
        let tx = make_tx(false, &["set_admin"], Some(200_000_000_000));
        let rules = vec![
            AlertRule::AnyTransaction,
            AlertRule::TransactionFailed,
            AlertRule::LargeTransfer { threshold_xlm: Some(10_000), threshold_stroops: None },
            AlertRule::AdminFunctionCalled {
                function_names: vec!["set_admin".into()],
            },
        ];
        let payloads = run(&rules, &tx);
        assert_eq!(payloads.len(), 4);
    }

    #[test]
    fn horizon_link_is_correct() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(
            payloads[0].horizon_link,
            "https://horizon-testnet.stellar.org/transactions/abc123"
        );
    }

    #[test]
    fn url_fields_have_no_trailing_slash_and_exact_format() {
        // Verify both link fields are normalised even when base URLs have trailing slashes.
        fn run_with_bases(horizon_base: &str, explorer_base: &str) -> AlertPayload {
            let tx = EnrichedTransaction {
                hash: "deadbeef".into(),
                timestamp: "2024-01-15T12:00:00Z".parse().unwrap(),
                successful: true,
                paging_token: "1".into(),
                function_names: vec![],
                amount_stroops: None,
                payments: Vec::new(),
                fee_charged_stroops: None,
                operation_count: None,
                memo_type: None,
                memo: None,
                result_code: None,
                source_account: None,
                signer_count: None,
                contract_idle_secs: None,
            };
            let mut payloads = evaluate(
                "L", "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
                "testnet", horizon_base, explorer_base,
                &[AlertRule::AnyTransaction], None, &tx,
            );
            payloads.remove(0)
        }

        // Without trailing slash — baseline
        let p = run_with_bases(
            "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
        );
        assert_eq!(p.horizon_link,  "https://horizon-testnet.stellar.org/transactions/deadbeef");
        assert_eq!(p.explorer_link, "https://stellar.expert/explorer/testnet/tx/deadbeef");

        // With trailing slash — must produce identical output
        let p2 = run_with_bases(
            "https://horizon-testnet.stellar.org/",
            "https://stellar.expert/explorer/testnet/",
        );
        assert_eq!(p.horizon_link,  p2.horizon_link);
        assert_eq!(p.explorer_link, p2.explorer_link);
    }

    #[test]
    fn alert_payload_new_normalises_trailing_slashes() {
        let tx = make_tx(true, &[], None);
        let ctx = PayloadContext {
            label: "TestContract",
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            network: "testnet",
            horizon_base: "https://horizon-testnet.stellar.org/",
            explorer_base: "https://stellar.expert/explorer/testnet/",
            tags: None,
        };
        let p = AlertPayload::new(&ctx, &tx, &AlertRule::AnyTransaction);
        assert_eq!(p.horizon_link, format!("https://horizon-testnet.stellar.org/transactions/{}", tx.hash));
        assert_eq!(p.explorer_link, format!("https://stellar.expert/explorer/testnet/tx/{}", tx.hash));
    }

    #[test]
    fn large_transfer_stroops_fires_at_exact_threshold() {
        let tx = make_tx(true, &[], Some(5_000_000));
        let payloads = run(
            &[AlertRule::LargeTransfer { threshold_xlm: None, threshold_stroops: Some(5_000_000) }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_triggered, "LargeTransfer(>=5000000 stroops / 0.5 XLM)");
    }

    #[test]
    fn large_transfer_stroops_does_not_fire_one_stroop_below_threshold() {
        let tx = make_tx(true, &[], Some(4_999_999));
        let payloads = run(
            &[AlertRule::LargeTransfer { threshold_xlm: None, threshold_stroops: Some(5_000_000) }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn high_fee_fires_at_threshold() {
        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(10_000);
        let payloads = run(
            &[AlertRule::HighFee {
                threshold_stroops: 10_000,
                threshold_xlm:     None,
            }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert!(payloads[0].rule_triggered.contains("HighFee"));
    }

    #[test]
    fn high_fee_does_not_fire_below_threshold() {
        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(9_999);
        let payloads = run(
            &[AlertRule::HighFee {
                threshold_stroops: 10_000,
                threshold_xlm:     None,
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn high_fee_no_fee_does_not_fire() {
        let tx = make_tx(true, &[], None);
        let payloads = run(
            &[AlertRule::HighFee {
                threshold_stroops: 1,
                threshold_xlm:     None,
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    // ── Issue #556: HighFee threshold_xlm conversion at eval time ────────────

    #[test]
    fn high_fee_threshold_xlm_fires_at_converted_stroop_threshold() {
        let mut tx = make_tx(true, &[], None);
        // 1 XLM = 10_000_000 stroops — exactly at the converted threshold.
        tx.fee_charged_stroops = Some(10_000_000);
        let payloads = run(
            &[AlertRule::HighFee {
                threshold_stroops: 0,
                threshold_xlm:     Some(1),
            }],
            &tx,
        );
        assert_eq!(
            payloads.len(),
            1,
            "HighFee(threshold_xlm=1) should fire at 10_000_000 stroops"
        );
        assert!(payloads[0].rule_triggered.contains("HighFee"));
    }

    #[test]
    fn high_fee_threshold_xlm_does_not_fire_one_stroop_below() {
        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(9_999_999);
        let payloads = run(
            &[AlertRule::HighFee {
                threshold_stroops: 0,
                threshold_xlm:     Some(1),
            }],
            &tx,
        );
        assert!(
            payloads.is_empty(),
            "HighFee(threshold_xlm=1) should not fire at 9_999_999 stroops"
        );
    }

    // ── Issue #734: HighFee threshold conversion boundary suite ──────────────

    /// HighFee uses `>=` equality semantics (consistent with LargeTransfer):
    /// a fee exactly equal to the threshold fires, one stroop below is silent.
    /// Pinned for both `threshold_stroops` and `threshold_xlm` (converted) forms.
    #[test]
    fn high_fee_boundary_equality_semantics_stroops_and_xlm() {
        const STROOPS_PER_XLM: u64 = 10_000_000;

        // (rule, threshold in stroops)
        let cases = [
            (
                AlertRule::HighFee { threshold_stroops: 10_000, threshold_xlm: None },
                10_000u64,
            ),
            (
                AlertRule::HighFee { threshold_stroops: 0, threshold_xlm: Some(1) },
                STROOPS_PER_XLM,
            ),
            (
                AlertRule::HighFee { threshold_stroops: 0, threshold_xlm: Some(10_000) },
                10_000 * STROOPS_PER_XLM,
            ),
        ];

        for (rule, threshold) in cases {
            // fee == threshold → fires (>= semantics)
            let mut tx = make_tx(true, &[], None);
            tx.fee_charged_stroops = Some(threshold);
            let payloads = run(std::slice::from_ref(&rule), &tx);
            assert_eq!(
                payloads.len(),
                1,
                "HighFee should fire when fee == threshold ({} stroops)",
                threshold
            );
            assert!(payloads[0].rule_triggered.contains("HighFee"));

            // fee == threshold - 1 → silent
            let mut tx = make_tx(true, &[], None);
            tx.fee_charged_stroops = Some(threshold - 1);
            let payloads = run(std::slice::from_ref(&rule), &tx);
            assert!(
                payloads.is_empty(),
                "HighFee should be silent when fee == threshold - 1 ({} stroops)",
                threshold
            );
        }
    }

    /// `threshold_xlm` and the equivalent `threshold_stroops` must produce
    /// identical evaluation outcomes at and around the boundary.
    #[test]
    fn high_fee_xlm_and_stroops_thresholds_are_equivalent() {
        const STROOPS_PER_XLM: u64 = 10_000_000;
        let xlm_rule = AlertRule::HighFee { threshold_stroops: 0, threshold_xlm: Some(2) };
        let stroops_rule = AlertRule::HighFee {
            threshold_stroops: 2 * STROOPS_PER_XLM,
            threshold_xlm: None,
        };

        for fee in [
            2 * STROOPS_PER_XLM - 1,
            2 * STROOPS_PER_XLM,
            2 * STROOPS_PER_XLM + 1,
        ] {
            let mut tx = make_tx(true, &[], None);
            tx.fee_charged_stroops = Some(fee);
            let via_xlm = run(std::slice::from_ref(&xlm_rule), &tx).len();
            let via_stroops = run(std::slice::from_ref(&stroops_rule), &tx).len();
            assert_eq!(
                via_xlm, via_stroops,
                "xlm and stroops thresholds must agree at fee {}",
                fee
            );
        }
    }

    /// `threshold_xlm * 10^7` overflow is classified as an eval-time error:
    /// `eval_rule` returns `Err`, and `evaluate` logs and skips the rule
    /// (no payload, no panic) — mirroring the LargeTransfer overflow class.
    #[test]
    fn high_fee_threshold_xlm_overflow_is_eval_time_error_and_skipped() {
        // u64::MAX / 10^7 + 1 overflows when multiplied by 10^7.
        let overflowing_xlm = u64::MAX / 10_000_000 + 1;
        assert!(overflowing_xlm.checked_mul(10_000_000).is_none());

        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(u64::MAX);

        let rule = AlertRule::HighFee {
            threshold_stroops: 0,
            threshold_xlm: Some(overflowing_xlm),
        };

        // Direct eval_rule call surfaces the overflow as an Err.
        let mut tracker = SuccessRateTracker::new();
        let err = eval_rule(&rule, &tx, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4", &mut tracker)
            .expect_err("overflowing threshold_xlm must be an eval-time error");
        assert!(
            err.to_string().contains("overflow"),
            "error should mention overflow, got: {}",
            err
        );

        // evaluate() classifies the error as skip: no payload, no panic.
        let payloads = run(std::slice::from_ref(&rule), &tx);
        assert!(
            payloads.is_empty(),
            "overflowing HighFee threshold must be skipped, not fire"
        );
    }

    /// A `threshold_xlm` that is large but still converts without overflow
    /// evaluates normally (no spurious error).
    #[test]
    fn high_fee_threshold_xlm_at_max_convertible_value_is_not_an_error() {
        let max_xlm = u64::MAX / 10_000_000;
        let threshold = max_xlm * 10_000_000;

        let rule = AlertRule::HighFee {
            threshold_stroops: 0,
            threshold_xlm: Some(max_xlm),
        };

        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(threshold);
        assert_eq!(run(std::slice::from_ref(&rule), &tx).len(), 1);

        let mut tx = make_tx(true, &[], None);
        tx.fee_charged_stroops = Some(threshold - 1);
        assert!(run(std::slice::from_ref(&rule), &tx).is_empty());
    }

    // ── SourceAccountMatch (issue #303) ───────────────────────────────────────

    const SOURCE: &str = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const OTHER: &str = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    fn source_rule(source_account: &str) -> AlertRule {
        AlertRule::SourceAccountMatch {
            source_account: source_account.into(),
        }
    }

    #[test]
    fn source_account_match_fires_on_exact_match() {
        let mut tx = make_tx(true, &[], None);
        tx.source_account = Some(SOURCE.into());
        let payloads = run(&[source_rule(SOURCE)], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_type, "SourceAccountMatch");
        assert_eq!(
            payloads[0].rule_triggered,
            format!("SourceAccountMatch({})", SOURCE)
        );
    }

    #[test]
    fn source_account_match_does_not_fire_on_different_account() {
        let mut tx = make_tx(true, &[], None);
        tx.source_account = Some(OTHER.into());
        let payloads = run(&[source_rule(SOURCE)], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn source_account_match_does_not_fire_when_absent() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[source_rule(SOURCE)], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn source_account_match_does_not_fire_on_empty_string_source_account() {
        let mut tx = make_tx(true, &[], None);
        tx.source_account = Some(String::new());
        let payloads = run(&[source_rule(SOURCE)], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn source_account_match_does_not_fire_on_whitespace_only_source_account() {
        let mut tx = make_tx(true, &[], None);
        tx.source_account = Some("   \t\n".into());
        let payloads = run(&[source_rule(SOURCE)], &tx);
        assert!(payloads.is_empty());
    }

    #[test]
    fn from_horizon_carries_source_account() {
        let raw = HorizonTransaction {
            hash: "h2".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: Some(SOURCE.into()),
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.source_account.as_deref(), Some(SOURCE));
    }

    #[test]
    fn enriched_transaction_parses_timestamp() {
        let raw = HorizonTransaction {
            hash: "h1".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: Some("100".into()),
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: None,
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.timestamp.year(), 2024);
    }

    #[test]
    fn from_horizon_maps_memo_fields() {
        let raw = HorizonTransaction {
            hash: "h2".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "2".into(),
            fee_charged: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: Some("text".into()),
            memo: Some("order-1234".into()),
            source_account: None,
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.memo_type.as_deref(), Some("text"));
        assert_eq!(enriched.memo.as_deref(), Some("order-1234"));

        let payloads = evaluate(
            "L", "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            "testnet", "https://horizon-testnet.stellar.org",
            "https://stellar.expert/explorer/testnet",
            &[AlertRule::AnyTransaction], &enriched,
        );
        assert_eq!(payloads[0].memo_type.as_deref(), Some("text"));
        assert_eq!(payloads[0].memo.as_deref(), Some("order-1234"));
    }

    #[test]
    fn horizon_transaction_memo_fields_default_to_none_when_absent() {
        let json = r#"{"hash":"h","created_at":"2024-06-01T00:00:00Z","successful":true,"paging_token":"1"}"#;
        let tx: HorizonTransaction = serde_json::from_str(json).unwrap();
        assert!(tx.memo_type.is_none());
        assert!(tx.memo.is_none());
    }

    // ── Issue #544: ledger field accepts string or integer ───────────────────

    #[test]
    fn horizon_transaction_ledger_accepts_string_value() {
        let json = r#"{"hash":"h","created_at":"2024-06-01T00:00:00Z","successful":true,"paging_token":"1","ledger":"12345678"}"#;
        let tx: HorizonTransaction = serde_json::from_str(json).unwrap();
        assert_eq!(tx.ledger, Some(12_345_678));
    }

    #[test]
    fn horizon_transaction_ledger_accepts_integer_value() {
        let json = r#"{"hash":"h","created_at":"2024-06-01T00:00:00Z","successful":true,"paging_token":"1","ledger":12345678}"#;
        let tx: HorizonTransaction = serde_json::from_str(json).unwrap();
        assert_eq!(tx.ledger, Some(12_345_678));
    }

    #[test]
    fn horizon_transaction_ledger_is_none_when_absent() {
        let json = r#"{"hash":"h","created_at":"2024-06-01T00:00:00Z","successful":true,"paging_token":"1"}"#;
        let tx: HorizonTransaction = serde_json::from_str(json).unwrap();
        assert!(tx.ledger.is_none());
    }

    /// Issue #65: from_horizon must return Err when created_at is not a valid RFC 3339 timestamp.
    #[test]
    fn from_horizon_rejects_invalid_timestamp() {
        let raw = HorizonTransaction {
            hash:         "badhash".into(),
            created_at:   "not-a-timestamp".into(),
            successful:   true,
            paging_token: "1".into(),
            fee_charged:  None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr:   None,
            memo_type: None,
            memo: None,
            source_account: None,
        };
        let result = EnrichedTransaction::from_horizon(raw, vec![], None, None);
        assert!(result.is_err(), "expected Err for invalid timestamp");
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("cannot parse timestamp"),
            "error message should mention 'cannot parse timestamp', got: {}",
            msg
        );
    }

    // ── Issue #77: multiple invoke_host_function ops ──────────────────────────

    #[test]
    fn function_called_fires_when_matching_name_is_second_in_list() {
        // Transaction has two Soroban invocations; rule should match the second
        let tx = make_tx(true, &["deposit", "withdraw"], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "withdraw".into(),
            }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].function_names, vec!["deposit", "withdraw"]);
    }

    #[test]
    fn function_called_does_not_fire_when_no_names_match() {
        let tx = make_tx(true, &["deposit", "transfer"], None);
        let payloads = run(
            &[AlertRule::FunctionCalled {
                function_name: "withdraw".into(),
            }],
            &tx,
        );
        assert!(payloads.is_empty());
    }

    #[test]
    fn admin_function_called_fires_on_any_of_multiple_invocations() {
        // Two invocations; only the second is an admin function
        let tx = make_tx(true, &["transfer", "set_admin"], None);
        let payloads = run(
            &[AlertRule::AdminFunctionCalled {
                function_names: vec!["set_admin".into(), "upgrade".into()],
            }],
            &tx,
        );
        assert_eq!(payloads.len(), 1);
    }

    #[test]
    fn payload_function_names_contains_all_invocations() {
        let tx = make_tx(true, &["foo", "bar", "baz"], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert_eq!(payloads[0].function_names, vec!["foo", "bar", "baz"]);
        // function_name (singular) is the first for backward compat
        assert_eq!(payloads[0].function_name.as_deref(), Some("foo"));
    }

    /// Issue #265: operation_count is populated from the Horizon transaction record
    /// and propagated through EnrichedTransaction into AlertPayload.
    #[test]
    fn operation_count_is_populated_from_horizon_response() {
        let raw = HorizonTransaction {
            hash: "op_count_tx".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: Some("100".into()),
            operation_count: Some(5),
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: None,
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.operation_count, Some(5));

        let payloads = run(&[AlertRule::AnyTransaction], &enriched);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].operation_count, Some(5));
    }

    /// Issue #265: operation_count is None when Horizon omits the field.
    #[test]
    fn operation_count_is_none_when_absent_from_horizon() {
        let raw = HorizonTransaction {
            hash: "no_op_count_tx".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: None,
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.operation_count, None);

        let payloads = run(&[AlertRule::AnyTransaction], &enriched);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].operation_count, None);
    }

    #[test]
    fn alert_payload_builder_constructs_expected_payload() {
        let p = AlertPayload::builder(
            "Contract",
            "C123",
            Network::Testnet,
            "AnyTransaction",
            "AnyTransaction",
            "hash123",
        )
        .amount_xlm(100)
        .build();

        assert_eq!(p.label, "Contract");
        assert_eq!(p.amount_xlm, Some(100));
        assert_eq!(p.transaction_hash, "hash123");
    }

    #[test]
    fn alert_payload_network_keeps_lowercase_wire_format() {
        for (network, wire) in [
            (Network::Mainnet, "mainnet"),
            (Network::Testnet, "testnet"),
            (Network::Futurenet, "futurenet"),
        ] {
            let payload = AlertPayload::builder(
                "x",
                "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
                network,
                "AnyTransaction",
                "AnyTransaction",
                "abc",
            ).build();
            let json: serde_json::Value = serde_json::to_value(&payload).unwrap();
            assert_eq!(json["network"], wire);
            let round_tripped: AlertPayload = serde_json::from_value(json).unwrap();
            assert_eq!(round_tripped, payload);
        }
    }

    #[test]
    fn alert_payload_serialises_to_valid_json_with_all_fields_present() {
        let payload = AlertPayload::builder(
            "My Contract",
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
            Network::Testnet,
            "LargeTransfer",
            "LargeTransfer(>=10000XLM)",
            "abc123",
        )
        .function_name("transfer")
        .amount_xlm(15000)
        .amount_stroops(150_000_000_000)
        .fee_charged_stroops(50000)
        .operation_count(3)
        .memo("text", "order-1234")
        .timestamp(1705316096, "2024-01-15T12:00:00Z")
        .horizon_link("https://horizon-testnet.stellar.org/transactions/abc123")
        .explorer_link("https://stellar.expert/explorer/testnet/tx/abc123")
        .ledger_sequence(12345678)
        .source_account("GABC123")
        .build();

        let json = serde_json::to_value(payload).expect("serialize AlertPayload to JSON");
        let obj = json.as_object().expect("AlertPayload should serialize to a JSON object");

        assert_eq!(obj["label"].as_str(), Some("My Contract"));
        assert_eq!(obj["contract_id"].as_str(), Some("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"));
        assert_eq!(obj["contract_type"].as_str(), Some("soroban"));
        assert_eq!(obj["network"].as_str(), Some("testnet"));
        assert_eq!(obj["rule_type"].as_str(), Some("LargeTransfer"));
        assert_eq!(obj["rule_triggered"].as_str(), Some("LargeTransfer(>=10000XLM)"));
        assert_eq!(obj["transaction_hash"].as_str(), Some("abc123"));
        assert_eq!(obj["function_name"].as_str(), Some("transfer"));
        assert_eq!(obj["function_names"].as_array().map(|a| a.len()), Some(1));
        assert_eq!(obj["amount_xlm"].as_u64(), Some(15000));
        assert_eq!(obj["amount_stroops"].as_u64(), Some(150_000_000_000));
        assert_eq!(obj["fee_charged_stroops"].as_u64(), Some(50000));
        assert_eq!(obj["operation_count"].as_u64(), Some(3));
        assert_eq!(obj["timestamp"].as_i64(), Some(1705316096));
        assert_eq!(obj["timestamp_iso"].as_str(), Some("2024-01-15T12:00:00Z"));
        assert_eq!(obj["horizon_link"].as_str(), Some("https://horizon-testnet.stellar.org/transactions/abc123"));
        assert_eq!(obj["explorer_link"].as_str(), Some("https://stellar.expert/explorer/testnet/tx/abc123"));
        assert_eq!(obj["ledger_sequence"].as_u64(), Some(12345678));
        assert_eq!(obj["source_account"].as_str(), Some("GABC123"));
    }

    // ── Issue #263: source_account propagation ────────────────────────────────

    #[test]
    fn source_account_is_propagated_to_alert_payload() {
        let raw = HorizonTransaction {
            hash: "src_test".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: Some("GABC1234567890".into()),
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.source_account.as_deref(), Some("GABC1234567890"));

        let payloads = run(&[AlertRule::AnyTransaction], &EnrichedTransaction {
            source_account: Some("GABC1234567890".into()),
            ..make_tx(true, &[], None)
        });
        assert_eq!(payloads[0].source_account.as_deref(), Some("GABC1234567890"));
    }

    #[test]
    fn source_account_is_null_when_not_provided() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert!(payloads[0].source_account.is_none());
    }

    // ── Issue #264: ledger_sequence propagation ───────────────────────────────

    #[test]
    fn ledger_sequence_is_propagated_to_alert_payload() {
        let raw = HorizonTransaction {
            hash: "ledger_test".into(),
            created_at: "2024-06-01T00:00:00Z".into(),
            successful: true,
            paging_token: "1".into(),
            fee_charged: None,
            operation_count: None,
            envelope_xdr: None,
            result_xdr: None,
            memo_type: None,
            memo: None,
            source_account: None,
        };
        let enriched = EnrichedTransaction::from_horizon(raw, vec![], None, None).unwrap();
        assert_eq!(enriched.ledger_sequence, None);

        let payloads = run(&[AlertRule::AnyTransaction], &EnrichedTransaction {
            ledger_sequence: Some(99887766),
            ..make_tx(true, &[], None)
        });
        assert_eq!(payloads[0].ledger_sequence, Some(99887766));
    }

    #[test]
    fn ledger_sequence_is_null_when_not_provided() {
        let tx = make_tx(true, &[], None);
        let payloads = run(&[AlertRule::AnyTransaction], &tx);
        assert!(payloads[0].ledger_sequence.is_none());
    }

    // ── #253: extract_soroban_details unit tests ─────────────────────────────

    fn make_op(op_type: &str, function: Option<&str>, amount: Option<&str>) -> HorizonOperation {
        HorizonOperation {
            op_type: op_type.to_string(),
            function: function.map(|s| s.to_string()),
            amount: amount.map(|s| s.to_string()),
        }
    }

    #[test]
    fn extract_returns_function_name_from_invoke_host_function_op() {
        let ops = vec![make_op("invoke_host_function", Some("withdraw"), None)];
        let (names, amount) = extract_soroban_details(ops);
        assert_eq!(names, vec!["withdraw"]);
        assert!(amount.is_none());
    }

    #[test]
    fn extract_returns_multiple_function_names_from_multiple_ops() {
        let ops = vec![
            make_op("invoke_host_function", Some("deposit"), None),
            make_op("invoke_host_function", Some("withdraw"), None),
        ];
        let (names, amount) = extract_soroban_details(ops);
        assert_eq!(names, vec!["deposit", "withdraw"]);
        assert!(amount.is_none());
    }

    #[test]
    fn extract_ignores_invoke_host_function_op_with_no_function_field() {
        let ops = vec![make_op("invoke_host_function", None, None)];
        let (names, amount) = extract_soroban_details(ops);
        assert!(names.is_empty());
        assert!(amount.is_none());
    }

    #[test]
    fn extract_returns_payment_amount_in_stroops() {
        // 1000.0000000 XLM = 10_000_000_000 stroops
        let ops = vec![make_op("payment", None, Some("1000.0000000"))];
        let (names, amount) = extract_soroban_details(ops);
        assert!(names.is_empty());
        assert_eq!(amount, Some(10_000_000_000));
    }

    #[test]
    fn extract_sums_multiple_payment_ops() {
        let ops = vec![
            make_op("payment", None, Some("500.0000000")),
            make_op("payment", None, Some("500.0000000")),
        ];
        let (_, amount) = extract_soroban_details(ops);
        assert_eq!(amount, Some(10_000_000_000));
    }

    #[test]
    fn extract_returns_none_amount_when_no_payment_ops() {
        let ops = vec![make_op("invoke_host_function", Some("transfer"), None)];
        let (_, amount) = extract_soroban_details(ops);
        assert!(amount.is_none());
    }

    #[test]
    fn extract_handles_empty_ops_list() {
        let (names, amount) = extract_soroban_details(vec![]);
        assert!(names.is_empty());
        assert!(amount.is_none());
    }

    #[test]
    fn extract_ignores_unknown_op_types() {
        let ops = vec![make_op("create_account", None, None)];
        let (names, amount) = extract_soroban_details(ops);
        assert!(names.is_empty());
        assert!(amount.is_none());
    }

    #[test]
    fn extract_combines_function_names_and_payment_in_same_tx() {
        let ops = vec![
            make_op("invoke_host_function", Some("transfer"), None),
            make_op("payment", None, Some("200.0000000")),
        ];
        let (names, amount) = extract_soroban_details(ops);
        assert_eq!(names, vec!["transfer"]);
        assert_eq!(amount, Some(2_000_000_000));
    }

    /// Regression test: an amount with 7 fractional digits near u64 magnitude must
    /// convert to stroops exactly. Under the old `f64` implementation
    /// (`parse::<f64>() * 10_000_000.0 as u64`) this value rounds to the wrong stroop
    /// count, so this test fails without exact fixed-point parsing.
    #[test]
    fn extract_payment_amount_is_exact_to_the_stroop() {
        // 184467440737.0955161 XLM = 1_844_674_407_370_955_161 stroops.
        let ops = vec![make_op("payment", None, Some("184467440737.0955161"))];
        let (_, amount) = extract_soroban_details(ops);
        assert_eq!(amount, Some(1_844_674_407_370_955_161));
    }

    #[test]
    fn extract_payment_amount_with_fewer_fractional_digits_is_padded() {
        let ops = vec![make_op("payment", None, Some("1.5"))];
        let (_, amount) = extract_soroban_details(ops);
        assert_eq!(amount, Some(15_000_000));
    }

    #[test]
    fn extract_payment_amount_without_fractional_part() {
        let ops = vec![make_op("payment", None, Some("42"))];
        let (_, amount) = extract_soroban_details(ops);
        assert_eq!(amount, Some(420_000_000));
    }

    #[test]
    fn extract_ignores_malformed_payment_amount() {
        let ops = vec![make_op("payment", None, Some("not-a-number"))];
        let (_, amount) = extract_soroban_details(ops);
        assert!(amount.is_none());
    }

    // ── Issue #650: FirstActivityAfterIdle ───────────────────────────────────

    #[test]
    fn first_activity_after_idle_fires_when_threshold_met() {
        let rule = AlertRule::FirstActivityAfterIdle { idle_hours: 24 };
        let tx = EnrichedTransaction {
            contract_idle_secs: Some(24 * 3600),
            ..make_tx(true, &[], None)
        };
        let payloads = run(&[rule], &tx);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].rule_type, "FirstActivityAfterIdle");
        assert_eq!(payloads[0].idle_secs, Some(24 * 3600));
    }

    #[test]
    fn first_activity_after_idle_does_not_fire_below_threshold() {
        let rule = AlertRule::FirstActivityAfterIdle { idle_hours: 24 };
        let tx = EnrichedTransaction {
            contract_idle_secs: Some(24 * 3600 - 1),
            ..make_tx(true, &[], None)
        };
        assert!(run(&[rule], &tx).is_empty());
    }

    #[test]
    fn first_activity_after_idle_does_not_fire_without_history() {
        // First poll after startup: no prior last-seen timestamp → non-firing.
        let rule = AlertRule::FirstActivityAfterIdle { idle_hours: 1 };
        let tx = make_tx(true, &[], None);
        assert!(tx.contract_idle_secs.is_none());
        assert!(run(&[rule], &tx).is_empty());
    }

    #[test]
    fn first_activity_after_idle_rejects_zero_idle_hours() {
        let rule = AlertRule::FirstActivityAfterIdle { idle_hours: 0 };
        let tx = EnrichedTransaction {
            contract_idle_secs: Some(10 * 3600),
            ..make_tx(true, &[], None)
        };
        let mut tracker = SuccessRateTracker::new();
        let err = eval_rule(
            &rule,
            &tx,
            "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            &mut tracker,
        )
        .expect_err("idle_hours = 0 must be rejected");
        assert!(err.to_string().contains("idle_hours >= 1"));
        assert!(run(&[rule], &tx).is_empty());
    }
}

#[cfg(test)]
mod extract_soroban_details_proptests {
    use super::*;
    use proptest::prelude::*;

    fn arb_op() -> impl Strategy<Value = HorizonOperation> {
        (
            prop_oneof![
                Just("invoke_host_function".to_string()),
                Just("payment".to_string()),
                Just("create_account".to_string()),
            ],
            proptest::option::of("[a-z_]{1,12}"),
            proptest::option::of("[0-9]{1,6}\\.[0-9]{7}"),
        )
            .prop_map(|(op_type, function, amount)| HorizonOperation { op_type, function, amount })
    }

    proptest! {
        /// function_names has one entry per invoke_host_function op with a `function` field.
        #[test]
        fn function_names_len_matches_invoke_ops(ops in proptest::collection::vec(arb_op(), 0..20)) {
            let expected = ops
                .iter()
                .filter(|o| o.op_type == "invoke_host_function" && o.function.is_some())
                .count();
            let (names, _) = extract_soroban_details(ops);
            prop_assert_eq!(names.len(), expected);
        }

        /// amount is None when the operation list contains no payment ops.
        #[test]
        fn amount_none_without_payment_ops(ops in proptest::collection::vec(arb_op(), 0..20)) {
            let ops: Vec<_> = ops.into_iter().filter(|o| o.op_type != "payment").collect();
            let (_, amount) = extract_soroban_details(ops);
            prop_assert!(amount.is_none());
        }
    }
}

/// Issue #647: property tests for the hand-rolled XDR decoders.
///
/// Both decoders are fed untrusted base64 from Horizon, so the invariants are:
/// never panic, malformed/truncated input degrades to `None`, and any `Some`
/// output is within the documented range.
#[cfg(test)]
mod xdr_decoder_proptests {
    use super::*;
    use base64::Engine;
    use proptest::prelude::*;

    /// Arbitrary base64-ish text: valid base64 of arbitrary bytes, or raw noise.
    fn arb_base64ish() -> impl Strategy<Value = String> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..64)
                .prop_map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes)),
            "[A-Za-z0-9+/=]{0,80}",
            ".{0,80}",
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(10_000))]

        /// `transaction_result_code` never panics and only returns `Some` for
        /// inputs that decode to at least 12 bytes.
        #[test]
        fn result_code_never_panics_and_respects_length_bound(input in arb_base64ish()) {
            let decoded_len = base64::engine::general_purpose::STANDARD
                .decode(input.trim())
                .map(|b| b.len())
                .unwrap_or(0);
            let result = transaction_result_code(&input);
            if decoded_len < 12 {
                prop_assert_eq!(result, None);
            } else {
                prop_assert!(result.is_some());
            }
        }

        /// `transaction_result_code` on arbitrary raw bytes encoded as base64
        /// returns exactly the big-endian i32 at bytes 8..12 when long enough.
        #[test]
        fn result_code_matches_bytes_8_to_12(bytes in proptest::collection::vec(any::<u8>(), 0..32)) {
            let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
            let result = transaction_result_code(&encoded);
            if bytes.len() >= 12 {
                let expected = i32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
                prop_assert_eq!(result, Some(expected));
            } else {
                prop_assert_eq!(result, None);
            }
        }

        /// `transaction_signer_count` never panics on arbitrary base64-ish input
        /// and any `Some` count is a valid u32 (trivially true by type, but the
        /// call must not panic and must not return a count for garbage).
        #[test]
        fn signer_count_never_panics(input in arb_base64ish()) {
            let result = transaction_signer_count(&input);
            if let Some(count) = result {
                // A valid envelope has at most a bounded number of signatures;
                // the decoder must never report an absurd count for garbage.
                prop_assert!(count < 1_000_000);
            }
        }

        /// Arbitrary raw bytes encoded as base64 must not panic the signer decoder.
        #[test]
        fn signer_count_never_panics_on_raw_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..128)) {
            let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
            let _ = transaction_signer_count(&encoded);
        }
    }
}
