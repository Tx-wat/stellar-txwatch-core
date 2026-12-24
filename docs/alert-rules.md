# Alert Rules Reference

Rules are evaluated per-transaction for each watched contract.
Multiple rules can match the same transaction — each fires an independent webhook call.
A rule evaluation error is logged as a warning and skipped; it never stops the engine.

## Rule types

### `AnyTransaction`
Matches every transaction that appears in the contract's Horizon history.

**Use case:** full audit trail, low-volume contracts.

```toml
[[contracts.rules]]
type = "AnyTransaction"
```

### `TransactionFailed`
Matches transactions where `successful = false`.

**Use case:** detect reverted Soroban invocations or fee-bump failures.

```toml
[[contracts.rules]]
type = "TransactionFailed"
```

### `SorobanInvocation`
Matches any transaction that invokes at least one Soroban host function
(`invoke_host_function`), whichever function is called. Native-only transactions such as
payments or offers do not match.

**Use case:** monitor all smart-contract activity on a contract without listing function names.
Use `FunctionCalled` or `AdminFunctionCalled` when you only care about specific functions.

```toml
[[contracts.rules]]
type = "SorobanInvocation"
```

### `InsufficientFunds`
Matches transactions that failed because the source account could not cover the fee
(Horizon result code `txINSUFFICIENT_BALANCE`, decoded from `result_xdr`). Other failures
such as `txBAD_SEQ` or `txFAILED` do not match, and successful transactions never match.

**Use case:** catch fee-account top-up problems before they cause a run of failed transactions.

```toml
[[contracts.rules]]
type = "InsufficientFunds"
```

### `LargeTransfer`

| Field               | Type | Required | Description                                              |
|---------------------|------|----------|----------------------------------------------------------|
| `threshold_xlm`     | u64  | one of   | Minimum transfer amount in whole XLM (> 0)               |
| `threshold_stroops` | u64  | one of   | Minimum transfer amount in stroops, 1 XLM = 10,000,000 (> 0) |

Exactly one of `threshold_xlm` or `threshold_stroops` must be set. Use `threshold_stroops`
for sub-XLM precision (e.g. `5000000` = 0.5 XLM). Existing `threshold_xlm` configs are unchanged.

Matches when the payment amount (extracted from Horizon operations) is **≥ the threshold**
(equality fires: a transfer of exactly the threshold amount matches). The `amount_xlm` field
in the webhook payload contains the actual transferred amount.

**Note:** Amount is extracted from `payment` operation records. Soroban token transfers
that do not produce a native `payment` operation will not populate `amount_xlm`.

```toml
[[contracts.rules]]
type          = "LargeTransfer"
threshold_xlm = 10000
```

```toml
[[contracts.rules]]
type              = "LargeTransfer"
threshold_stroops = 5000000   # 0.5 XLM
```

### `FunctionCalled`

| Field           | Type   | Required | Description                          |
|-----------------|--------|----------|--------------------------------------|
| `function_name` | string | yes      | Exact function name (case-sensitive) |

Matches when the Soroban `invoke_host_function` operation calls exactly `function_name`.

> **Case sensitivity:** `FunctionCalled` is **case-sensitive**: `function_name = "Withdraw"` never matches a transaction that calls `withdraw`. This is intentional, because Soroban function names are case-sensitive symbols and `Withdraw` and `withdraw` are different functions. `AdminFunctionCalled` is the exception: it is case-insensitive (names are lower-cased in validation and compared in lower case at runtime).

> **Note:** This case-sensitivity asymmetry with `AdminFunctionCalled` is a deliberate design decision, not an oversight. `FunctionCalled` matches the exact symbol as written in the config, while `AdminFunctionCalled` normalises names to lowercase at validation time (in `AlertRule::validate()`). Do not assume a differently-cased `function_name` will match — it silently never fires.
======

```toml
[[contracts.rules]]
type          = "FunctionCalled"
function_name = "withdraw"
```

### `AdminFunctionCalled`

| Field            | Type     | Required | Description                              |
|------------------|----------|----------|------------------------------------------|
| `function_names` | [string] | yes      | Non-empty list of function names to watch (case-insensitive) |

Matches when the invoked function is any entry in `function_names`.
Unlike `FunctionCalled`, this match is **case-insensitive**: every entry is lower-cased
at validation time (in `AlertRule::validate()`) and compared in lower case at runtime, so
`"Set_Admin"`, `"set_admin"` and `"SET_ADMIN"` all match the same function.
Equivalent to multiple `FunctionCalled` rules but produces a single
`AdminFunctionCalled([...])` label in the alert.

> **Note:** This case-insensitivity is a deliberate design decision and is the documented
> exception to `FunctionCalled`'s case-sensitive matching. The asymmetry is intentional.

```toml
[[contracts.rules]]
type           = "AdminFunctionCalled"
function_names = ["set_admin", "upgrade", "initialize"]
```

### `SourceAccountMatch`

| Field            | Type   | Required | Description                                              |
|------------------|--------|----------|----------------------------------------------------------|
| `source_account` | string | yes      | Stellar account ID (`G...`, 56 characters) to match      |

Matches when the transaction's source account equals `source_account`. The value is
validated as a Stellar account ID (`G...`, 56 characters) at config load time.

**Use case:** watch activity from a specific account, e.g. a treasury or admin key.

```toml
[[contracts.rules]]
type           = "SourceAccountMatch"
source_account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
```

### `MultiSigThreshold`

| Field         | Type | Required | Description |
|---------------|------|----------|-------------|
| `min_signers` | u32  | yes      | Alert when the envelope contains more than this many attached signature entries (> 0) |

Matches when the transaction envelope contains more than `min_signers` decorated signature
entries. These are signatures attached to the submitted envelope, not a count of all signers
configured on the Stellar account. For fee-bump transactions, signatures on both the outer
fee-bump envelope and inner transaction envelope are counted. Transactions with missing or
invalid `envelope_xdr` do not match.

```toml
[[contracts.rules]]
type        = "MultiSigThreshold"
min_signers = 2
```

### `HighFee`

| Field                | Type | Required | Description                                                   |
|----------------------|------|----------|---------------------------------------------------------------|
| `threshold_stroops`  | u64  | one of   | Fee threshold in stroops (> 0)                                |
| `threshold_xlm`      | u64  | one of   | Fee threshold in whole XLM (> 0); converted to stroops at validation time |

Exactly one of `threshold_stroops` or `threshold_xlm` must be set. Setting both is a config error.

Matches when the transaction's total fee is **≥ the threshold** (equality fires: a fee of
exactly the threshold amount matches, consistent with `LargeTransfer`). The
`fee_charged_stroops` field in the webhook payload contains the actual fee paid in stroops.

**Note:** Stroops are the smallest unit of XLM (1 XLM = 10,000,000 stroops).
`threshold_xlm = 1` is equivalent to `threshold_stroops = 10000000`; the two forms are
interchangeable and produce identical matching behaviour.

**Overflow:** `threshold_xlm` is converted to stroops at validation time by multiplying by
10,000,000. A value whose product would exceed `u64::MAX` is rejected at config-validation
time with a clear error (it is never silently truncated or wrapped), mirroring the
`LargeTransfer` overflow handling.

```toml
[[contracts.rules]]
type               = "HighFee"
threshold_stroops  = 100000
```

```toml
[[contracts.rules]]
type           = "HighFee"
threshold_xlm  = 1
```

### `SuccessRateThreshold`

| Field              | Type | Required | Description                                                              |
|--------------------|------|----------|--------------------------------------------------------------------------|
| `window_txs`       | u32  | yes      | Number of most recent transactions per contract to consider (> 0)        |
| `min_success_ratio`| f64  | yes      | Minimum acceptable success ratio, strictly greater than 0 and at most 1  |

Validation bounds: `window_txs` must be greater than `0`, and `min_success_ratio` must
satisfy `0 < min_success_ratio <= 1` (e.g. `0.95` = 95%). Values outside these bounds are
rejected at config-validation time.

Matches when the success rate over the contract's rolling window of the last `window_txs`
transactions falls below `min_success_ratio`. The window is tracked per contract by the
engine's `SuccessRateTracker` and updated on every observed transaction (successful or
failed); the rule does not fire until the window is full, so a single early failure cannot
trigger an alert. The tracker state is per contract and is forgotten when a contract is
removed from the watch list.

**Use case:** alert when a contract starts failing a meaningful share of its transactions,
e.g. a Soroban contract whose invocations begin reverting.

```toml
[[contracts.rules]]
type              = "SuccessRateThreshold"
min_success_ratio = 0.95
window_txs        = 100
```

### `FirstActivityAfterIdle`

| Field        | Type | Required | Description                                              |
|--------------|------|----------|----------------------------------------------------------|
| `idle_hours` | u64  | yes      | Minimum idle duration in hours before activity fires (≥ 1) |

Matches when a contract has had no observed transactions for at least `idle_hours` hours
and a new transaction then arrives. The `idle_secs` field in the webhook payload contains
the measured idle duration in seconds for context.

**Use case:** watch escrow/vault contracts where silence is normal and the first activity
after a long pause is the interesting event.

**Startup behaviour:** idle duration is derived from poller state, so a contract with no
prior observed transaction (e.g. the first poll after startup) never fires — there is no
history to measure an idle period against. Only transactions observed after a previously
seen transaction can trigger this rule.

```toml
[[contracts.rules]]
type       = "FirstActivityAfterIdle"
idle_hours = 24
```

### `LedgerSequenceRange`

| Field  | Type | Required | Description                                              |
|--------|------|----------|----------------------------------------------------------|
| `from` | u32  | yes      | Inclusive lower bound of the ledger sequence range       |
| `to`   | u32  | yes      | Inclusive upper bound of the ledger sequence range       |

Matches when the transaction's `ledger_sequence` falls within the inclusive range
`from <= ledger_sequence <= to`. Both bounds are inclusive, so a transaction in ledger
`from` or ledger `to` matches.

**Validation:** `from` must be less than or equal to `to` (`from <= to`). A config where
`from > to` is rejected at config-validation time with a clear error rather than silently
never matching.

**Null-ledger behaviour:** if Horizon omits `ledger_sequence` for a transaction (the field
is absent or `null`), the rule **does not fire**. There is no fallback to the poller's
current ledger or to any other field.

**Use case:** monitor a planned protocol-upgrade ledger window — for example, alert on every
transaction touching a contract while a network upgrade is being rolled out across a known
range of ledgers.

```toml
[[contracts.rules]]
type = "LedgerSequenceRange"
from = 50000000
to   = 50001000
```

Worked example — watch a contract during a planned protocol-upgrade window and page on any
activity in that ledger range:

```toml
[[contracts]]
id    = "my-contract"
label = "my-contract"

[[contracts.rules]]
type = "LedgerSequenceRange"
from = 50000000   # first ledger of the upgrade window
to   = 50001000   # last ledger of the upgrade window
```

### `FunctionCallCount`

| Field           | Type   | Required | Description                                              |
|-----------------|--------|----------|----------------------------------------------------------|
| `function_name` | string | yes      | Exact function name (case-sensitive) to count            |
| `min_count`     | u32    | yes      | Minimum number of invocations in one transaction (≥ 1)   |

Matches when a single transaction invokes `function_name` at least `min_count` times.
Counting is **per transaction**, not per poll cycle: a transaction that calls the function
three times counts as three, and separate transactions are never summed together.

**Validation:** `min_count` must be ≥ 1. A value of `0` is rejected at config-validation
time.

**Batched webhook payloads:** when a transaction matches, the alert is produced once for
that transaction (not once per invocation), and the payload's `function_name` is the
matched function. If several rules match the same transaction, each fires an independent
webhook call as usual.

**Use case:** detect multi-op batching or loops in contract entry points — e.g. flag a
transaction that calls `mint` three or more times. This is distinct from `FunctionCalled`,
which fires on any single invocation, and from repeating a `FunctionCalled` rule, which
still produces one alert per matching transaction rather than counting invocations.

```toml
[[contracts.rules]]
type          = "FunctionCallCount"
function_name = "mint"
min_count     = 3
```

### `TimeWindow`
Restricts alert firing to specific UTC hours and weekdays to prevent alert fatigue outside business hours. Can optionally wrap another rule via `wrap_rule`.

`wrap_rule` accepts only the following rule type names:

- `TransactionFailed`
- `InsufficientFunds`
- `SorobanInvocation`
- `LargeTransfer`
- `AnyTransaction`

Any other value (including `FunctionCalled`, `AdminFunctionCalled`, `HighFee`, `SourceAccountMatch`, and `TimeWindow` itself) is rejected at config-validation time with a clear error, rather than silently matching every transaction inside the window. Note that `wrap_rule` carries only a bare rule type name, so parameterised rules such as `FunctionCalled` cannot be expressed; use the corresponding supported rule or combine separate rules instead.

```toml
[[contracts.rules]]
type       = "TimeWindow"
hours_utc  = "09:00-17:00"
weekdays   = ["Mon", "Tue", "Wed", "Thu", "Fri"]
wrap_rule  = "LargeTransfer"
```

#### Examples

Business-hours alerting (09:00-17:00 UTC, every day, any transaction):

```toml
[[contracts.rules]]
type      = "TimeWindow"
hours_utc = "09:00-17:00"
weekdays  = []
```

Weekdays only: alert on failed transactions Monday to Friday and stay quiet on weekends.

```toml
[[contracts.rules]]
type      = "TimeWindow"
hours_utc = "00:00-23:59"
weekdays  = ["Mon", "Tue", "Wed", "Thu", "Fri"]
wrap_rule = "TransactionFailed"
```

Wrapping another rule: only large transfers during a weekend overnight window.

```toml
[[contracts.rules]]
type      = "TimeWindow"
hours_utc = "22:00-06:00"
weekdays  = ["Sat", "Sun"]
wrap_rule = "LargeTransfer"
```

## Evaluation order

Rules are evaluated in the order they appear in the config file.
All matching rules fire; there is no short-circuit.

## Webhook payload fields

| Field                 | Type        | Always present | Description                              |
|-----------------------|-------------|----------------|------------------------------------------|
| `label`               | string      | yes            | Contract label from config               |
| `contract_id`         | string      | yes            | Stellar C-address                        |
| `network`             | string      | yes            | `mainnet` / `testnet` / `futurenet`      |
| `rule_type`           | string      | yes            | Stable machine-readable rule variant (see [Stable rule_type values](#stable-rule_type-values)) |
| `rule_triggered`      | string      | yes            | Human-readable rule description          |
| `transaction_hash`    | string      | yes            | Stellar transaction hash                 |
| `function_name`       | string/null | no             | First invoked Soroban function name if available; `null` indicates a non-Soroban transaction |
| `function_names`      | [string]    | yes            | All invoked Soroban function names in the transaction (may contain multiple entries) |
| `amount_xlm`          | u64/null    | no             | Transfer amount in XLM if available      |
| `amount_stroops`      | u64/null    | no             | Transfer amount in stroops if available  |
| `operation_count`     | u32/null    | no             | Total number of operations in the transaction |
| `memo_type`           | string/null | no             | Transaction memo type: `"text"`, `"hash"`, `"id"`, `"return"`, or `"none"` |
| `memo`                | string/null | no             | Transaction memo value                   |
| `ledger_sequence`     | u32/null    | no             | Ledger sequence the transaction was included in |
| `source_account`      | string/null | no             | The `G...` account that signed/submitted the transaction |
| `tags`                | object/null | no             | Per-contract tags from config (string→string map) for routing/filtering; omitted entirely when unset |
| `suppressed_since_last` | object/null | no | Counts of alerts suppressed (per-cycle cap or rule cooldown) per rule type since the previous delivered payload for the contract; attached only to the first payload delivered after a suppression gap and omitted at all other times |
| `fee_charged_stroops` | u64/null    | no             | Fee charged for the transaction in stroops |
| `timestamp`           | i64         | yes            | Unix timestamp (seconds) of transaction  |
| `timestamp_iso`       | string      | yes            | ISO 8601 timestamp of the transaction    |
| `horizon_link`        | string      | yes            | Direct link to transaction on Horizon    |
| `explorer_link`       | string      | yes            | Stellar Expert explorer link for the transaction |

> `horizon_link` and `explorer_link` are always present in every alert payload, even when `function_name` is `null` for a non-Soroban transaction.

### `network_passphrase`

`network_passphrase` carries the canonical Stellar chain identity string for the network the
alert was produced on, sourced from the same `Network` mapping used for config validation.
Receivers can use it to bind a payload to a chain identity (e.g. when re-deriving links or
verifying transaction signatures) without maintaining their own network-name mapping.

| `network`   | `network_passphrase` |
|-------------|----------------------|
| `mainnet`   | `Public Global Stellar Network ; September 2015` |
| `testnet`   | `Test SDF Network ; September 2015` |
| `futurenet` | `Test SDF Future Network ; October 2022` |

The field is a plain string and is treated as optional-safe by consumers for forward
compatibility with future networks.

> **Canonical field list:** the root [`README.md`](../README.md#webhook-payload) "Webhook payload"
> section is the single source of truth for the payload schema. The table above mirrors it; if the
> two ever disagree, trust the README.

## Rule catalogue (`txwatch list-rules`)

`txwatch list-rules` renders the authoritative catalogue of rule variants directly from the
engine's rule definitions, so this document and the dashboard builder UI can be diffed
against code rather than maintained by hand.

- `txwatch list-rules` prints a human-readable table of every rule variant.
- `txwatch list-rules --output json` prints machine-readable JSON: one entry per variant with
  its `rule_type`, parameter names, required/optional status, and validation bounds.

The docs cross-check script diffs the JSON output against the `### \`<RuleType>\`` sections
below; a variant documented here but missing from the command output (or vice versa) fails
the check.

### Catalogue entries

Each rule type documented above must appear as a `### \`<RuleType>\`` heading in
[Rule types](#rule-types), and its parameter table must list the same parameter names that
`txwatch list-rules --output json` reports for that variant.

## Stable rule_type values

The webhook payload includes two rule-related fields:

| Field | Purpose | Example |
|-------|---------|---------|
| `rule_type` | Machine-readable, stable rule variant name; use for programmatic routing | `"LargeTransfer"` |
| `rule_triggered` | Human-readable description with parameters; use for display | `"LargeTransfer(>=10000XLM)"` |

### Rule type table

<!-- BEGIN GENERATED: rule-types (do not edit by hand; run `make docs`) -->
<!-- END GENERATED: rule-types -->

> **Generated section:** the rule type table above is generated from the `list-rules`
> catalogue command by `make docs` and committed under `docs/generated/rule-types.md`. Do not
> edit it by hand — CI fails when the committed snippet differs from regenerated output.

## SSE event types (`/stream`)

The `/stream` endpoint emits [Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html).
Each event has an `event:` type and a JSON `data:` payload.

| Event type        | Description                                                        |
|-------------------|--------------------------------------------------------------------|
| `alert`           | An alert rule matched; payload is the webhook payload (see above)  |
| `delivery:success`| A webhook delivery for an alert succeeded                          |
| `delivery:failed` | A webhook delivery for an alert failed (after any retries)         |

### `alert`

Emitted when a rule matches a transaction. The `data` payload is identical to the
[webhook payload](#webhook-payload-fields) described above.

```
event: alert
data: {"label":"my-contract","contract_id":"C...","rule_type":"LargeTransfer",...}
```

When the stream is started with a signing secret, every `alert` envelope is wrapped as
`{"idempotency_key":...,"data":<payload string>,"signature":"sha256=<hmac>","signed_fields":[...]}`;
`signature` is the HMAC-SHA256 (same scheme and secret semantics as webhook signatures)
over the serialized unsigned envelope, and `signed_fields` lists the covered keys. Without
a signing secret the envelope carries only `idempotency_key` and `data`, and the payload
carries a `suppressed_since_last` object on the first delivery after suppressed alerts
(see [Webhook payload fields](#webhook-payload-fields)).

### `delivery:success` / `delivery:failed`

Emitted after the webhook delivery for an alert completes. Both events carry a
`delivery_status` field identifying the outcome, plus the alert's `transaction_hash`
and `rule_type` so consumers can correlate the delivery with the originating `alert` event.

| Field             | Type   | Description                                                    |
|-------------------|--------|----------------------------------------------------------------|
| `delivery_status` | string | `"success"` or `"failed"`                                      |
| `transaction_hash`| string | Stellar transaction hash of the alert being delivered          |
| `rule_type`       | string | Stable rule variant that produced the alert (see above)        |
| `attempts`        | u32    | Number of delivery attempts made (including retries)           |
| `error`           | string/null | Failure reason; `null` on success                         |
| `suppressed_since_last` | object/null | Counts of alerts suppressed per rule type since the previous delivered payload; present only on the first delivery event after a suppression gap |

```
event: delivery:success
data: {"delivery_status":"success","transaction_hash":"abc...","rule_type":"LargeTransfer","attempts":1,"error":null}
```

```
event: delivery:failed
data: {"delivery_status":"failed","transaction_hash":"abc...","rule_type":"LargeTransfer","attempts":3,"error":"connection refused"}
```

## Receiver acknowledgement contract (optional)

Receivers that assign their own incident or correlation ids can echo them back to the
engine so they are persisted alongside delivery results and surfaced in logs and SSE
`delivery:*` events. This contract is **opt-in**: if a receiver returns neither the header
nor the body field, delivery behaviour and all existing fields are unchanged.

### Preferred: response header

Return the receiver-assigned id in the `X-TxWatch-Receiver-Id` response header on a
successful (`2xx`) delivery response:

```
HTTP/1.1 200 OK
X-TxWatch-Receiver-Id: INC-12345
```

### Alternative: JSON ack body

If the response has a JSON content type, the id may instead be supplied as the
`receiver_id` field of a small JSON object:

```json
{"receiver_id": "INC-12345"}
```

The response body read is capped at `MAX_RESPONSE_BODY_BYTES`, so oversized bodies are
never fully buffered. When both the header and the body field are present, the header
wins.

### Limits and behaviour

- **Maximum length:** the captured id is capped at 128 characters; longer values are
  truncated (or rejected) rather than stored unbounded.
- **Absent ack:** no `receiver_id` is recorded and existing delivery results, logs and
  SSE events are untouched.
- **Surfacing:** when present, the id is attached to delivery result logs, dead-letter
  records, and SSE `delivery:success` / `delivery:failed` events.
