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

### `FunctionCallCount`

| Field           | Type   | Required | Description                                    |
|-----------------|--------|----------|------------------------------------------------|
| `function_name` | string | yes      | Exact function name (case-sensitive)          |
| `min_count`     | u32    | yes      | Minimum number of matching invocations (> 0)   |

Matches when the transaction invokes `function_name` at least `min_count` times — useful
for rules that only matter on repeated calls (retry storms, batch sweeps).

```toml
[[contracts.rules]]
type          = "FunctionCallCount"
function_name = "deposit"
min_count     = 2
```

### `LedgerSequenceRange`

| Field  | Type | Required | Description                                       |
|--------|------|----------|----------------------------------------------------|
| `from` | u32  | yes      | Inclusive lower ledger sequence bound              |
| `to`   | u32  | yes      | Inclusive upper ledger sequence bound (>= `from`)  |

Matches when the transaction's ledger sequence falls inside `[from, to]`, inclusive on
both ends. Transactions without a ledger sequence never match.

```toml
[[contracts.rules]]
type = "LedgerSequenceRange"
from = 1000
to   = 2000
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

<!-- BEGIN GENERATED: payload-fields (do not edit by hand; run `make docs`) -->
<!-- END GENERATED: payload-fields -->

> **Generated section:** the payload field table above is generated from the payload golden
> fixtures by `make docs` and committed under `docs/generated/payload-fields.md`. Do not edit
> it by hand — CI fails when the committed snippet differs from regenerated output.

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

### `result_code` and optional XDR reference fields (#703)

Every payload carries `result_code`, the decoded Horizon transaction result code, as a
nullable integer. Failing transactions report their failure code (for example `-7` for
`txINSUFFICIENT_BALANCE`, which is also the signal behind the `InsufficientFunds` rule);
successful transactions report their own code and transactions without `result_xdr`
report `null`. Receivers can use this field for failure-taxonomy routing at zero size
cost.

Setting `include_xdr_refs = true` on a contract (or globally) additionally appends
`envelope_xdr_ref` and `result_xdr_ref` carrying the raw base64 XDR Horizon supplied.
The fields appear only when the knob is enabled and Horizon actually supplied the XDR.

> **Payload size caution:** raw XDR is large. On high-frequency rules these fields
> multiply payload size and webhook delivery cost; enable them only for forensic
> receivers that need the full envelope.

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
