| Field | Type | Always present | Notes |
|---|---|---|---|
| `label` | `string` | yes | Contract label from config. |
| `contract_id` | `string` | yes | Watched contract address. |
| `contract_type` | `string` | yes | `soroban` or `classic`. |
| `network` | `string` | yes | `mainnet` / `testnet` / `futurenet`. |
| `network_passphrase` | `string` | yes | Canonical Stellar network passphrase. |
| `rule_type` | `string` | yes | Stable machine-readable rule name. |
| `rule_triggered` | `string` | yes | Human-readable rule description. |
| `transaction_hash` | `string` | yes | Horizon transaction hash. |
| `function_name` | `string?` | yes | First invoked function, when any. |
| `function_names` | `string[]` | yes | All invoked functions. |
| `amount_xlm` | `integer?` | yes | Transferred amount in whole XLM. |
| `amount_stroops` | `integer?` | yes | Transferred amount in stroops. |
| `fee_charged_stroops` | `integer?` | yes | Fee charged, in stroops. |
| `operation_count` | `integer?` | yes | Operations in the transaction. |
| `memo_type` | `string?` | yes | Memo type, when present. |
| `memo` | `string?` | yes | Memo value, when present. |
| `timestamp` | `integer` | yes | Creation time, unix seconds. |
| `timestamp_iso` | `string` | yes | Creation time, RFC 3339. |
| `horizon_link` | `string` | yes | Canonical Horizon transaction URL. |
| `explorer_link` | `string` | yes | Stellar Expert transaction URL. |
| `ledger_sequence` | `integer?` | yes | Ledger sequence, when known. |
| `source_account` | `string?` | yes | Transaction source account. |
| `result_code` | `integer?` | yes | #703: decoded Horizon result code (nullable). |
| `envelope_xdr_ref` | `string` | optional | #703: raw envelope XDR; only with `include_xdr_refs`. |
| `result_xdr_ref` | `string` | optional | #703: raw result XDR; only with `include_xdr_refs`. |
| `tags` | `object?` | optional | Contract tags, when configured. |
