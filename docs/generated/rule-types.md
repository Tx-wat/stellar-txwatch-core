| Rule type | Parameters |
|---|---|
| `AnyTransaction` | (none) |
| `TransactionFailed` | (none) |
| `InsufficientFunds` | (none) |
| `SorobanInvocation` | (none) |
| `LargeTransfer` | `threshold_xlm` (required), `threshold_stroops` (optional) |
| `FunctionCalled` | `function_name` (required) |
| `FunctionCallCount` | `function_name` (required), `min_count` (required) |
| `AdminFunctionCalled` | `function_names` (required) |
| `HighFee` | `threshold_stroops` (required), `threshold_xlm` (optional) |
| `SourceAccountMatch` | `source_account` (required) |
| `MultiSigThreshold` | `min_signers` (required) |
| `TimeWindow` | `hours_utc` (required), `weekdays` (optional), `wrap_rule` (optional) |
| `LedgerSequenceRange` | `from` (required), `to` (required) |
