# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Optional loopback HTTP checks for metrics and SSE endpoints in `txwatch healthcheck` (#697)
- DNS-pinned webhook clients and strict control-character validation for custom headers (#700)
- Source excerpts and caret locations for span-bearing TOML configuration errors (#701)
- JSON Schema export with `txwatch schema` and a CI check for configuration schema drift (#522)
- Typed Horizon URL builder: every transactions/operations request — first page and continuation alike — flows through one canonical builder with an identical, canonically ordered parameter set (#704)
- `result_code` in every alert payload: the decoded Horizon transaction result code, nullable, enabling failure-taxonomy routing without re-fetching Horizon (#703)
- Optional `include_xdr_refs` knob (per contract or global) appending raw `envelope_xdr_ref` / `result_xdr_ref` payload fields for forensic receivers, with a documented payload-size caution (#703)
- `txwatch config export` subcommand: serialises the post-validation, post-env-resolution config to TOML or JSON with all secrets replaced by env-var placeholders; supports `--output FILE` and `--json` (#699)
- Cross-repo contract fixtures: committed `tests/contracts/payload-v1.json` and `tests/contracts/rules-v1.toml`, CI determinism enforcement via the `contract-fixtures` job, and documented cross-repo consumption path for `stellar-txwatch-web` (#702)
- CLI docs pipeline rebuilt on real commands: `list-rules --output markdown`, `docs-snippets --section payload-fields|config-defaults`, with committed `docs/generated/` snippets and a drift-checked `make docs-check`; the rule catalogue now lists the thirteen real AlertRule variants (#702/#703 follow-ups)
- Four additional alert rule types: `InsufficientFunds`, `SorobanInvocation`, `SourceAccountMatch`, `TimeWindow`
- mTLS support for webhook delivery, including pinned-certificate verification
- SSRF guard for webhook URLs, rejecting requests to private/internal addresses
- Webhook idempotency keys to enable deduplication of alert deliveries
- Per-contract tags for organizing and filtering monitored contracts
- Cursor persistence across restarts to resume polling without gaps or duplicates
- Prometheus metrics endpoint for monitoring polling, alerting, and webhook delivery
- Graceful shutdown handling for in-flight polls and webhook deliveries
- Configurable webhook request timeout
- Escalation on cursor-save failures to surface persistence errors

### Changed

- Extracted poll-cycle task dispatch and cursor/state merging behind testable helpers (#698)
- Webhook delivery now applies the SSRF guard and mTLS/pinned-cert settings to all outbound requests
- Cursor state is persisted so polling resumes from the last processed ledger on restart

### Fixed

- Cursor-save failures are now escalated rather than silently ignored, preventing unnoticed polling gaps
- Observed Horizon request rates are tracked and warned on, with fan-out-adjusted startup estimates and per-interval summary counts (#705)
- TimeWindow rules evaluate against the transaction timestamp instead of the wall clock (#706)
- Missing environment variables for webhook headers now produce an error that names the variable (#708)

## [0.1.0] - 2025-01-01

### Added

- Real-time Soroban smart contract monitoring and webhook alert engine
- Six alert rule types: `AnyTransaction`, `TransactionFailed`, `LargeTransfer`, `FunctionCalled`, `AdminFunctionCalled`, `HighFee`
- Horizon REST API integration with cursor-based pagination for efficient polling
- TOML-based configuration with contract, rule, and webhook setup
- Support for multiple Stellar networks: mainnet, testnet, futurenet
- Webhook notification delivery with exponential backoff retry logic (up to 3 attempts)
- Webhook secret signing via `X-TxWatch-Secret` header
- Structured JSON alert payloads with transaction details and Horizon links
- Transaction enrichment with operation-level details (function names, transfer amounts)
- Fee extraction and analysis for cost monitoring
- Configurable polling intervals
- CLI commands: `watch`, `validate`, `test-webhook`
- Comprehensive configuration reference and alert rules documentation
- Integration test suite using wiremock for HTTP mocking

---

[Keep a Changelog]: https://keepachangelog.com/en/1.0.0/
