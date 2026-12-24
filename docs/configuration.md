# Configuration Reference

TxWatch is configured with a TOML file (see `config/example.toml` for a full
working example). This page documents the available options and how to fix the
most common configuration errors.

> Environment variables (such as `TXWATCH_CONFIG`, `RUST_LOG`, and `OTEL_*`)
> are documented separately in [environment-variables.md](environment-variables.md).

## JSON Schema

JSON Schema describes the fields and types in a configuration. Export the schema
from the installed binary:

```bash
txwatch schema > txwatch.schema.json
```

## Exporting the effective configuration (#699)

`txwatch config export` serialises the **post-validation, post-env-resolution**
configuration so support bundles are reproducible without leaking secrets:

```bash
# TOML to stdout
txwatch --config config/my-config.toml config export

# TOML to a file
txwatch --config config/my-config.toml config export --output effective-config.toml

# JSON instead of TOML
txwatch --config config/my-config.toml config export --json
```

Every resolved `webhook_secret` is replaced with `${TXWATCH_WEBHOOK_SECRET}` and
every interpolated webhook header value with `${TXWATCH_WEBHOOK_HEADER_VALUE}`;
no resolved secret material is ever written. Loading an exported file with the
original environment variables set reproduces an equivalent configuration
(secrets aside), which the config crate's export round-trip tests assert.

The command prints a JSON Schema draft-07 document to stdout. It does not read
a configuration file, resolve environment variables, or contact the network.
The `--config` flag and `TXWATCH_CONFIG` variable do not affect the output.

The repository also includes [config/schema.json](../config/schema.json). In a
TOML editor with JSON Schema support, associate this schema with your configuration
file to enable autocomplete and type checks. For example, create `.taplo.toml`
at the repository root for Taplo-based editors:

```toml
[[rule]]
include = ["config/*.toml"]

[rule.schema]
path = "./config/schema.json"
```

The schema comes from `AppConfig` and its nested Rust types. It preserves field
names, required fields, defaults, network names, and tagged alert rules.
It excludes the internal `test_horizon_base_url` field.

The schema describes the configuration structure. Runtime validation also checks
value ranges, cross-field rules, environment variables, and files on disk. Continue
to run this command before monitoring:

```bash
txwatch --config config/my-config.toml validate
```

### Webhook URL and header security

Webhook URLs are checked twice: literal localhost/private addresses are rejected
while loading the configuration, then each distinct hostname is resolved once
when the HTTP client is built. If any resolved address is loopback, private,
link-local, shared, or otherwise non-public, client creation fails unless
`allow_internal_webhook_urls = true` is set globally or on that contract.
Approved DNS results are pinned in the client, so later DNS changes cannot
redirect deliveries to a different address. The same DNS check is repeated for
configuration reload candidates; a failed check leaves the previous config in
place. Client redirects are disabled.

The internal-address option is intended for trusted, controlled networks such
as local development or private webhook receivers. It bypasses the private-IP
rejection; it does not enable redirects or relax header validation. Custom
`webhook_headers` values cannot contain control characters, including tabs,
carriage returns, or line feeds.

See [CONTRIBUTING.md](../CONTRIBUTING.md#configuration-schema) to regenerate the
committed schema after configuration changes.

### Schema determinism across feature configurations

The output of `txwatch schema` must be **byte-identical** regardless of which
Cargo features are enabled. The schema subcommand and the export example depend
on `schemars` types compiled into the config crate, so any schema-related path
must be gated identically across feature combinations. A full-feature CI build
and a minimal release binary must produce the same document.

CI enforces this in the feature-matrix job: the schema export is executed under
both feature extremes (default/all features and `--no-default-features`) and the
two outputs are compared byte-wise. Any divergence fails the job with guidance
to gate schema generation identically across features.

To reproduce the check locally:

```bash
# Full-feature schema
cargo run --features full -- schema > /tmp/schema-full.json

# Minimal-feature schema
cargo run --no-default-features -- schema > /tmp/schema-min.json

diff -u /tmp/schema-full.json /tmp/schema-min.json
```

To confirm the check catches drift, deliberately break feature gating (for
example, wrap a schema-relevant field or type in a `#[cfg(feature = "...")]`
attribute so it is only present in one configuration), rebuild both variants,
and re-run the commands above. The `diff` must report a difference; revert the
change afterwards. If the diff is empty when you expected a difference, the
feature gating is not actually affecting the exported schema and the test is
not exercising the intended path.

## Top-level options

| Key | Type | Description |
| --- | --- | --- |
| `poll_interval_seconds` | integer | How often the poller checks for new transactions. |
| `horizon_url` | string (optional) | Base URL of the Horizon server to poll. Defaults to the public Horizon endpoint for the network. Must be an `http://` or `https://` URL with a bare host (optional port) and no path, query, or fragment. See [Horizon URL overrides](#horizon-url-overrides). |
| `horizon_startup_check` | boolean (optional) | When `true`, probe Horizon connectivity once at startup. The check is warn-only: failures are logged and never abort startup (default: `false`). |
| `horizon_max_requests_per_minute` | integer (optional) | Shared client-side request budget for all Horizon requests, in requests per minute. Must be at least `60` (the minimum sane floor). When unset, no shared budget is applied. See [Horizon request budget](#horizon-request-budget). |
| `http_user_agent` | string (optional) | Custom HTTP User-Agent header for Horizon requests (default: `txwatch/<version>`). |
| `webhook_timeout_seconds` | integer (optional) | Timeout for each webhook delivery attempt, in seconds (default: `15`). Applies to all webhook deliveries, including contracts using TLS or pinned-certificate clients. |
| `max_alerts_per_cycle` | integer (optional) | Upper bound on the number of alerts dispatched per polling cycle (default: `100`). |
| `batch_alerts_per_tx` | boolean (optional) | When `true`, alerts from multiple rules firing on the same transaction are grouped and delivered as a single webhook POST containing a `rules_triggered` array instead of one POST per rule (default: `false`). |
| `include_suppressed_annotations` | boolean (optional) | Attach a `suppressed_since_last` annotation to the first alert payload delivered after alerts for the same contract were suppressed by the per-cycle cap or a rule cooldown, then reset the counts (default: `true`). |
| `allow_internal_webhook_urls` | boolean (optional) | Global opt-out of SSRF protection for webhook URLs, allowing internal/private addresses. Can be overridden per contract (default: `false`). |
| `tls` | table (optional) | TLS settings for the webhook HTTP client. See [TLS settings](#tls-settings). |
| `webhook_tls_cert_pem` | string (optional) | Path to a PEM-encoded client certificate (or CA bundle) used for webhook TLS connections. |
| `dead_letter_file` | string (optional) | Path to a JSONL dead-letter file for webhook deliveries that exhaust all retries. Disabled by default (no file is written). See [Dead-letter file](#dead-letter-file). |
| `dead_letter_max_bytes` | integer (optional) | Maximum size of the dead-letter file in bytes before it is rotated/truncated (default: `1048576`, i.e. 1 MiB). Only used when `dead_letter_file` is set. |

### Dead-letter file

When a webhook delivery exhausts all retries, the payload is otherwise only
logged and counted in `txwatch_webhook_failures_total`. Set `dead_letter_file`
to persist permanently failed deliveries to a local JSONL file so they can be
inspected and replayed later:

```toml
dead_letter_file      = "/var/lib/txwatch/dead-letter.jsonl"
dead_letter_max_bytes = 5242880  # optional, default 1 MiB
```

Behavior:

- Each permanently failed delivery appends one JSON object per line with the
  fields `payload`, `url`, `contract_id`, `first_attempt_iso`, `attempts`, and
  `last_error`.
- The file is created if it does not exist. When appending would exceed
  `dead_letter_max_bytes`, the file is rotated/truncated and the rotation is
  logged.
- The feature is **disabled by default**: when `dead_letter_file` is unset, no
  dead-letter file is written.
- Replay queued entries with `txwatch replay-dead-letter` (supports
  `--url-override` and `--dry-run`). Successfully replayed entries are removed
  from the file; entries whose replay fails are kept.

### Horizon request budget

Per-contract polling is capped by a concurrency semaphore, but total request
volume is otherwise unbounded. Set `horizon_max_requests_per_minute` to share a
single token bucket across every contract, so a burst cycle cannot fan out one
request per contract at once:

```toml
horizon_max_requests_per_minute = 120
```

Behavior:

- Every Horizon request (across all contracts and networks) consumes one token
  from a shared bucket that refills at the configured rate. A small burst
  allowance lets short cycles proceed without waiting.
- The value is validated at `validate` time; values below the floor of `60`
  requests per minute are rejected.
- When Horizon answers `429 Too Many Requests`, TxWatch stretches the global
  polling cycle interval multiplicatively (bounded by an upper limit) and
  temporarily shrinks the token bucket capacity, then recovers gradually as
  Horizon answers `200` again. Once requests succeed, the interval returns to
  the configured `poll_interval_seconds`.
- Stretched intervals are logged, and each rate-limited response is counted in
  the `txwatch_horizon_rate_limits_total` metric.

### TLS settings

The optional `[tls]` table configures the webhook HTTP client:

| Key | Type | Description |
| --- | --- | --- |
| `ca_cert_pem` | string (optional) | Path to a PEM-encoded CA certificate used to verify webhook servers. |
| `client_cert_pem` | string (optional) | Path to a PEM-encoded client certificate presented to webhook servers. |
| `client_key_pem` | string (optional) | Path to the PEM-encoded private key matching `client_cert_pem`. |
| `insecure_skip_verify` | boolean (optional) | Disable certificate verification (development only; default: `false`). |

## `[[contracts]]`

Each `[[contracts]]` block describes one contract to watch. Blocks are
independent: `rules`, `webhook_url`, and `network` apply only to that contract.

> **Contract Limit (`MAX_CONTRACTS`):**
> TxWatch enforces a maximum limit of 100 contracts per configuration (`MAX_CONTRACTS = 100`).
> Each contract spawns concurrent Horizon polling routines; exceeding this limit risks high memory usage
> and socket / file-descriptor exhaustion. If you need to monitor more than 100 contracts, deploy multiple
> TxWatch instances partitioned by contract group or network.

| Key | Required | Description |
| --- | --- | --- |
| `label` | yes | Unique human-readable name for the contract. |
| `contract_id` | yes | Soroban contract address (56 characters, starts with `C`). |
| `network` | yes | One of `mainnet`, `testnet`, `futurenet`. |
| `webhook_url` | yes | Endpoint that receives alert payloads. |
| `webhook_secret` | no | HMAC-SHA256 secret sent as `X-TxWatch-Signature`. |
| `allow_internal_webhook_urls` | no | Per-contract opt-in for webhook URLs resolving to internal/private addresses. Overrides the top-level setting. |
| `webhook_timeout_seconds` | no | Per-contract override of the webhook delivery timeout, in seconds. Falls back to the top-level `webhook_timeout_seconds` (default: `15`). |
| `max_alerts_per_minute` | no | Per-contract alert rate limit, in alerts per minute. When unset, no per-contract limit is applied (only the global `max_alerts_per_cycle` applies). See [Alert rate limiting](#alert-rate-limiting). |
| `alert_cooldown_secs` | no | Suppress repeated alerts with the same rule type for this many seconds. Unset disables cooldown; cooldown state is in-memory and resets when TxWatch restarts. |
| `cursor_alias` | no | Former `label` of this contract, used to migrate the persisted cursor when a contract is renamed or redeployed under a new id. See [Migrating cursors for renamed contracts](#migrating-cursors-for-renamed-contracts). |
| `tags` | array of strings (optional) | Arbitrary labels attached to this contract, included in alert payloads for routing/filtering. |

### Contract fragments (`contracts_dir`)

Instead of keeping every contract in one growing file, set `contracts_dir` to a
directory of TOML fragments:

```toml
# config/main.toml
poll_interval_seconds = 10
contracts_dir         = "conf.d"

[[contracts]]
label       = "Inline Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/inline"
```

Each `*.toml` file in the directory contains one or more `[[contracts]]` blocks
(and optional `[[contracts.rules]]` blocks), exactly as they would appear in the
main file. Non-`.toml` files are ignored.

Loading order is deterministic:

1. The inline `[[contracts]]` blocks in the main configuration file, in the
   order they appear.
2. Then the fragments in `contracts_dir`, sorted by file name (byte-wise
   ascending), and within each fragment in the order the blocks appear.

This order is stable across runs and platforms, so cursor alias resolution and
startup summaries are reproducible. A relative `contracts_dir` is resolved
relative to the directory containing the main configuration file.

Validation is aggregate: the merged contract list is validated as a whole, so
label uniqueness, `contract_id` uniqueness, and the `MAX_CONTRACTS` limit apply
across the main file and all fragments. Errors raised while validating a
fragment are prefixed with the fragment's file name, for example:

```
conf.d/20-vaults.toml: duplicate contract label "Mainnet Vault"
```

When hot reload is enabled, the watcher also watches `contracts_dir`
recursively. Creating, editing, or deleting any fragment triggers a debounced
reload of the aggregate configuration.

### Requiring HTTPS webhooks

By default (`require_https_webhooks = false`) both `http://` and `https://`
webhook URLs are accepted. Set the flag to `true` to reject plaintext delivery
targets during validation:

```toml
require_https_webhooks = true
```

With the flag enabled, a contract whose `webhook_url` uses `http://` fails
validation with an error naming the contract label and the offending scheme:

```
contract "Mainnet Vault": webhook_url must use https:// when require_https_webhooks is enabled (got http://)
```

Override precedence:

- A per-contract `webhook_require_https` value always wins over the top-level
  `require_https_webhooks` setting.
- `webhook_require_https = false` on a contract permits `http://` for that
  contract only, even when the global flag is `true` (for example, a local
  development receiver).
- `webhook_require_https = true` on a contract requires `https://` for that
  contract even when the global flag is `false`.
- When `webhook_require_https` is unset, the top-level value applies.

Remediation: change the contract's `webhook_url` to an `https://` endpoint, or
explicitly set `webhook_require_https = false` on the contract if plaintext
delivery is intentional. The recommended production posture is to enable
`require_https_webhooks = true` globally, since a plaintext webhook leaks alert
contents and the HMAC signature over the wire.

### Alert rate limiting

A contract with a broad rule (for example `AnyTransaction`) on a busy contract
can produce far more alerts than a webhook receiver can handle. Set
`max_alerts_per_minute` to cap the alert rate for that contract:

```toml
[[contracts]]
label                 = "Busy Contract"
contract_id           = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network               = "mainnet"
webhook_url           = "https://hooks.example.com/busy"
max_alerts_per_minute = 30
```

Behavior:

- Each contract has its own token bucket that refills at
  `max_alerts_per_minute` tokens per minute (capacity equals the configured
  rate). Alerts consume one token each; when the bucket is empty, further
  alerts for that contract are suppressed until tokens refill.
- Suppression is per contract: a throttled contract does not affect alert
  delivery for other contracts.
- Suppressed alerts are not delivered to the webhook, but they are logged at
  `WARN` level with the contract label and the number of suppressed alerts, so
  you can detect and tune overly broad rules.
- The limit is independent of the global `max_alerts_per_cycle`; both apply.

### Alert cooldown

Set `alert_cooldown_secs` on a contract to deliver at most one alert for each
rule type during the configured interval. For example, `alert_cooldown_secs = 300`
allows one `LargeTransfer` alert and one `FunctionCalled` alert every five minutes;
one rule type does not suppress another. Cooldown begins when delivery is
attempted, even if the webhook ultimately fails; dry-run matches do not start a
cooldown.

Cooldown state is **in-memory only** and is keyed per contract and per rule type,
so two contracts with the same rule type have independent cooldown windows. The
timestamps are not persisted to disk: **restarting TxWatch clears all cooldown
state**, so the first matching transaction after a restart is delivered even if
the previous alert was sent moments before shutdown. This behaviour is covered by
the cooldown tests in `crates/poller/src/lib.rs`, which verify within-window
suppression, re-allowance after the window expires, independence across rule
types and contracts, and the reset-on-restart semantics.

Each suppressed alert increments the `txwatch_alerts_suppressed_total` counter
with a `contract` label set to the contract's `label` and a `reason` label of
`cooldown`, so silent suppression remains observable in metrics.

### Suppression evaluation order

When several suppression mechanisms could apply to the same alert, TxWatch
evaluates them in this fixed order:

1. **Cooldown** — if the rule type is still inside its `alert_cooldown_secs`
   window, the alert is suppressed and counted under the cooldown reason.
2. **Per-cycle cap** — if the global `max_alerts_per_cycle` budget for the
   current polling cycle is exhausted, the alert is suppressed and counted under
   the cap reason.
3. **Rule filter** — the alert is matched against the contract's rules and its
   `webhook_rule_filter` allow-list; alerts that match no rule, or whose rule
   type is not in the allow-list, are not delivered and are counted under the
   rule filter suppression reason.

Because the cooldown check runs first, an alert suppressed by cooldown never
consumes a per-cycle cap slot. Conversely, an alert suppressed by the per-cycle
cap **does not start or extend its cooldown window**: since it was never
delivered, the next cycle may deliver it normally once cap budget is available.
Per-contract `max_alerts_per_minute` throttling is applied independently of this
order and is attributed to its own suppression reason.

### Horizon URL overrides

The top-level `horizon_url` setting overrides the Horizon base URL used for
polling. Overrides are validated at `validate` time:

- The scheme must be `http` or `https`; other schemes (for example `ws://`) are
  rejected with a validation error.
- The URL must consist of a bare host with an optional port. Paths, query
  strings, and fragments (for example `https://horizon.example.com/v1`) are
  rejected.
- An empty host is rejected.

If the override's host differs from the network's official Horizon base (for
example, a typo in the hostname), validation emits a warning so the divergence
is visible before monitoring starts. A valid custom mirror on a different host is
accepted, but still produces this warning.

### Suppressed-alert annotations

Alerts suppressed by `max_alerts_per_cycle`, the per-contract rate limit, or a rule
cooldown are not delivered. So the next delivered payload is not read as a quiet
period, the poller counts suppressed alerts per rule type since the previous delivery
and attaches them to that next payload as `suppressed_since_last`
(`{ "<rule_type>": <count> }`). The counts reset with that delivery, so the
annotation appears exactly once per suppression gap; subsequent payloads omit the
field entirely. Batch envelopes and SSE delivery events can carry the same field.
Set `include_suppressed_annotations = false` to omit the annotation altogether.

### Migrating cursors for renamed contracts

TxWatch persists a polling cursor per contract, keyed by the contract `label`.
If you rename a contract's `label`, the cursor for the old label is no longer
found and polling restarts from "now", which can silently skip transactions
that occurred between the last poll and the restart.

`cursor_alias` solves the same problem for a **redeployed** contract: when a
contract is redeployed with the same wasm but a new `contract_id`, the new id
has no cursor of its own. Pointing `cursor_alias` at the old contract's label
lets the new id inherit that cursor, so polling resumes from the last processed
ledger instead of replaying history or skipping the deployment gap.

#### Semantics

- `cursor_alias` names another contract's `label` whose persisted cursor should
  be adopted when this contract has no cursor of its own.
- Adoption only happens when the cursor for `label` is missing. If a cursor
  already exists for `label`, it always wins and `cursor_alias` is ignored.
- The alias is a read-through fallback: the cursor is stored under the new
  `label` once polling succeeds, so the old entry is never modified or deleted
  by the migration.
- Removing `cursor_alias` leaves all persisted cursors untouched; the contract
  simply continues from the cursor stored under its own `label`.

#### Validation rules

`txwatch validate` rejects configurations where:

- **Dangling alias** — `cursor_alias` references a label that does not exist in
  the configuration (for example, a typo or a contract block that was removed).
- **Alias collision** — two or more contracts claim the same `cursor_alias`
  value, or a contract's `cursor_alias` equals its own `label`. Each alias may
  be claimed by at most one contract so cursor handoff is unambiguous.

#### Lifecycle

To migrate the cursor when renaming or redeploying a contract:

1. Note the contract's current (old) label, e.g. `Mainnet Vault`.
2. Change `label` to the new name (and, for a redeployment, the new
   `contract_id`) and set `cursor_alias` to the old label:

   ```toml
   [[contracts]]
   label        = "Mainnet Vault (Primary)"
   cursor_alias = "Mainnet Vault"
   # ...other fields unchanged...
   ```

3. Restart TxWatch. On startup it looks up the cursor for `label`; if none is
   found, it falls back to the cursor stored under `cursor_alias` and continues
   polling from that position.
4. Once the contract has polled successfully under the new label, remove the
   `cursor_alias` line and restart again. The alias is only needed for the
   first start after the rename.

#### Persistence across restarts

Cursors are written to disk keyed by `label`, so the handoff survives restarts:
after the first successful poll under the new label, the adopted position is
persisted under the new key. A subsequent restart (with or without
`cursor_alias`) resumes from that persisted position rather than re-adopting
the old cursor, so no transactions are replayed and none are skipped.

### Webhook compression

`webhook_compress` enables gzip compression of webhook request bodies for a
contract. It is a per-contract boolean and defaults to `false`.

| Key | Type | Default | Validation |
| --- | --- | --- | --- |
| `webhook_compress` | boolean | `false` | Must be a boolean; any other TOML type is rejected at parse time. No cross-field constraints. |

```toml
[[contracts]]
label            = "Mainnet Vault"
contract_id      = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network          = "mainnet"
webhook_url      = "https://hooks.example.com/vault"
webhook_secret   = "replace-with-a-long-random-secret"
webhook_compress = true
```

Receiver-side implications:

- **`Content-Encoding` handling.** When compression is enabled, every webhook
  POST carries `Content-Encoding: gzip`. Receivers must decompress the body
  before parsing the JSON payload. Most HTTP frameworks do this automatically
  only when the header is present and the framework's decompression middleware
  is enabled; verify this for your stack.
- **Signature over the uncompressed body.** `X-TxWatch-Signature` is computed
  over the **uncompressed** JSON payload, not over the gzip bytes. Decompress
  first, then verify the signature against the decompressed body. See
  [Webhook Signature Verification Security Notice](#webhook-signature-verification-security-notice)
  for constant-time verification examples.
- **No negotiation.** TxWatch does not inspect `Accept-Encoding`; compression is
  controlled solely by `webhook_compress`. A receiver that cannot decompress
  gzip will fail to parse the payload, so only enable this for endpoints you
  control.

### Webhook rule filter

`webhook_rule_filter` restricts which rule types are delivered to a contract's
webhook. It is an optional array of rule type names; when omitted, every rule
type fires normally.

| Key | Type | Default | Validation |
| --- | --- | --- | --- |
| `webhook_rule_filter` | array of strings | unset (all rule types delivered) | Each entry must be a known rule type (`TransactionFailed`, `LargeTransfer`, `FunctionCalled`, `SourceAccountMatch`). Unknown names are rejected by `txwatch validate`. An empty array suppresses all deliveries for the contract. |

```toml
[[contracts]]
label               = "Mainnet Vault"
contract_id         = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network             = "mainnet"
webhook_url         = "https://hooks.example.com/vault"
webhook_rule_filter = ["LargeTransfer", "TransactionFailed"]

[[contracts.rules]]
type          = "LargeTransfer"
threshold_xlm = 10000

[[contracts.rules]]
type = "FunctionCalled"
function_names = ["withdraw"]
```

In the example above, `LargeTransfer` alerts are delivered, while
`FunctionCalled` alerts are **silently suppressed**: they are not sent to the
webhook and are not logged as errors. Suppression is counted under the rule
filter reason in the suppression metrics (see
[Suppression evaluation order](#suppression-evaluation-order)), so you can
confirm that alerts are being filtered rather than lost. Filtered alerts do not
consume per-cycle cap slots or start cooldown windows, because the filter is
evaluated after cooldown and the per-cycle cap.

### Webhook correlation headers

Every webhook POST includes correlation headers so receivers can join
deliveries back to the poll cycle that produced them:

| Header | Description |
| --- | --- |
| `X-TxWatch-Cycle-Id` | Short identifier for the poll cycle that produced the alert. |
| `X-TxWatch-Idempotency-Key` | Deduplication key: `{contract_id}:{transaction_hash}:{rule_type}` for single-rule deliveries, or `{contract_id}:{transaction_hash}:batch[{rule_count}:{rules_hash}]` for batched deliveries. |
| `X-TxWatch-Batched` | Present with value `true` on batched webhook POSTs (`batch_alerts_per_tx = true`). |

#### Batched webhook body and signature coverage

When `batch_alerts_per_tx = true`, all rules matching a single transaction are sent in one
POST whose JSON body wraps the individual `AlertPayload` objects:

```json
{
  "transaction_hash": "abc123...",
  "contract_id": "CABC...",
  "network": "testnet",
  "rule_count": 2,
  "tags": { "team": "payments", "env": "prod" },
  "rule_names": ["LargeTransfer(>=10000XLM)", "Escrow drain watch: AdminFunctionCalled([drain])"],
  "rules_triggered": [
    { "rule_type": "LargeTransfer", "rule_name": null, "rule_triggered": "LargeTransfer(>=10000XLM)", "...": "..." },
    { "rule_type": "AdminFunctionCalled", "rule_name": "Escrow drain watch", "rule_triggered": "Escrow drain watch: AdminFunctionCalled([drain])", "...": "..." }
  ]
}
```

- `rules_hash` in `X-TxWatch-Idempotency-Key` is the first 12 lowercase hex characters of
  SHA-256 over the deterministically sorted, NUL-separated member `rule_type` values.
  Retrying the same batch always emits the exact same key, and the key format cannot collide
  with any single-rule key.
- `X-TxWatch-Signature` (when `webhook_secret` is configured) is the HMAC-SHA256 over the
  entire uncompressed UTF-8 batched JSON body (`sha256=<hex>`).
- Optional `tags` and `suppressed_since_last` are omitted when absent; `rule_names` is
  omitted when empty. Each member in `rules_triggered` carries `rule_name` (or explicit
  `null`).

The same cycle id is also included as the `cycle_id` field in SSE alert event
envelopes.

**Stability guarantees:** the cycle id is stable **per poll cycle, not per
delivery**. All alerts produced by one poll cycle — across contracts, rules, and
retries — share the same `X-TxWatch-Cycle-Id`. A retried delivery of the same
alert keeps the original cycle id, so receivers must not treat the cycle id as a
deduplication key; use `X-TxWatch-Idempotency-Key` for that. Cycle ids are
opaque strings and should be treated as such (no parsing or ordering
assumptions).

### Webhook Signature Verification Security Notice

#### Signing byte range and gzip-compressed bodies

`X-TxWatch-Signature` is an HMAC-SHA256 over the **uncompressed UTF-8 JSON body**
(the exact bytes TxWatch would send when compression is disabled), formatted as
`sha256=<hex digest>`.

When a contract enables `webhook_compress = true`, TxWatch sends the
gzip-compressed bytes with a `Content-Encoding: gzip` header, but the signature
is still computed over the uncompressed JSON. Receivers **must** therefore
decompress the request body before verifying the signature:

1. Read the raw request body bytes.
2. If `Content-Encoding` is `gzip`, decompress the body first.
3. Compute HMAC-SHA256 over the decompressed bytes and compare it with
   `X-TxWatch-Signature` using a constant-time comparison.

Verifying the signature over the compressed bytes will always fail and must not
be interpreted as tampering.

When verifying the `X-TxWatch-Signature` header, receivers **must** use constant-time comparison (e.g. `hmac.compare_digest` in Python or `crypto.timingSafeEqual` in Node.js) rather than naive string comparison (`==`). Standard equality operators leak timing information through byte-by-byte short-circuiting, exposing endpoints to timing attacks.

When `webhook_compress` is enabled, compute and verify the signature over the
**decompressed** body (see [Webhook compression](#webhook-compression)).

**Python example:**
```python
import hmac, hashlib

def verify_signature(secret: str, body: bytes, signature_header: str) -> bool:
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)
```

**Node.js example:**
```javascript
const crypto = require('crypto');

function verifySignature(secret, body, signatureHeader) {
  const hmac = crypto.createHmac('sha256', secret);
  hmac.update(body);
  const expected = Buffer.from('sha256=' + hmac.digest('hex'));
  const actual = Buffer.from(signatureHeader);
  return expected.length === actual.length && crypto.timingSafeEqual(expected, actual);
}
```

## `[[contracts.rules]]`

Rules are declared as an array of tables using double brackets. Each rule has a
`type` plus type-specific fields (e.g. `threshold_xlm`, `function_names`).

The supported rule types are:

| `type` | Description |
| --- | --- |
| `TransactionFailed` | Fires when a transaction invoking the contract fails. |
| `LargeTransfer` | Fires when a transfer exceeds `threshold_xlm`. |
| `FunctionCalled` | Fires when any of the functions listed in `function_names` is invoked. |
| `SourceAccountMatch` | Fires when the transaction source account matches one of the configured accounts. |

## Common configuration errors

### Wrong section nesting for rules

Using single brackets creates a table instead of an array element.

```toml
# Wrong
[contracts.rules]
type = "TransactionFailed"
```

Error:

```
TOML parse error: invalid type: map, expected a sequence for `contracts.rules`
```

Fix — use double brackets so each rule is an array element:

```toml
[[contracts.rules]]
type = "TransactionFailed"
```

### Invalid network value

```toml
# Wrong
network = "main"
```

Error:

```
invalid network "main": expected one of mainnet, testnet, futurenet
```

Fix — use one of the supported networks:

```toml
network = "mainnet"
```

### Duplicate contract labels

```toml
# Wrong: two blocks share the same label
[[contracts]]
label = "Mainnet Vault"
# ...
[[contracts]]
label = "Mainnet Vault"
```

Error:

```
duplicate contract label "Mainnet Vault"
```

When the duplicate comes from a fragment loaded via `contracts_dir`, the error
names the offending fragment:

```
conf.d/20-vaults.toml: duplicate contract label "Mainnet Vault"
```

Fix — give every contract a unique label:

```toml
[[contracts]]
label = "Mainnet Vault"
# ...
[[contracts]]
label = "Mainnet Vault Backup"
```

### Missing required fields

```toml
# Wrong: contract_id and webhook_url are missing
[[contracts]]
label   = "No Address"
network = "testnet"
```

Error:

```
missing field `contract_id`
```

Fix — include all required fields for each contract:

```toml
[[contracts]]
label       = "My Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/my-webhook"
```

## Per-field default values (Issue #691)

This table lists every optional field's default, matching the `#[serde(default...)]`
annotations in `crates/config/src/lib.rs`, so operators don't have to read the
source to know what an omitted field resolves to.

### Top-level (`AppConfig`) fields

| Field | Default when omitted |
| --- | --- |
| `rule_templates` | `{}` (empty — no named templates) |
| `cursor_file` | unset — cursors are not persisted across restarts, start at Horizon `now` |
| `http_pool_max_idle_per_host` | `10` |
| `http_tcp_keepalive_secs` | `30` |
| `http_connection_verbose` | `false` |
| `max_alerts_per_cycle` | unset (unlimited; a contract's own `max_alerts_per_cycle` still takes precedence) |
| `http_user_agent` | `txwatch/<version>` |
| `webhook_timeout_seconds` | `15` |
| `allow_internal_webhook_urls` | `false` (SSRF protection stays on) |
| `horizon_startup_check` | `false` |

Note: `poll_interval_seconds` and `contracts` have no field default — both are
required and `AppConfig` fails to deserialize without them.

### `[[contracts]]` (`WatchedContract`) fields

| Field | Default when omitted |
| --- | --- |
| `webhook_headers` | `{}` (no extra headers) |
| `horizon_url` | unset — falls back to the global `horizon_url` / public Horizon endpoint |
| `max_alerts_per_cycle` | unset — falls back to the global `max_alerts_per_cycle`, then unlimited |
| `alert_cooldown_secs` | unset — cooldown suppression disabled |
| `max_alerts_per_minute` | unset — no per-minute cap |
| `cursor_alias` | unset — cursor state keyed by the contract's own `label` |
| `webhook_timeout_seconds` | unset — falls back to the global `webhook_timeout_seconds` (default `15`) |
| `allow_internal_webhook_urls` | unset — falls back to the global setting (default `false`) |
| `tags` | unset — no tags attached |
| `tls` | unset — no per-contract mTLS override |
| `webhook_tls_cert_pem` | unset |
| `webhook_rule_filter` | `[]` (empty — every rule type's alerts are delivered) |
| `webhook_compress` | `false` |
| `enabled` | `true` — the contract is actively polled; `MAX_CONTRACTS` (100) is enforced against the count of contracts with `enabled = true`, not the total `[[contracts]]` entries |

Fields with no row above (`label`, `contract_id`, `network`, `rules`,
`webhook_url`) are required and have no default.
