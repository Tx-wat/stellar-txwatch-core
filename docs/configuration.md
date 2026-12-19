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
| `http_user_agent` | string (optional) | Custom HTTP User-Agent header for Horizon requests (default: `txwatch/<version>`). |
| `webhook_timeout_seconds` | integer (optional) | Timeout for each webhook delivery attempt, in seconds (default: `15`). Applies to all webhook deliveries, including contracts using TLS or pinned-certificate clients. |
| `max_alerts_per_cycle` | integer (optional) | Upper bound on the number of alerts dispatched per polling cycle (default: `100`). |
| `batch_alerts_per_tx` | boolean (optional) | When `true`, alerts from multiple rules firing on the same transaction are grouped and delivered as a single webhook POST containing a `rules_triggered` array instead of one POST per rule (default: `false`). |
| `allow_internal_webhook_urls` | boolean (optional) | Global opt-out of SSRF protection for webhook URLs, allowing internal/private addresses. Can be overridden per contract (default: `false`). |
| `tls` | table (optional) | TLS settings for the webhook HTTP client. See [TLS settings](#tls-settings). |
| `webhook_tls_cert_pem` | string (optional) | Path to a PEM-encoded client certificate (or CA bundle) used for webhook TLS connections. |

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
| `allow_internal_webhook_urls` | no | Per-contract opt-out of SSRF protection for local webhook development. Overrides the top-level setting. |
| `webhook_timeout_seconds` | no | Per-contract override of the webhook delivery timeout, in seconds. Falls back to the top-level `webhook_timeout_seconds` (default: `15`). |
| `max_alerts_per_minute` | no | Per-contract alert rate limit, in alerts per minute. When unset, no per-contract limit is applied (only the global `max_alerts_per_cycle` applies). See [Alert rate limiting](#alert-rate-limiting). |
| `alert_cooldown_secs` | no | Suppress repeated alerts with the same rule type for this many seconds. Unset disables cooldown; cooldown state is in-memory and resets when TxWatch restarts. |
| `cursor_alias` | no | Former `label` of this contract, used to migrate the persisted cursor when a contract is renamed. See [Migrating cursors for renamed contracts](#migrating-cursors-for-renamed-contracts). |
| `tags` | array of strings (optional) | Arbitrary labels attached to this contract, included in alert payloads for routing/filtering. |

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
one rule type does not suppress another. Cooldown timestamps are kept in memory
and reset when TxWatch restarts. Cooldown begins when delivery is attempted, even
if the webhook ultimately fails; dry-run matches do not start a cooldown.

### Suppression evaluation order

When several suppression mechanisms could apply to the same alert, TxWatch
evaluates them in this fixed order:

1. **Cooldown** — if the rule type is still inside its `alert_cooldown_secs`
   window, the alert is suppressed and counted under the cooldown reason.
2. **Per-cycle cap** — if the global `max_alerts_per_cycle` budget for the
   current polling cycle is exhausted, the alert is suppressed and counted under
   the cap reason.
3. **Rule filter** — the alert is matched against the contract's rules; alerts
   that match no rule are not delivered.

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

### Migrating cursors for renamed contracts

TxWatch persists a polling cursor per contract, keyed by the contract `label`.
If you rename a contract's `label`, the cursor for the old label is no longer
found and polling restarts from "now", which can silently skip transactions
that occurred between the last poll and the restart.

To migrate the cursor when renaming a contract:

1. Note the contract's current (old) label, e.g. `Mainnet Vault`.
2. Change `label` to the new name and set `cursor_alias` to the old label:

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

### Webhook Signature Verification Security Notice
When verifying the `X-TxWatch-Signature` header, receivers **must** use constant-time comparison (e.g. `hmac.compare_digest` in Python or `crypto.timingSafeEqual` in Node.js) rather than naive string comparison (`==`). Standard equality operators leak timing information through byte-by-byte short-circuiting, exposing endpoints to timing attacks.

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
