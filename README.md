# stellar-txwatch-core

> Real-time Soroban smart contract monitoring and webhook alert engine for the Stellar network.

Part of the [TxWatch](https://github.com/Tx-wat) ecosystem.

---

## What is this?

**TxWatch** sits between the [Stellar Horizon REST API](https://developers.stellar.org/api/horizon)
and your infrastructure. It polls every contract you configure, evaluates alert rules against
each new transaction, and fires a JSON webhook the moment a condition is met — no SDK, no
subscriptions, no infrastructure beyond a single Rust binary.

```
  Stellar Network
       │
       ▼
  Horizon REST API          ← TxWatch polls this
  (testnet / mainnet /
   futurenet)
       │
       ▼
  txwatch-poller            ← fetches /accounts/{contract}/transactions
       │                       fetches /transactions/{hash}/operations
       ▼
  txwatch-rules             ← evaluates AlertRules against each transaction
       │
       ▼
  txwatch-notifier          ← POSTs AlertPayload JSON to your webhook URL
       │
       ▼
  Your webhook receiver     ← Slack, PagerDuty, custom API, etc.
```

### Architecture diagram

```mermaid
flowchart TD
    subgraph Network["Stellar Network"]
        SN[Stellar Network]
    end

    subgraph Horizon["Horizon REST API"]
        HZ["Horizon REST API<br/>(testnet / mainnet / futurenet)"]
    end

    subgraph Crates["txwatch crates"]
        CLI["txwatch (cli binary)"]
        CFG["txwatch-config"]
        POLL["txwatch-poller"]
        RULES["txwatch-rules"]
        NOTIF["txwatch-notifier"]
    end

    subgraph Receiver["Your infrastructure"]
        WH["Your webhook receiver<br/>(Slack, PagerDuty, custom API, etc.)"]
    end

    SN --> HZ
    HZ --> POLL
    POLL --> RULES
    RULES --> NOTIF
    NOTIF --> WH

    CLI --> CFG
    CLI --> POLL
    CLI --> RULES
    CLI --> NOTIF
    POLL --> CFG
    POLL --> RULES
    RULES --> CFG
```

---

## Stellar / Soroban primer

| Concept | What it means here |
|---|---|
| **Stellar** | Layer-1 blockchain with fast finality (~5 s) and low fees |
| **Soroban** | Stellar's smart contract platform (WebAssembly-based) |
| **Horizon** | The REST API gateway to the Stellar network — TxWatch's data source |
| **Contract address** | A 56-character string starting with `C` (e.g. `CABC...`) |
| **XLM** | Stellar's native asset; 1 XLM = 10,000,000 stroops |
| **Stroop** | Smallest unit of XLM (like satoshi for Bitcoin) |
| **Paging token** | Horizon cursor used to fetch only new transactions since last poll |
| **invoke_host_function** | The Horizon operation type for a Soroban contract call |

### Horizon endpoints used

| Endpoint | Purpose |
|---|---|
| `GET /accounts/{contract_id}/transactions?cursor=…&order=asc` | Fetch new transactions for a contract |
| `GET /transactions/{hash}/operations` | Fetch operations to extract function name and payment amount |

### Network base URLs

| Network | Horizon base URL |
|---|---|
| Mainnet | `https://horizon.stellar.org` |
| Testnet | `https://horizon-testnet.stellar.org` |
| Futurenet | `https://horizon-futurenet.stellar.org` |

---

## Quickstart

```bash
# 1. Clone
git clone https://github.com/Veritas-Vaults-Network/stellar-txwatch-core
cd stellar-txwatch-core

# 2. Copy and edit the example config
cp config/example.toml config/my-config.toml
$EDITOR config/my-config.toml

# 3. Validate your config
cargo run -p txwatch -- --config config/my-config.toml validate

# 4. Send a test webhook to confirm your receiver works
cargo run -p txwatch -- --config config/my-config.toml \
  test-webhook --url https://hooks.example.com/my-webhook

# 5. Start watching
cargo run -p txwatch -- --config config/my-config.toml watch

# Or run the self-contained minimal quickstart example:
cargo run --example minimal
```

Set `RUST_LOG=debug` for verbose output. This also enables per-contract idle
poll logs — the poller emits `"no new transactions"` debug messages with the
contract label and current cursor when a poll finds nothing new.

### Supported Targets
- `x86_64-unknown-linux-gnu` (default Linux server target)
- `aarch64-unknown-linux-musl` (ARM64 servers, AWS Graviton, Raspberry Pi)

---

## Minimum Supported Rust Version (MSRV)

TxWatch requires **Rust 1.75** or higher (`rust-version = "1.75"`).

## Cargo feature flags

TxWatch's crates expose optional Cargo features (`metrics` for Prometheus
metrics, `schema` for config JSON Schema generation). See
[`docs/features.md`](docs/features.md) for the full matrix of flags, which
crates they touch, and which combinations CI checks.

---

## Docker

Build the image:

```bash
docker build -t txwatch .
```

Run with a config file:

```bash
docker run -v $(pwd)/config.toml:/config.toml txwatch --config /config.toml watch
```

Or validate your config:

```bash
docker run -v $(pwd)/config.toml:/config.toml txwatch --config /config.toml validate
```

For local development with webhook testing, see [Local Development with Docker Compose](#local-development-with-docker-compose) below.

### Local Development with Docker Compose

The repo ships an example `docker-compose.yml` that runs TxWatch alongside a small
Node.js webhook receiver, so you can watch alerts end-to-end without any external
infrastructure.

```bash
# Start txwatch and the webhook receiver
docker compose up --build
```

The stack contains two services:

| Service | Description | Port |
|---|---|---|
| `txwatch` | Polls Horizon and POSTs alerts to the receiver | — |
| `webhook-receiver` | Node.js example receiver that logs every alert it receives | `3000` (host) → `3000` (container) |

The receiver listens on `http://localhost:3000/webhook` from your host, and TxWatch
is wired to POST to `http://webhook-receiver:3000/webhook` inside the Compose network.
Edit `config/docker-compose.toml` (or the `webhook_url` in your mounted config) if you
want to point TxWatch at a different receiver.

To confirm TxWatch delivers alerts to the receiver:

```bash
# 1. Send a test payload through the same path TxWatch uses
docker compose exec txwatch txwatch --config /config.toml \
  test-webhook --url http://webhook-receiver:3000/webhook

# 2. Check the receiver logs for the delivered payload
docker compose logs -f webhook-receiver
```

You should see the JSON alert payload (including the `X-TxWatch-Idempotency-Key`
and, when a `webhook_secret` is set, `X-TxWatch-Signature` headers) logged by the
receiver. Any alerts triggered by live contract activity will appear in the same
log stream.

#### Signed and gzip-compressed receiver profile

To rehearse the full delivery contract — HMAC-SHA256 signatures **and** gzip-compressed
bodies — start the stack with the `signed` profile:

```bash
# One command: starts txwatch + the verifying, gzip-aware receiver
docker compose --profile signed up --build
```

The profile adds a `webhook-receiver-signed` service (the same Node.js example
receiver, extended to verify `X-TxWatch-Signature` and gunzip bodies) and wires
TxWatch to it with:

```toml
# Contract block used by the signed profile
webhook_url      = "http://webhook-receiver-signed:3000/webhook"
webhook_secret   = "${TXWATCH_WEBHOOK_SECRET}"   # interpolated from the environment
webhook_compress = true                          # gzip the request body
```

The receiver reads the same secret from `TXWATCH_WEBHOOK_SECRET`, verifies the
signature over the **decompressed** raw body bytes using a constant-time
comparison, and logs `signature verified` for each accepted delivery.

Smoke run (produces verified deliveries end to end):

```bash
# 1. Send a signed, gzip-compressed test payload through the same path TxWatch uses
docker compose --profile signed exec txwatch txwatch --config /config.toml \
  test-webhook --url http://webhook-receiver-signed:3000/webhook

# 2. Confirm the receiver logged a verified delivery
docker compose --profile signed logs -f webhook-receiver-signed
```

A successful smoke run prints `signature verified` followed by the decoded JSON
alert payload in the receiver logs. If the signature check fails, the receiver
responds `401` and logs `invalid signature`; check that `TXWATCH_WEBHOOK_SECRET`
is set identically for both services.

---

## CLI

```
txwatch [--config <path>] <command>

Commands:
  schema                              Print JSON Schema for AppConfig
  watch [--dry-run] [--from-beginning]  Start the polling engine
  validate [--check-webhooks] [--check-contracts] [--output text|json]
                                        Validate the config file and print a summary
  test-webhook --url <URL>              Send a test payload to a webhook URL and exit
```

`--config` defaults to `config/example.toml`. It can also be set with the
`TXWATCH_CONFIG` environment variable; the `--config` flag takes precedence when both are set.

Export the configuration schema for editor autocomplete and type checks:

```bash
txwatch schema > txwatch.schema.json
# Or run from source:
cargo run --locked --quiet -p txwatch -- schema > txwatch.schema.json
```

`schema` prints only JSON and does not read a configuration file. It ignores
`--config` and `TXWATCH_CONFIG`. The repository includes [config/schema.json](config/schema.json)
for TOML editors with JSON Schema support. See [the schema guide](docs/configuration.md#json-schema)
for usage and [CONTRIBUTING.md](CONTRIBUTING.md#configuration-schema) for regeneration instructions.

Optional OpenTelemetry trace export: build with `--features opentelemetry` and set
`OTEL_EXPORTER_OTLP_ENDPOINT`. See [docs/configuration.md](docs/configuration.md#opentelemetry-trace-export-optional).

**watch flags:**
- `--dry-run` — evaluate rules and log matches, but do not send any webhooks
- `--poll-once` — run a single poll cycle and exit (combine with `--dry-run` for rule calibration)
- `--report <text|json>` — format of the dry-run report printed on completion (default: `text`)
- `--from-beginning` — start polling from the earliest available transaction (cursor `0`) instead of `now`. Overrides any persisted `cursor_file` values for this run (does not modify the file). Warning: may generate many alerts for historical transactions.
- `--stream-addr <ADDR>` — enable Server-Sent Events (SSE) streaming on `GET /stream` (e.g. `127.0.0.1:8088`) for local development without public webhooks.
- `--stream-token <TOKEN>` — optional bearer authentication token required to connect to the SSE `/stream` endpoint.
- `--check-contracts` — before polling, look up each `contract_id` on Horizon and log a warning if it is not found on the configured network.

**validate flags:**
- `--check-webhooks` — send a HEAD request to each webhook URL and warn on unreachable endpoints.
- `--check-contracts` — `GET /accounts/{contract_id}` on each contract's Horizon (the per-contract `horizon_url` if set) and warn — without failing — when the contract is not found on that network.
- `--output json` — print a machine-readable JSON summary (`contracts[]` with `label`, `contract_id`, `network`, `webhook_url`, `rules`, and whether a `secret` is set) for CI pipelines. When checks are enabled, each contract also gets `webhook_reachable` / `contract_found`. Default is `text`.

Logs are written to stderr, so stdout carries only command output.
- `--stream-signing-secret <SECRET>` — optional HMAC-SHA256 secret that signs every SSE event envelope (`signature` + `signed_fields`), using the same scheme as webhook signatures. Unset keeps the stream unsigned (default).

### Dry-run report (`--poll-once --dry-run`)

`watch --poll-once --dry-run` evaluates every configured rule against the transactions
fetched in a single poll cycle and prints an aggregated report instead of sending webhooks.
The exit code is still keyed to per-contract failures (a non-zero exit means at least one
contract failed to poll), not to the number of matches.

`--report text` (default) prints one section per contract with its transaction count and a
row per rule with the number of transactions that matched it. `--report json` prints a
single JSON object with a stable schema:

```json
{
  "contracts": [
    {
      "label": "My Escrow Contract",
      "contract_id": "CAAA...",
      "network": "testnet",
      "transactions": 12,
      "rules": [
        { "rule_type": "LargeTransfer", "matches": 3 },
        { "rule_type": "AdminFunctionCalled", "matches": 1 }
      ]
    }
  ]
}
```

| Field | Type | Description |
|---|---|---|
| `contracts` | array | One entry per enabled contract polled in the cycle |
| `contracts[].label` | string | Contract label from config |
| `contracts[].contract_id` | string | Contract address |
| `contracts[].network` | string | `mainnet`, `testnet`, or `futurenet` |
| `contracts[].transactions` | integer | Number of transactions fetched for the contract |
| `contracts[].rules` | array | One entry per configured rule |
| `contracts[].rules[].rule_type` | string | Rule variant name (e.g. `LargeTransfer`) |
| `contracts[].rules[].matches` | integer | Number of transactions that matched this rule |

### Horizon request budget

`horizon_max_requests_per_minute` (top-level config key) caps the total number of Horizon
requests TxWatch issues across all contracts, using a shared token bucket with a small burst
allowance. When Horizon answers `429`, the global poll interval is stretched multiplicatively
(bounded) and the bucket capacity is temporarily reduced; both recover gradually once
Horizon returns `200`s. The stretched interval is logged and each rate-limit response is
counted in `txwatch_horizon_rate_limits_total`. The value must be at least the documented
floor; see [docs/configuration.md](docs/configuration.md).

### Secrets in config

Never inline webhook secrets in config files. Use environment interpolation instead:

```toml
webhook_secret = "${TXWATCH_WEBHOOK_SECRET}"
```

`config/schema.json` marks `webhook_secret` as write-only/secret and points at `${VAR}`
interpolation. A CI lint rejects high-entropy literals in fields named `*secret*`/`*token*`
in fixtures and docs, except documented placeholders.

---

### SSE stream format

With `--stream-addr`, `GET /stream` emits Server-Sent Events. Every event carries a
monotonically increasing sequence id (`id: <seq>`) so reconnecting clients can resume
from where they left off by sending the standard `Last-Event-ID` request header. The
server keeps a bounded in-memory replay buffer of recent events (default 1,024, see
[docs/configuration.md](docs/configuration.md)) and replays buffered events with ids
greater than the client's before switching to live delivery. An unknown or stale id
simply yields live events from "now" without error.

#### Event taxonomy

| Event name | `data:` payload | Meaning |
|---|---|---|
| `alert` | `{"idempotency_key":"{contract_id}:{transaction_hash}:{rule_type}","data":"<alert payload JSON>"}` | A rule matched a transaction. `data` is the same JSON as the webhook body, as a string; `idempotency_key` lets clients deduplicate. |
| `delivery:success` | JSON object describing a successful webhook delivery (including the idempotency key and any receiver ack id). | A webhook was accepted by the receiver. |
| `delivery:failed` | JSON object describing a permanently failed webhook delivery (after all retries). | A webhook could not be delivered. |
| `dry_run:suppressed` | JSON object describing an alert that matched but was not sent because the run is in `--dry-run` mode. | Dry-run suppression notice. |
| `lagged` | `{"dropped":n}` | The client fell behind the broadcast channel and `n` events were dropped. Clients should resync (e.g. refetch alert history) and rely on `idempotency_key` to deduplicate. |

Example alert frame:

```
id: 42
event: alert
data: {"idempotency_key":"CAAA...:abc123:LargeTransfer","cycle_id":"c7f3a1b2","data":"{\"label\":\"My Escrow Contract\", ...}"}

```

Example lagged frame:

event: delivery:success
data: {"idempotency_key":"CAAA...:abc123:LargeTransfer","status":200,...}

event: delivery:failed
data: {"idempotency_key":"CAAA...:abc123:LargeTransfer","error":"...",...}

```
id: 43
event: lagged
data: {"dropped":12}

```

#### Keepalive comments

While a connection is idle, the server emits an SSE comment frame every ~15 seconds so
reverse proxies and load balancers do not close the connection as idle:

```
: keepalive

```

Comments are ignored by `EventSource` clients and carry no `id`, so they do not affect
`Last-Event-ID` resumption.

When `--stream-signing-secret` (or `TXWATCH_STREAM_SIGNING_SECRET`) is set, each envelope
additionally carries `signature` (`sha256=<hex>`, HMAC-SHA256 over the serialized unsigned
envelope) and `signed_fields` (the envelope keys covered by the signature), so consumers
behind proxies or relays can verify event integrity independent of transport:

```
event: alert
data: {"data":"{\"label\":\"My Escrow Contract\", ...}","idempotency_key":"CAAA...:abc123:LargeTransfer","signature":"sha256=<hmac>","signed_fields":["data","idempotency_key"]}
```

Verification mirrors the webhook receiver contract: rebuild the unsigned envelope from the
fields listed in `signed_fields`, serialize it, and compare the recomputed HMAC-SHA256
against `signature` using a constant-time comparison. See
[docs/adr/002-signed-sse-event-streams.md](docs/adr/002-signed-sse-event-streams.md).
Delivery events (`delivery:success` / `delivery:failed`) are signed the same way when the
secret is configured.

---

## Config

See [docs/configuration.md](docs/configuration.md) for the full reference. For monitoring contracts on Stellar Futurenet, see [docs/futurenet-guide.md](docs/futurenet-guide.md).

### Disabling a contract

Set `enabled = false` on a `[[contracts]]` entry to pause monitoring without deleting it.
Disabled contracts are skipped by the poll loop and logged once at startup. Default: `true`.

### Network configuration

`stellar-txwatch-core` derives the Horizon base URL from each contract's `network`
(`mainnet`, `testnet`, or `futurenet`). To point a single contract at a custom
Horizon endpoint, set the optional per-contract `horizon_url` field — there is no
top-level `rpc_url` key in this repo's config schema.

```toml
[[contracts]]
label       = "My Mainnet Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "mainnet"
webhook_url = "https://hooks.example.com/my-webhook"
# Optional: override the network-derived Horizon base URL for this contract only.
horizon_url = "https://horizon.stellar.org"
```

> **Note:** Soroban-RPC configuration (e.g. a `SOROBAN_RPC_URLS` map or a
> `rpc_url`/`<API_KEY>` ValidationCloud endpoint) belongs to the sibling
> [stellar-txwatch-web](https://github.com/Veritas-Vaults-Network/stellar-txwatch-web)
> project. `stellar-txwatch-core`'s config file does not accept an `rpc_url` key;
> use `horizon_url` as shown above instead.

```toml
poll_interval_seconds = 10

[[contracts]]
label       = "My Escrow Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/my-webhook"

# Optional: gzip the webhook request body (default: false).
# The signature is computed over the compressed bytes; see "Verifying webhook signatures".
webhook_compress = true

# Optional: only deliver alerts for the listed rule types (default: all rules).
# Suppressed alerts are counted in txwatch_alerts_suppressed_total{reason="filter"}.
webhook_rule_filter = ["LargeTransfer", "TransactionFailed"]

  [[contracts.rules]]
  type          = "LargeTransfer"
  threshold_xlm = 10000

  [[contracts.rules]]
  type           = "AdminFunctionCalled"
  function_names = ["set_admin", "upgrade", "initialize"]

  [[contracts.rules]]
  type = "TransactionFailed"

  [[contracts.rules]]
  type = "LedgerSequenceRange"
  from = 51000000
  to   = 51001000

  [[contracts.rules]]
  type          = "FunctionCallCount"
  function_name = "mint"
  min_count     = 3
```

---

## Alert rules

<!-- BEGIN GENERATED: alert-rules-table (run `make docs` to regenerate; do not edit by hand) -->
| Rule type | Parameters | Description |
|---|---|---|
| `LedgerSequenceRange` | `from`, `to` | Fires when the transaction's `ledger_sequence` is within `[from, to]` (inclusive; `from <= to`). Does not fire when Horizon omits `ledger_sequence`. |
| `FunctionCallCount` | `function_name`, `min_count` | Fires when `function_name` is invoked at least `min_count` times (must be ≥ 1) within a single transaction. |
<!-- END GENERATED: alert-rules-table -->

See [docs/alert-rules.md](docs/alert-rules.md) for full details.

---

## Webhook payload

```json
{
  "label":            "My Escrow Contract",
  "contract_id":      "CAAA...",
  "network":          "testnet",
  "rule_type":        "LargeTransfer",
  "rule_triggered":   "LargeTransfer(>=10000XLM)",
  "transaction_hash": "abc123...",
  "function_name":    "transfer",
  "function_names":   ["transfer"],
  "amount_xlm":       15000,
  "amount_stroops":   150000000000,
  "fee_charged_stroops": 50000,
  "operation_count":  2,
  "memo_type":        "text",
  "memo":             "order-1234",
  "timestamp":        1705316096,
  "timestamp_iso":    "2024-01-15T12:00:00Z",
  "horizon_link":     "https://horizon-testnet.stellar.org/transactions/abc123...",
  "explorer_link":    "https://stellar.expert/explorer/testnet/tx/abc123...",
  "ledger_sequence":  12345678,
  "source_account":   "GABC...",
  "tags":             { "team": "payments", "env": "prod" },
  "suppressed_since_last": { "AnyTransaction": 2 }
}
```

> **Note:** `tags` is optional and is **omitted entirely** from the JSON body when the
> contract has no `tags` configured, so existing receivers are unaffected. When present it
> is a JSON object mapping string keys to string values, copied from the contract's
> `tags` config and useful for routing and filtering in downstream systems.

> **Note:** `suppressed_since_last` is likewise omitted entirely unless alerts for the same
> contract were suppressed (per-cycle cap or rule cooldown) since the previous delivery.
> When present, it maps each suppressed rule type to the number of suppressed alerts, is
> attached only to the first payload delivered afterwards, and is reset by that delivery —
> so receivers can restore alert-continuity trends without re-delivering suppressed
> payloads. Set `include_suppressed_annotations = false` in the config to omit it entirely.

**Webhook headers:**
- `Content-Type: application/json`
- `Content-Length: <length of JSON body in bytes>`
- `X-TxWatch-Version: <package version>`
- `X-TxWatch-Idempotency-Key: {contract_id}:{transaction_hash}:{rule_type}` (unique key per contract, transaction, and rule; see [Batched webhook payload](#batched-webhook-payload) for the batch key format)
- `X-TxWatch-Signature: sha256=<hmac>` (optional, only when `webhook_secret` is configured — HMAC-SHA256 of the **uncompressed** UTF-8 JSON body)
- `Content-Encoding: gzip` (optional, only when `webhook_compress = true` — the body is gzip-compressed on the wire, but the signature still covers the uncompressed JSON bytes)

### Batched webhook payload (`batch_alerts_per_tx = true`)

When `batch_alerts_per_tx = true` and one or more rules match the same transaction, TxWatch
sends **one** HTTP POST containing every matching rule payload inside `rules_triggered`:

```json
{
  "transaction_hash": "abc123...",
  "contract_id":      "CABC...",
  "network":          "testnet",
  "rule_count":       2,
  "tags":             { "team": "payments", "env": "prod" },
  "rule_names":       ["LargeTransfer(>=10000XLM)", "Escrow drain watch: AdminFunctionCalled([drain])"],
  "rules_triggered": [
    {
      "label":          "My Escrow Contract",
      "contract_id":    "CABC...",
      "contract_type":  "soroban",
      "network":        "testnet",
      "rule_type":      "LargeTransfer",
      "rule_name":      null,
      "rule_triggered": "LargeTransfer(>=10000XLM)",
      "transaction_hash": "abc123..."
    },
    {
      "label":          "My Escrow Contract",
      "contract_id":    "CABC...",
      "contract_type":  "soroban",
      "network":        "testnet",
      "rule_type":      "AdminFunctionCalled",
      "rule_name":      "Escrow drain watch",
      "rule_triggered": "Escrow drain watch: AdminFunctionCalled([drain])",
      "transaction_hash": "abc123..."
    }
  ]
}
```

**Batched webhook headers:**
- `Content-Type: application/json`
- `X-TxWatch-Version: <package version>`
- `X-TxWatch-Batched: true`
- `X-TxWatch-Idempotency-Key: {contract_id}:{transaction_hash}:batch[{rule_count}:{rules_hash}]` — deterministic transaction-scoped key where `rules_hash` is the first 12 hex characters of SHA-256 over the sorted, NUL-separated member `rule_type` values. Always distinct from any single-rule key, and identical across retries of the same batch.
- `X-TxWatch-Signature: sha256=<hmac>` (optional, only when `webhook_secret` is configured — HMAC-SHA256 over the **entire** uncompressed UTF-8 batched JSON body)
- `X-TxWatch-Cycle-Id: <cycle_id>` (optional, when poll-cycle correlation is active)

> **Security Note:** Webhook receivers must use constant-time comparison (e.g. `hmac.compare_digest` in Python or `crypto.timingSafeEqual` in Node.js) when validating `X-TxWatch-Signature` to protect against timing attacks. Naive equality (`==`) leaks timing information.

> **Local rehearsal:** To exercise signatures and gzip compression end to end, run
> `docker compose --profile signed up --build` — see
> [Signed and gzip-compressed receiver profile](#signed-and-gzip-compressed-receiver-profile).

**Fields:**

<!-- BEGIN GENERATED: payload-fields (run `make docs` to regenerate; do not edit by hand) -->
| Field | Type | Always present | Description |
|---|---|---|---|
| `label` | string | yes | Human-readable contract label from config |
| `contract_id` | string | yes | Stellar contract address (`C…`) that was monitored |
| `network` | string | yes | Network the contract lives on (`mainnet`, `testnet`, or `futurenet`) |
| `rule_type` | string | yes | Variant name of the `AlertRule` that matched (e.g. `LargeTransfer`) |
| `rule_name` | string \| null | yes | Optional human-readable `name` configured on the rule, or `null` when unset |
| `rule_triggered` | string | yes | Human-readable description of the matched rule and its parameters |
| `transaction_hash` | string | yes | Horizon transaction hash |
| `function_name` | string \| null | yes | Soroban function invoked by the transaction, or `null` when not a contract call |
| `function_names` | string[] | yes | All function names extracted from the transaction's operations (empty array when none) |
| `amount_xlm` | number \| null | yes | Payment amount in XLM, or `null` when the transaction carries no payment |
| `amount_stroops` | integer \| null | yes | Payment amount in stroops, or `null` when the transaction carries no payment |
| `fee_charged_stroops` | integer | yes | Fee charged for the transaction, in stroops |
| `operation_count` | integer | yes | Number of operations in the transaction |
| `memo_type` | string \| null | yes | Horizon memo type (`text`, `id`, `hash`, `return`), or `null` when the transaction has no memo |
| `memo` | string \| null | yes | Memo value, or `null` when the transaction has no memo |
| `timestamp` | integer | yes | Transaction close time as a Unix timestamp (seconds) |
| `timestamp_iso` | string | yes | Transaction close time as an RFC 3339 UTC timestamp |
| `horizon_link` | string | yes | Horizon REST API URL for the transaction |
| `explorer_link` | string | yes | Stellar Expert web UI URL for the transaction |
| `ledger_sequence` | integer | yes | Ledger sequence number the transaction was included in |
| `source_account` | string | yes | Stellar account (`G…`) that submitted the transaction |
| `tags` | object | no | Contract tags copied from config; omitted entirely when the contract has no tags |
<!-- END GENERATED: payload-fields -->

> **`horizon_link` vs `explorer_link`**: `horizon_link` points to the Horizon REST API endpoint and returns raw JSON — useful for programmatic access. `explorer_link` points to the [Stellar Expert](https://stellar.expert) web UI — useful for human inspection. Both are always present for every alert regardless of rule type.

### Payload changelog

The webhook payload evolves over time. This table records the version in which each field was
introduced so integrators can handle version differences. The payload version is also sent in the
`X-TxWatch-Version` header.

<!-- BEGIN GENERATED: payload-changelog (run `make docs` to regenerate; do not edit by hand) -->
<!-- END GENERATED: payload-changelog -->

**Compatibility policy:**

- **New optional fields** are added in minor releases without breaking changes. Receivers must
  tolerate unknown fields and treat newly added fields as optional (they may be absent in payloads
  from older versions).
- **Removed or renamed fields** require a **major version bump**. Receivers should not rely on a
  field being present unless it is documented as always present.
- Existing fields keep their meaning and type across minor releases.

---

## Webhook receiver ack contract (optional)

Receivers that assign their own incident or correlation ids can echo them back to TxWatch so
they are persisted alongside delivery results (logs, dead-letter records, and SSE delivery
events) for later correlation. This is strictly opt-in: if a receiver returns no ack, TxWatch
behaviour and payload fields are unchanged.

- **Preferred:** response header `X-TxWatch-Receiver-Id: <id>` on a 2xx response.
- **Alternative:** a small JSON body field `{"receiver_id": "<id>"}` on a 2xx response.
- **Size limits:** the id is capped at 256 bytes (longer values are truncated); response bodies
  are only read up to `MAX_RESPONSE_BODY_BYTES` (4 KiB), so ack parsing is bounded and safe.
- **Header takes precedence** over the JSON body field when both are present.

---

## Verifying webhook signatures

When `webhook_secret` is configured, TxWatch sends an `X-TxWatch-Signature` header of the form
`sha256=<hmac>`. The signature is computed as:

```
hex(HMAC-SHA256(uncompressed_body_bytes, secret))
```

where `uncompressed_body_bytes` is the **raw UTF-8 JSON request body** — the signature covers the
raw bytes, **not** a canonicalized or re-serialized form. Do not parse and re-encode the JSON before
verifying, as that will change the bytes and invalidate the signature. Compare the computed hex
digest against the value after `sha256=` using a **constant-time comparison**.

**Signing contract (gzip):** the signature is always computed over the **uncompressed** JSON body,
even when `webhook_compress = true` sends the body gzip-compressed with `Content-Encoding: gzip`.
Receivers **must** check for `Content-Encoding: gzip`, decompress the request body first, and then
verify the HMAC-SHA256 signature against the decompressed bytes. Verifying the signature over the
compressed bytes you received on the wire will always fail when compression is enabled.

> **Example receivers:** `examples/webhook-receiver-node/server.js` and
> `examples/webhook-receiver-python/main.py` implement this decompress-then-verify order and can be
> used as reference implementations.

> **Local rehearsal:** The `--profile signed` Compose stack wires a verifying, gzip-aware receiver
> for this contract — see
> [Signed and gzip-compressed receiver profile](#signed-and-gzip-compressed-receiver-profile).

### Node.js

```js
const crypto = require("crypto");
const zlib = require("zlib");

function verifyTxWatchSignature(uncompressedBody, secret, signatureHeader) {
  // uncompressedBody must be the raw JSON body bytes (Buffer), not parsed JSON.
  const expected =
    "sha256=" +
    crypto.createHmac("sha256", secret).update(uncompressedBody).digest("hex");

  const a = Buffer.from(expected);
  const b = Buffer.from(signatureHeader || "");
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

// Express example (must use a raw body parser for this route):
// app.post("/webhook", express.raw({ type: "application/json" }), (req, res) => {
//   // Decompress first when Content-Encoding: gzip is present.
//   const body =
//     req.get("Content-Encoding") === "gzip" ? zlib.gunzipSync(req.body) : req.body;
//   const ok = verifyTxWatchSignature(body, process.env.TXWATCH_SECRET, req.get("X-TxWatch-Signature"));
//   if (!ok) return res.status(401).send("invalid signature");
//   const payload = JSON.parse(body.toString("utf8"));
//   res.sendStatus(200);
// });
```

### Python

```python
import gzip
import hashlib
import hmac

def verify_txwatch_signature(uncompressed_body: bytes, secret: str, signature_header: str) -> bool:
    # uncompressed_body must be the raw JSON body bytes, not parsed JSON.
    expected = "sha256=" + hmac.new(
        secret.encode("utf-8"), uncompressed_body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature_header or "")

# Flask example:
# @app.post("/webhook")
# def webhook():
#     raw_body = request.get_data()  # raw bytes as received on the wire
#     # Decompress first when Content-Encoding: gzip is present.
#     if request.headers.get("Content-Encoding") == "gzip":
#         raw_body = gzip.decompress(raw_body)
#     if not verify_txwatch_signature(raw_body, os.environ["TXWATCH_SECRET"],
#                                     request.headers.get("X-TxWatch-Signature")):
#         return "invalid signature", 401
#     payload = json.loads(raw_body)
#     return "", 200
```

### Go

```go
package main

import (
	"compress/gzip"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
)

func verifyTxWatchSignature(uncompressedBody []byte, secret, signatureHeader string) bool {
	// uncompressedBody must be the raw JSON body bytes, not a decoded struct.
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(uncompressedBody)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(signatureHeader))
}

// net/http example:
// func webhook(w http.ResponseWriter, r *http.Request) {
//     rawBody, _ := io.ReadAll(r.Body)
//     // Decompress first when Content-Encoding: gzip is present.
//     if r.Header.Get("Content-Encoding") == "gzip" {
//         gz, err := gzip.NewReader(bytes.NewReader(rawBody))
//         if err != nil {
//             http.Error(w, "invalid gzip body", http.StatusBadRequest)
//             return
//         }
//         defer gz.Close()
//         rawBody, _ = io.ReadAll(gz)
//     }
//     if !verifyTxWatchSignature(rawBody, os.Getenv("TXWATCH_SECRET"),
//         r.Header.Get("X-TxWatch-Signature")) {
//         http.Error(w, "invalid signature", http.StatusUnauthorized)
//         return
//     }
//     // ... handle rawBody ...
// }
```

---

## Architecture

```
txwatch (cli binary)
  │
  ├── txwatch-config      TOML parsing · contract ID validation · rule validation
  │
  └── txwatch-poller      Horizon polling loop · cursor tracking · op enrichment
        │
        ├── txwatch-rules     AlertRule evaluation · AlertPayload construction
        │
        └── txwatch-notifier  Webhook POST · 3-attempt exponential backoff · tracing logs
```

### Crate responsibilities

| Crate | Responsibility |
|---|---|
| `txwatch-config` | Parse `config.toml` into typed structs; validate all fields |
| `txwatch-rules` | Pure rule evaluation — no I/O, fully unit-testable |
| `txwatch-notifier` | HTTP webhook delivery with retry; timestamped structured logs |
| `txwatch-poller` | Horizon REST client; cursor map; per-transaction error isolation |
| `txwatch` (cli) | `clap` binary; tracing init; subcommand dispatch |

---

## Tracing and observability

TxWatch uses `tracing` spans to correlate work across each poll cycle and webhook delivery.
- `txwatch-poller::poll_contract` is instrumented with `contract`, `contract_id`, `network`, and `cycle_id` fields.
- `txwatch-poller::fetch_soroban_details` is instrumented with the transaction hash and `cycle_id`.
- `txwatch-notifier::send_webhook` creates a span with `contract`, `rule`, and `cycle_id` fields before sending the webhook request.

The `cycle_id` ties a single fired alert from Horizon fetch through rule evaluation to
webhook delivery and SSE emission; it is also echoed to receivers in the
`X-TxWatch-Cycle-Id` header (see [Cycle correlation id](#cycle-correlation-id)).

Set `RUST_LOG=info` or a more specific filter to view structured tracing output in the CLI.

### Prometheus metrics (optional)

Build with the `metrics` feature to expose Prometheus counters and an HTTP `/metrics` endpoint:

```bash
cargo build -p txwatch-poller --features metrics
```

Counters registered:

| Counter | Description |
|---|---|
| `txwatch_transactions_total` | Total Stellar transactions processed across all watched contracts |
| `txwatch_transactions_per_contract` | Transactions processed, labelled by `contract`. Use it to find high-activity contracts. |
| `txwatch_alerts_total` | Total alert payloads sent (rules matched) |
| `txwatch_webhook_failures_total` | Permanent webhook delivery failures (after all retries), labelled by `reason`: `connect`, `timeout`, `http_5xx`, `http_4xx`, `redirect`, `unknown`. The label set is fixed, so cardinality is bounded at six series. |
| `txwatch_webhook_retry_attempts_total` | Failed webhook delivery attempts, including attempts that a later retry turned into an eventual success. Use it together with the labelled failure counter to tune `MAX_RETRIES` and `Retry-After` handling. |
| `txwatch_enrichment_errors_total` | Transactions skipped because enrichment failed (e.g. an unparseable `created_at`). The cursor still advances past them, so they are not retried. |
| `txwatch_enrichment_fallback_total` | Transactions enriched through the separate `/operations` fetch fallback instead of the inline `join=operations` payload, labelled by `reason`: `no_inline_ops` (Horizon returned no inline operations — expected on older Horizon versions) or `empty_ops` (the joined operations array was present but empty — expected on partial pages). Each fallback costs one extra Horizon request per affected transaction. |
| `txwatch_config_reload_total` | Total config loads and reloads (starts at 1 at startup; hot-reload support #227) |
| `txwatch_config_reload_errors_total` | Total hot-reloads rejected because the new config failed to parse or validate (previous config stays active) |
| `txwatch_sse_clients_connected` | Gauge of currently connected SSE `/stream` clients; rises on connect and falls on disconnect. |
| `txwatch_sse_events_sent_total` | Total SSE events pushed to clients, labelled by `event` (e.g. `alert`). |
| `txwatch_sse_replayed_events_total` | Total SSE events replayed from the replay buffer in response to a client's `Last-Event-ID` header. |

Gauges registered (refreshed at startup and on each config reload):

| Gauge | Labels | Description |
|---|---|---|
| `txwatch_contracts_active` | `state` (`enabled` \| `disabled`) | Number of configured contracts in each state. Use it to trend capacity toward `MAX_CONTRACTS`. |
| `txwatch_contracts_watched` | `network` (`mainnet` \| `testnet` \| `futurenet`) | Number of watched (enabled) contracts per network. Detects network mix drift after reloads. |
| `txwatch_cursor_persist_lag_txs` | `contract` | Distance (in paging tokens / transactions) between the newest in-memory cursor and the value last flushed to `cursor_file`. Resets to 0 on each flush. A growing value indicates debounce misconfiguration or stalled persistence. |

Label cardinality is bounded: `state` and `network` are fixed enums, and `contract` is bounded
by `MAX_CONTRACTS`.

Example capacity alert (fires at 80% of `MAX_CONTRACTS`):

```yaml
- alert: TxWatchContractCapacityHigh
  expr: sum(txwatch_contracts_active) >= 0.8 * <MAX_CONTRACTS>
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "TxWatch contract count approaching MAX_CONTRACTS"
```

Suggested cursor persistence lag alert (tune to your flush cadence):

```yaml
- alert: TxWatchCursorPersistLagHigh
  expr: max by (contract) (txwatch_cursor_persist_lag_txs) > 100
  for: 2m
  labels:
    severity: warning
  annotations:
    summary: "Cursor persistence lag exceeds 100 transactions for {{ $labels.contract }}"
```

The `txwatch_webhook_latency_ms` histogram records each regular or batched HTTP attempt
from request send until response headers arrive (or a transport error occurs). Retries are
observed separately; retry backoff and response-body reading are excluded.

The 60-second summary log additionally reports `enrichment_fallback_interval` and
`enrichment_fallback_ratio` (separate `/operations` fallback fetches per transaction
processed in the interval), so request-budget tuning does not require debug logging.

To start the `/metrics` endpoint, call `txwatch_poller::serve_metrics(addr)` before `run_with`.
The endpoint serves the standard Prometheus text exposition format and can be scraped by any
Prometheus-compatible monitoring stack (Prometheus, Grafana Agent, VictoriaMetrics, etc.).

Example scrape config:

```yaml
scrape_configs:
  - job_name: txwatch
    static_configs:
      - targets: ['localhost:9090']
```

---

## How a transaction flows through TxWatch

```
1. Poller wakes up (every poll_interval_seconds)
2. For each contract:
   a. GET /accounts/{contract_id}/transactions?cursor={last_seen}&order=asc
      → on 410 Gone (cursor expired): log a warning, reset cursor to "now", skip this cycle
   b. For each new transaction:
      i.  Advance cursor (even if enrichment fails)
      ii. GET /transactions/{hash}/operations
          → extract function_name from invoke_host_function ops
          → extract amount_stroops from payment ops
      iii. Build EnrichedTransaction
      iv.  Evaluate all AlertRules → Vec<AlertPayload>
      v.   POST each AlertPayload to webhook_url (retry up to 3×)
```

### Log Sampling for Idle Poll Cycles
To prevent noisy log output during extended idle periods, TxWatch samples `debug!` log emissions for contracts with no new transactions: the first idle cycle logs immediately, and subsequent consecutive idle cycles log once every 60 cycles (or upon new transactions).

---

## Stellar testnet resources

| Resource | URL |
|---|---|
| Testnet Horizon | https://horizon-testnet.stellar.org |
| Stellar Expert (testnet) | https://stellar.expert/explorer/testnet |
| Stellar Laboratory | https://laboratory.stellar.org |
| Friendbot (fund testnet accounts) | https://friendbot.stellar.org |
| Soroban docs | https://developers.stellar.org/docs/smart-contracts |

---

## Sister repos

| Repo | Description |
|---|---|
| [stellar-txwatch-web](https://github.com/Veritas-Vaults-Network/stellar-txwatch-web) | Web dashboard for alert history and contract management |
| [stellar-txwatch-contracts](https://github.com/Veritas-Vaults-Network/stellar-txwatch-contracts) | Example Soroban contracts to monitor with TxWatch |

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Security

Please do **not** open a public issue for security vulnerabilities. See
[SECURITY.md](SECURITY.md) for supported versions, the responsible-disclosure
process, and expected response timelines.

## License

MIT

## Handsoff notes

<!-- handsoff-issue-649 -->
- #649: golden payload fixtures live in `crates/rules/tests/fixtures/` (one per `AlertRule` variant, covering null and populated optional fields). `scripts/check_payload_docs.py` cross-checks the fixture key sets against the `payload-fields` table above; run it (and the fixture diff test) locally before touching either side.

<!-- handsoff-issue-336 -->
- #336: bug: rejects_poll_interval_too_low test creates AppConfig without cursor_file field — compilation error

<!-- handsoff-issue-576 -->
- #576: test: add test for format_xlm helper function

<!-- handsoff-issue-567 -->
- #567: feat: add network field to startup log
