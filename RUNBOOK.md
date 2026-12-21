# TxWatch operations runbook

## Expired Horizon cursor (410 Gone)

Look for the contract label and the expired cursor in the warning log. TxWatch
resets the cursor to `now` and resumes on the next poll. Events between the old
cursor and the new position can be missed. Record the affected contract and
time range, then reconcile against a Horizon endpoint that still retains the
history or an archival source. If replaying, use a separate cursor file and a
test webhook receiver first to avoid duplicate production alerts.

## Webhook delivery failures

Check the delivery log for the HTTP status, contract and transaction hash.
Verify DNS, TLS trust, receiver health, timeouts and credentials. A 401 or 403
usually calls for checking the receiver's credentials or signature validation.
TxWatch treats 2xx as success, does not follow redirects, and makes at most
three attempts with backoff for retryable failures. Failed webhook attempts do
not rewind the Horizon cursor. Reconcile missed alerts separately, using the
idempotency key to deduplicate any replay.

By default, TxWatch rejects webhook hostnames that resolve to loopback,
private, link-local, or other non-public addresses and pins resolved addresses
when building its HTTP client. DNS checks run at startup and when a reload
candidate is validated. To intentionally deliver to an internal receiver, set
`allow_internal_webhook_urls = true` globally or for that contract; this
disables the private-address check and should be limited to trusted networks.
Custom webhook header values reject all control characters to prevent
CRLF/header injection.

## Container healthcheck

The default `txwatch healthcheck` verifies PID 1. If this deployment enables
the metrics or SSE listener, also supply its container-local loopback address:

```bash
txwatch healthcheck \
  --metrics-addr 127.0.0.1:9100 \
  --stream-addr 127.0.0.1:8088
```

The equivalent `TXWATCH_HEALTHCHECK_METRICS_ADDR` and
`TXWATCH_HEALTHCHECK_STREAM_ADDR` environment variables are supported by the
Docker `HEALTHCHECK` invocation. The probe makes a short local TCP/HTTP request
only; non-loopback addresses are rejected. `/metrics` must return HTTP 200.
`/stream` may return 200 or an authorization response (401/403) when
authentication is enabled.

## Horizon rate limiting (429)

Check the contract and backoff duration in the warning log. TxWatch waits for
the numeric `Retry-After` value, or five seconds if it is absent or invalid.
If rate limits persist, increase `poll_interval_seconds`, reduce shared
traffic, or switch to an endpoint with a larger quota. Check that each contract
is catching up after the change.

## Partial page-processing failures (recovery window)

TxWatch collects all pages of a poll cycle before processing any transaction,
while the cursor advances per transaction as each one is processed. A failure
mid-batch therefore leaves a recovery window:

- **Cursor state after failure.** The in-memory cursor stays at the last
  transaction that was actually processed. Transactions on pages that were
  fetched but not yet processed are not cursor-recorded.
- **Retry behaviour.** On the next poll the cycle restarts from the recorded
  cursor, so the continuation pages are re-fetched and their transactions are
  processed again. Transactions from pages that were already processed before
  the failure are not re-fetched.
- **Duplicate window.** A failure on page 2 or later (fetch, enrichment, or
  webhook delivery mid-page) means transactions on the failed page may be
  processed twice after recovery. Deduplicate alerts using the idempotency key
  and reconcile against the delivery log.
- **Skip window.** If the process crashes after the cursor is persisted but
  before the transaction's webhook is delivered, that transaction is not
  re-processed on restart. Reconcile missed alerts separately, as with webhook
  delivery failures.

This is a known interim behaviour. Incremental per-page processing (advance
and process each page before fetching the continuation page) removes the
duplicate window; until it is fully rolled out, treat any mid-batch failure as
a potential source of duplicate alerts and check the delivery log for the
affected contract and time range.

## Config reload

1. Edit a copy of the active TOML and run `txwatch --config /path/to/copy.toml validate`.
   Run it with the same environment variables as the service.
2. Replace the active file atomically in the same directory. TxWatch watches
   the directory and reloads after the change. If `contracts_dir` is set, the
   fragment directory is watched as well: adding, editing or removing any
   `*.toml` fragment triggers a debounced aggregate reload, and fragments are
   applied in sorted order after the main file's inline contracts.
3. Look for `config reloaded` or inspect `txwatch_config_reload_total`. If the
   reload fails, TxWatch logs the error and keeps the previous config.
4. Fix the candidate file and repeat. If the file watcher is disabled, restart
   the service with the validated config and its existing cursor file.

A process environment change needs a restart. Restrict permissions on config
files that contain webhook credentials and avoid including header values in
incident reports.

To supply an API key, add a header map to the relevant contract block:

```toml
webhook_headers = { "X-Api-Key" = "${RECEIVER_API_KEY}" }
```

TxWatch reserves its signing, idempotency and transport headers. Header names
are case-insensitive. For a rule that fires when a function occurs at least
three times in one transaction, configure
`{ type = "FunctionCallCount", function_name = "transfer", min_count = 3 }`.
Function names match case exactly.

## HTTPS-only webhook delivery

Plain-HTTP webhook URLs send alert contents and the HMAC signature over the
wire in cleartext. Production deployments should enable TLS-only delivery:

```toml
require_https_webhooks = true
```

- **Default.** `require_https_webhooks` is off, so `http://` webhook URLs are
  accepted unless you opt in. Enable it for any deployment carrying signed
  payloads, and especially for mainnet contracts.
- **Per-contract override.** A contract block may set
  `webhook_require_https = true` or `webhook_require_https = false`. The
  per-contract value takes precedence over the global flag in both directions:
  `false` permits an `http://` URL on that contract even when the global flag
  is on, and `true` rejects one even when the global flag is off.
- **Remediation.** Validation fails with an error naming the contract and the
  offending scheme. Point the contract's `webhook_url` at an `https://`
  endpoint with a trusted certificate, or terminate TLS at a local reverse
  proxy and use its `https://` address. Only use the per-contract `false`
  override as a documented, temporary exception for a receiver that cannot
  serve TLS yet. After changing the config, validate a copy and reload as
  described in "Config reload" above.

## Operational endpoints

TxWatch exposes its operational endpoints on a single listener configured with
`--ops-addr` (for example `--ops-addr 0.0.0.0:9090`). One port is simpler to
allow through container and network policies than several, and all endpoints
share the same lifecycle and graceful shutdown as the poll loop.

| Path | Purpose | Notes |
| --- | --- | --- |
| `/metrics` | Prometheus metrics scrape | Only served when the binary is built with the metrics feature; otherwise returns 404. |
| `/stream` | Server-Sent Events stream of alerts | Long-lived connection; see below. |
| `/health` | Liveness/readiness probe | Reserved for a future release; not yet served. |

### Auth rules

- `/metrics` and `/stream` are unauthenticated. Bind `--ops-addr` to a private
  interface or loopback and restrict access with network policy or a reverse
  proxy; do not expose the listener to the public internet.
- `/stream` is read-only and emits the same alert payloads as webhooks. Treat
  the port as sensitive: anyone who can reach it can observe alert contents.
- No endpoint accepts credentials or mutates state. Webhook credentials and
  `webhook_headers` are never exposed through the operational listener.

### SSE bearer token (`/stream`)

`/stream` can be protected with an optional bearer token. When a token is
configured, clients must send `Authorization: Bearer <token>`; requests without
a matching token are rejected. The token is compared in constant time and is
never written to logs or error messages.

Set the token with the `TXWATCH_STREAM_TOKEN` environment variable or the
`--stream-token` flag (the flag takes precedence when both are present). Prefer
the environment variable so the value does not appear in process listings or
shell history. Treat the token as a long-lived shared secret: anyone holding it
can read the full alert firehose, including payload contents.

To rotate the token:

1. Generate a new high-entropy token and update the secret store or deployment
   manifest that supplies `TXWATCH_STREAM_TOKEN` (or `--stream-token`).
2. Restart the TxWatch process so it picks up the new value. Rotation requires
   a restart today; there is no live reload.
3. Update every `/stream` client to present the new token and confirm they
   reconnect successfully. Clients still using the old token will be rejected.
4. Revoke the old token in the secret store and confirm it is no longer
   referenced anywhere.

A SIGHUP-triggered reload of the stream token is a possible follow-up, but is
not implemented yet; until then, plan rotations as a restart with a brief
`/stream` reconnect window. Never paste token values into incident reports,
tickets, chat, or logs; refer to them only by name or a short non-reversible
identifier.

### Shutdown behaviour

The operational listener is wired to the same shutdown signal as the poll
loop. On shutdown TxWatch stops accepting new connections, lets in-flight
requests finish (including an SSE write already in progress), and then closes
the socket. Clients should reconnect to `/stream` after a restart and resume
from the last event ID they processed.

### Legacy flags

`--metrics-addr` (metrics listener) and `--stream-addr` (SSE listener) are
deprecated but still supported. They start separate listeners with their own
lifecycles and are marked deprecated in `txwatch --help`. Prefer `--ops-addr`;
do not combine it with the legacy flags in new deployments.
