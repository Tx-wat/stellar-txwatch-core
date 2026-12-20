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

### Receiver triage from the terminal failure log

When all attempts fail, the final failure log line carries the realized timing
evidence for the delivery:

- `attempt_deltas_ms`: milliseconds between consecutive attempt start times,
  in order. The array is capped at the last 16 deltas; if more attempts were
  made, only the most recent 16 are logged.
- `retry_after_ms`: any `Retry-After` values honoured during the delivery, in
  the order they were applied (empty when none were honoured).
- `classification`: the final failure reason label (for example a timeout,
  connection error, or non-retryable status class), matching the reason used
  in the attempt logs.

Use these fields to separate sender-side backoff from receiver-side stalls:

- Deltas that match the configured backoff schedule (or the honoured
  `Retry-After` values) indicate TxWatch was waiting on its own schedule; the
  receiver was not slow to respond, it was failing or rate limiting.
- Deltas much larger than the configured backoff, or a large gap before the
  final attempt, indicate the receiver stalled: the request was in flight for
  a long time before timing out. Check receiver latency, load and timeouts.
- A `retry_after_ms` value far above the configured backoff means the receiver
  asked TxWatch to slow down; treat it as receiver-side rate limiting rather
  than a sender problem.

## SSE operations

The SSE endpoint is served on the operational listener (`--ops-addr`, default
`127.0.0.1:9090`; the legacy `--stream-addr` flag starts a separate listener).
It is unauthenticated, so keep the listener on a private interface or loopback.

### Health check

Tail the stream from a shell and confirm the connection stays open and that
keepalive comments arrive on the configured interval:

```sh
curl -N -sS http://127.0.0.1:9090/stream
```

Expected output: an initial `: connected` comment, then periodic keepalive
comments (default every 15 seconds, controlled by `stream_keepalive_seconds`):

```
: connected
: keepalive
: keepalive
```

When an alert is emitted, an event block follows with an `id:` line (the
idempotency key), an `event:` line and a `data:` line containing the same JSON
payload a webhook would receive:

```
id: 0xabc...:42
event: alert
data: {"contract":"C...","tx_hash":"...","rule":"..."}
```

If no keepalive arrives within twice `stream_keepalive_seconds`, treat the
connection as stalled: check the process is running, the listener is bound to
the expected address, and no proxy is buffering the response (disable proxy
buffering for `/stream`).

### Reconnecting clients

Clients should send `Last-Event-ID` when reconnecting so they can resume from
the last event they processed:

```sh
curl -N -sS -H 'Last-Event-ID: 0xabc...:42' http://127.0.0.1:9090/stream
```

The stream is read-only and does not replay history; a client that reconnects
without a `Last-Event-ID` only receives events emitted after it connected.
Reconcile gaps against the delivery log using the idempotency key.

### Local docker-compose check

```sh
docker compose up -d
docker compose exec txwatch curl -N -sS http://127.0.0.1:9090/stream
```

Expected: the `: connected` comment and keepalive comments every
`stream_keepalive_seconds`. Stop the tail with Ctrl-C; the server logs the
client disconnect and continues serving.

## Auth failures and stream token rotation

### Symptoms

- Clients receive `401 Unauthorized` or `403 Forbidden` from `/stream` or
  `/metrics`.
- Receiver logs show signature validation failures after a secret change.
- A reverse proxy in front of `--ops-addr` rejects requests with a missing or
  expired bearer token.

### Diagnostics

Confirm the listener and the token currently in use:

```sh
curl -i -sS http://127.0.0.1:9090/stream | head -n 5
```

Expected when the listener is reachable: `HTTP/1.1 200 OK` and
`Content-Type: text/event-stream`. A `401` from a proxy means the proxy's token
check failed, not TxWatch. Check the configured token without printing it:

```sh
grep -n 'stream_token' /etc/txwatch/config.toml | sed 's/=.*/= <redacted>/'
```

If the token is supplied through the environment (`TXWATCH_STREAM_TOKEN`),
confirm it is set in the service unit and not only in your shell:

```sh
systemctl show txwatch -p Environment | grep -c TXWATCH_STREAM_TOKEN
```

Expected: `1`. A `0` means the service is running without the token.

### Rotation procedure

1. Generate a new token and store it in your secret manager; do not paste it
   into tickets or logs.
2. Add the new token alongside the old one where the proxy or client accepts a
   list, so both are valid during the overlap.
3. Update `stream_token` (or `TXWATCH_STREAM_TOKEN`) in a copy of the config and
   validate it: `txwatch --config /path/to/copy.toml validate`.
4. Replace the active config atomically and confirm the reload log line
   (`config reloaded`). If the token is set through the environment, restart
   the service instead.
5. Reconnect clients with the new token and confirm `: connected` on `/stream`.
6. Remove the old token from the proxy/client allow-list and from the secret
   manager.

If a token is suspected leaked, rotate immediately and restrict `--ops-addr`
to loopback or a private network until the new token is deployed.

## Dead-letter inspection and replay

> Applies once the dead-letter file feature is implemented. Until then,
> failed deliveries are only visible in the delivery log and the terminal
> failure log line described above.

### Locating the dead-letter file

The dead-letter file path is configured with `dead_letter_path` (see
`config/example.toml` and `docs/configuration.md`). Confirm the effective path:

```sh
grep -n 'dead_letter_path' /etc/txwatch/config.toml
```

Expected: a single `dead_letter_path = "/var/lib/txwatch/dead-letter.jsonl"` line.
Check the file exists and is growing when deliveries fail:

```sh
ls -l /var/lib/txwatch/dead-letter.jsonl
wc -l /var/lib/txwatch/dead-letter.jsonl
```

### Inspecting entries

Each line is one JSON object with the contract, transaction hash, idempotency
key, final HTTP status and classification:

```sh
tail -n 5 /var/lib/txwatch/dead-letter.jsonl | jq '{contract, tx_hash, idempotency_key, status, classification}'
```

Expected output (one object per line):

```json
{"contract":"C...","tx_hash":"...","idempotency_key":"...","status":503,"classification":"retryable_status"}
```

Filter to a single contract while triaging:

```sh
jq -c 'select(.contract == "C...")' /var/lib/txwatch/dead-letter.jsonl | tail -n 20
```

### Replay procedure

1. Fix the receiver first (DNS, TLS, credentials, capacity) and confirm with a
   manual `curl` to the webhook URL that it returns 2xx.
2. Copy the dead-letter file to a scratch path so the replay can be repeated:
   `cp /var/lib/txwatch/dead-letter.jsonl /tmp/dead-letter.replay.jsonl`.
3. Replay against a test receiver before production, using the idempotency key
   to deduplicate:
   `txwatch replay --dead-letter /tmp/dead-letter.replay.jsonl --config /etc/txwatch/config.toml --dry-run`
4. Review the dry-run output (expected: one line per entry with the target URL
   and `would replay`), then run without `--dry-run`.
5. Confirm the receiver accepted the entries and that the delivery log shows
   2xx for the replayed idempotency keys. Do not delete the dead-letter file
   until the replay is verified; archive it instead.

## Compression-related receiver errors

When `webhook_compress = true`, TxWatch sends request bodies compressed
(`Content-Encoding: gzip`). Receivers that do not decompress will fail in one
of two ways.

### 415 Unsupported Media Type

Symptom: the delivery log shows `415` and the receiver reports an unsupported
`Content-Encoding`. Either enable gzip decompression in the receiver or set
`webhook_compress = false` for that contract and reload the config. Confirm
with:

```sh
curl -i -sS -X POST -H 'Content-Encoding: gzip' --data-binary @payload.gz https://receiver.example/hook
```

Expected after the fix: `HTTP/1.1 200 OK`.

### Invalid signature

Symptom: the receiver returns `401` with a signature mismatch, but the secret
is correct. The signature is computed over the compressed bytes as sent; a
receiver that decompresses before verifying, or verifies the decompressed body,
will compute a different digest. Verify the signature over the raw request body
before decompression, or disable compression for that contract. Check the
configured secret name without printing its value:

```sh
grep -n 'webhook_secret' /etc/txwatch/config.toml | sed 's/=.*/= <redacted>/'
```

Expected: the secret reference matches what the receiver uses. If both sides
agree on the secret and the receiver still rejects, confirm the receiver is
hashing the raw body and not the decompressed payload.
=======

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
=======

1. Edit a copy of the active TOML and run `txwatch --config /path/to/copy.toml validate`.
   Run it with the same environment variables as the service.
2. Replace the active file atomically in the same directory. TxWatch watches
   the directory and reloads after the change.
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
=======
