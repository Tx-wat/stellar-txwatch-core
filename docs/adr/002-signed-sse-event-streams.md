# ADR 002: Signed SSE event stream

Date: 2025
Status: Accepted (Issue #728)

## Context

The `/stream` SSE endpoint delivers alert payloads and delivery-status events as JSON
`data:` frames gated by an optional bearer token. Dashboards frequently consume the stream
through intermediary proxies or relays, so the bearer token only authenticates the
transport connection; individual events carry no integrity or authenticity proof. Webhook
receivers already get per-request authenticity via `X-TxWatch-Signature`
(HMAC-SHA256 over the raw, uncompressed request body).

## Decision

Add an opt-in per-event signature that reuses the notifier's HMAC computation and secret
semantics, embedded in the event envelope rather than an HTTP header (SSE has no
per-event headers):

- When the CLI runs with `--stream-signing-secret <SECRET>` (or
  `TXWATCH_STREAM_SIGNING_SECRET`), each emitted envelope — alert events and
  `delivery:success` / `delivery:failed` events — additionally carries:
  - `signature`: `sha256=<hex>`, the HMAC-SHA256 of the serialized **unsigned**
    envelope, computed with the same helper and `sha256=<hex>` form as webhook
    signatures.
  - `signed_fields`: the envelope keys covered by the signature.
- Alert envelopes wrap the alert payload as before (`idempotency_key`, `data`), so the
  signature covers exactly those fields.
- Without the secret, the stream stays unsigned — the default and previous behaviour,
  including the absence of any new fields.

## Receiver verification steps

1. Parse the `data:` line of the event as a JSON object.
2. Read `signed_fields` and rebuild an object containing only those fields, copying their
   values from the received envelope (this excludes `signature` and `signed_fields`
   themselves).
3. Serialize that rebuilt object with a deterministic JSON serializer (TxWatch uses
   `serde_json`, which orders object keys lexicographically).
4. Compute HMAC-SHA256 of those bytes with the shared secret and hex-encode it as
   `sha256=<hex>`.
5. Compare the computed value with the envelope's `signature` using a **constant-time**
   comparison — e.g. `hmac.compare_digest` in Python or `crypto.timingSafeEqual` in
   Node.js — mirroring the documented webhook verification contract in
   `docs/configuration.md`.

Any mutation of a byte covered by `signed_fields` (the alert payload, the idempotency
key, delivery status fields) changes the serialized unsigned envelope and therefore
invalidates the signature; removing a covered field also breaks verification because the
rebuilt object no longer matches the signed field set.

## Dashboard integration notes

- Treat `signature`/`signed_fields` as optional: streams without signing configured
  never emit them.
- Verify before persisting or reacting to an event; drop events that fail verification.
- Keep the signing secret distinct from the bearer token: the token gates connection
  access, the secret proves event authenticity after transport (proxy/relay) hops.

## Consequences

- Consumers behind proxies can verify event integrity independently of transport.
- The signature scheme, secret handling, and uncompressed-body contract stay shared with
  webhook signatures, so receivers reuse one verification routine.
- Unsigned mode remains the default and its wire format is unchanged.
