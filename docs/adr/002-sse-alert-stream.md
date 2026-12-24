# ADR 002: SSE Alert Stream Protocol

- **Status:** Accepted
- **Date:** 2026-01-15
- **Deciders:** Core team
- **Related:** #533, #545, #578, #665

## Context

The server exposes a Server-Sent Events (SSE) stream that pushes alert data frames and delivery outcome notifications to connected clients. The protocol evolved incrementally across several issues:

- **#533** introduced the alert data frame stream.
- **#545** added named `delivery:success` / `delivery:failed` events.
- **#578** added the `idempotency_key` envelope to alert payloads.

The dashboard repository is now building consumers of this stream. Protocol details — auth header form, event taxonomy, delivery guarantees, and future extensions — are currently spread across README fragments. This ADR establishes a single citable contract for both repositories and pre-empts breaking changes when heartbeats and `Last-Event-ID` replay land.

## Scope

This ADR covers the SSE endpoint implemented in `crates/cli/src/stream.rs`:

- The HTTP endpoint that upgrades a request to an SSE stream.
- The event names emitted on that stream and their payload shapes.
- The authentication model for establishing a stream.
- Delivery and backpressure guarantees.
- Client reconnection guidance.

Out of scope: the REST endpoints that produce the underlying alerts, the webhook delivery mechanism itself (only its outcome events are covered), and any future replay/lag events (noted as forward-looking only).

## Event Taxonomy

Every event name currently emitted by `stream.rs`:

| Event name | SSE `event:` field | Payload shape | Notes |
| --- | --- | --- | --- |
| `alert` | *(unnamed / default)* | Alert payload JSON plus an `idempotency_key` envelope | Data frame; see envelope shape below. |
| `delivery:success` | `delivery:success` | `{ "delivery_status": "success", "webhook_id"?: string, "detail"?: string }` | Emitted after a webhook delivery succeeds. |
| `delivery:failed` | `delivery:failed` | `{ "delivery_status": "failed", "webhook_id"?: string, "detail"?: string }` | Emitted after a webhook delivery fails. |

### Envelope shapes

**Alert data frame (`alert`)** — the default (unnamed) SSE message. The `data:` field is a JSON object containing the alert payload plus an `idempotency_key` envelope:

```json
{
  "idempotency_key": "{contract_id}:{transaction_hash}:{rule_type}",
  "...": "alert payload fields"
}
```

The `idempotency_key` is composed as `{contract_id}:{transaction_hash}:{rule_type}` and is stable for a given alert, allowing consumers to deduplicate across reconnects.

**Delivery events (`delivery:success`, `delivery:failed`)** — named SSE events. The `data:` field is a JSON object:

```json
{
  "delivery_status": "success" | "failed",
  "webhook_id": "optional webhook identifier",
  "detail": "optional human-readable detail"
}
```

`webhook_id` and `detail` are optional and may be omitted.

## Auth Model

- Clients authenticate when establishing the SSE connection by supplying a stream token in the request header.
- The header form is the standard `Authorization` header carrying the stream token (e.g. `Authorization: Bearer <stream-token>`).
- The token is validated before the stream is upgraded; an invalid or missing token results in the connection being rejected and no events emitted.
- Tokens are scoped to stream access only and are not reused for other endpoints.

## Delivery and Backpressure Guarantees

- **At-most-once delivery.** Events are broadcast to connected clients on a best-effort basis. A client may miss events if it is slow, disconnected, or if the internal broadcast buffer lags; the server does not guarantee redelivery.
- **Broadcast lag behavior.** The stream is backed by a broadcast channel with a bounded buffer. If a slow consumer falls behind the buffer, the lagging receiver is dropped/reset rather than blocking producers; the client must reconnect and reconcile state (using `idempotency_key` for deduplication).
- **No ordering guarantee across event types.** Alert frames and delivery events are emitted as they occur; consumers should not assume a strict global ordering between `alert` and `delivery:*` events.
- **No persistence.** The stream does not persist events for replay; see reconnection guidance.

## Client Reconnection Guidance

- Clients should treat the stream as ephemeral and reconnect on disconnect using standard SSE reconnect behavior (with backoff).
- On reconnect, clients should reconcile missed state via the REST API and deduplicate alerts using the `idempotency_key` envelope.
- **Forward-looking:** future versions may add periodic heartbeat events (e.g. a comment/keep-alive frame) and support `Last-Event-ID` for resuming from a known event id. Consumers should tolerate unknown event names and ignore unrecognized fields to remain forward-compatible.

## Options Considered

### Option A: SSE (chosen)

- Simple HTTP-based unidirectional push; works through existing proxies and auth headers.
- Native browser `EventSource` support; straightforward client implementation.
- Sufficient for server-to-client alert and delivery notifications.

### Option B: WebSocket (rejected)

- Bidirectional transport is unnecessary; the stream is server-to-client only.
- Adds connection lifecycle, framing, and auth-handshake complexity for no functional gain.
- Harder to proxy and to secure consistently with the existing header-based auth model.

### Option C: Polling endpoint (rejected)

- Simpler to implement but introduces latency and redundant load.
- Requires clients to track cursors and deduplicate; loses the push semantics the dashboard needs.
- Higher request volume and worse freshness for time-sensitive alerts.

## Decision

Adopt SSE as the alert stream protocol, with the event taxonomy, envelope shapes, auth model, and delivery guarantees described above. The unnamed `alert` data frame, `delivery:success`, and `delivery:failed` are the canonical event names. WebSocket and polling are explicitly rejected.

## Consequences

- **Positive:** One citable contract for the server and dashboard repos; clear event taxonomy and envelope shapes; simple client integration.
- **Positive:** Forward-compatible design (unknown events/fields tolerated) eases future heartbeats and `Last-Event-ID` replay.
- **Negative:** At-most-once delivery means clients must reconcile state on reconnect and deduplicate via `idempotency_key`.
- **Negative:** Slow consumers can be dropped on broadcast lag; clients must handle reconnection gracefully.
- **Follow-up:** Document heartbeat and `Last-Event-ID` replay in a future ADR when implemented; link this ADR from the README SSE section and the web dashboard integration docs.