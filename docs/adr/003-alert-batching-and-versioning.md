# 003. Alert Batching and Payload Versioning

- **Status:** Accepted
- **Date:** 2025-01-01
- **Deciders:** Notifier maintainers
- **Related:** #563 (payload schema versioning), #666 (this ADR)

## Context

When several rules fire on the same transaction, the notifier previously emitted one HTTP `POST` per rule. A transaction that tripped five rules produced five separate deliveries, each carrying a near-identical `AlertPayload` body. This had two consequences:

1. **Receiver load.** Receivers had to accept and process N requests for a single on-chain event, and could not easily tell that the N alerts belonged to the same transaction.
2. **Ordering.** Per-transaction ordering was only implied by the order in which the notifier happened to send the requests. Retries and concurrent workers could interleave deliveries for the same transaction, so receivers could observe rule B before rule A even though both fired on the same transaction.

Separately, the payload schema is consumed by more than one place: the Rust structs in `crates/notifier`, `schema.json`, the tables in `docs/configuration.md`, and the web dashboard's zod schemas. Without a written policy for how the wire contract may change, these drift apart and receivers code against an unstable contract.

This ADR records why batching exists, the exact wire shape, the compatibility rules receivers may rely on, and how the payload version field is bumped.

## Options Considered

### Option A: Keep one POST per rule (status quo)

- Simple, no new wire shape.
- Does not reduce receiver load.
- Per-transaction ordering remains best-effort and depends on delivery scheduling.

### Option B: Batch alerts per transaction into a single delivery

- One `POST` per transaction regardless of how many rules fired.
- The batch body carries the alerts in a `rules_triggered` array, so ordering within a transaction is explicit and stable.
- Requires a new top-level payload shape and a compatibility story for existing receivers.

### Option C: Batch on a time window (e.g. flush every N seconds)

- Reduces request count further.
- Breaks the natural boundary of "one transaction", complicates idempotency keys, and makes ordering across transactions ambiguous.
- Rejected: the transaction is the unit receivers care about.

## Decision

We adopt **Option B**: batched webhook delivery, controlled by the `batch_alerts_per_tx` knob (see `docs/configuration.md`). When batching is enabled, all alerts produced for a single transaction are delivered in one request whose body is a `BatchedAlertPayload`.

### Wire shape

`BatchedAlertPayload` is serialized with serde as a JSON object with the following fields:

| Field | Type | Description |
| --- | --- | --- |
| `version` | string | Payload schema version. See "Version bump policy" below. |
| `batch_id` | string | Unique identifier for this batch delivery. Stable across retries of the same batch. |
| `transaction_hash` | string | Hash of the transaction that triggered the alerts. |
| `network` | string | Network the transaction was observed on. |
| `ledger` | integer | Ledger sequence containing the transaction. |
| `timestamp` | string | RFC 3339 timestamp at which the batch was assembled. |
| `rules_triggered` | array of `AlertPayload` | The alerts that fired on this transaction, in rule evaluation order. Each element is an unchanged single-payload `AlertPayload` object. |

The elements of `rules_triggered` are the **same** `AlertPayload` objects that would have been sent individually under the pre-batching contract. No field is renamed, removed, or re-typed when an alert is placed inside a batch.

### Compatibility rules

Receivers may rely on the following guarantees:

1. **Single-payload fields are preserved verbatim inside `rules_triggered[]`.** Every field a receiver read from a standalone `AlertPayload` is present, with the same name, type, and meaning, on each element of `rules_triggered`. Batching is purely additive at the envelope level.
2. **Header semantics apply to the whole batch.** The following headers describe the batch body as a whole, not any individual alert:
   - `X-TxWatch-Idempotency-Key` — identifies the batch delivery; retries of the same batch reuse the same key.
   - `X-TxWatch-Signature` — signature computed over the **raw batch body bytes**.
   - `X-TxWatch-Version` — the payload schema version, matching the `version` field in the body.
3. **Unknown additive fields must be tolerated.** Receivers must ignore fields they do not recognize. New optional fields may be added to the envelope or to `AlertPayload` without a major version bump.
4. **Ordering within a batch is meaningful.** `rules_triggered` is ordered by rule evaluation order and must be processed in that order.

### Version bump policy

The `version` field (and the matching `X-TxWatch-Version` header) follows semantic-versioning-style rules:

- **Additive, optional changes do not bump the major version.** Adding a new optional field to the envelope or to `AlertPayload`, or adding a new value to an open-ended enum, is a minor change. Receivers that ignore unknown fields continue to work.
- **Breaking changes bump the major version.** Removing a field, renaming a field, changing a field's type, changing the meaning of an existing field, or making a previously optional field required is a breaking change and increments the major version. Receivers must check `version` (or `X-TxWatch-Version`) and reject or route payloads whose major version they do not support.

### Migration guidance for receivers

Existing receivers that only understand the single-payload shape should migrate as follows:

1. **Accept both shapes.** Inspect the parsed body: if it contains a `rules_triggered` array, treat it as a batch; otherwise treat it as a single `AlertPayload`. This lets a receiver run against notifiers with batching both on and off.
2. **Iterate `rules_triggered[]`.** Process each element as you would have processed a standalone `AlertPayload`, in array order.
3. **Verify signatures over the raw batch body.** Compute the signature check against the exact bytes received, before any JSON parsing or re-serialization, using the `X-TxWatch-Signature` header.
4. **Use the batch-level idempotency key.** Deduplicate on `X-TxWatch-Idempotency-Key` (equivalently `batch_id`) for batched deliveries; the key is stable across retries of the same batch.
5. **Check the version.** Read `X-TxWatch-Version` (or the body's `version`) and reject payloads with an unsupported major version rather than guessing at their shape.

## Consequences

### Positive

- One delivery per transaction reduces receiver load and request volume.
- Per-transaction ordering is explicit via the `rules_triggered` array.
- The single-payload contract is unchanged inside `rules_triggered[]`, so existing parsing logic is reusable.
- A written version bump policy keeps the Rust structs, `schema.json`, docs tables, and dashboard zod schemas aligned.

### Negative

- Receivers must handle two shapes during migration.
- The envelope duplicates some transaction-level fields that also appear inside each `AlertPayload`; receivers should treat the envelope fields as authoritative for the batch and the per-alert fields as authoritative for each alert.
- Signature verification must be performed over the raw batch body, which is a subtle change for receivers that previously verified per-alert bodies.

### Follow-ups

- Keep the field table above in sync with the serde output of `BatchedAlertPayload` in `crates/notifier/src/lib.rs`; the payload/docs cross-check enforces this.
- Cross-reference this ADR from the README payload section and from the `batch_alerts_per_tx` entry in `docs/configuration.md`.