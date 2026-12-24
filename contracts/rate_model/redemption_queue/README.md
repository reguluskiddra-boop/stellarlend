# Idempotent Redemption Queue (#1904)

`contracts/rate_model/redemption_queue/index.ts` provides a typed redemption
queue with cooldown enforcement, stable idempotency keys, retryable delivery,
and structured observability. `contracts/admin/redemption_queue.ts` adds an
explicit operator allow-list and admin action events.

## Behaviour

- A request uses a caller-supplied idempotency key. Replaying the same key and
  payload returns the original record, even when the retry arrives later.
- Reusing a key for a different user, asset, amount, or cooldown is rejected
  with `IDEMPOTENCY_CONFLICT`.
- Amounts must be positive; identifiers and timestamps are validated.
- Delivery is blocked until the cooldown expires.
- A successful delivery is recorded and subsequent calls return the recorded
  result without invoking the delivery adapter again.
- Concurrent delivery attempts in one process share one in-flight operation.
- Failed delivery remains retryable and reuses the same idempotency key.
- Events and counters expose queued requests, attempts, failures, deliveries,
  and rejected inputs. Observer exceptions are isolated.

## Durability requirement

The queue accepts a `RedemptionQueueStore` adapter. The default in-memory
store is for tests and local use only. Production deployments must provide a
durable, transaction-safe store that atomically enforces uniqueness of both
record IDs and idempotency keys. The downstream delivery adapter must also
deduplicate the supplied idempotency key durably. Those two requirements are
necessary to protect against process restarts and the failure window where a
downstream side effect succeeds but the queue cannot persist its completion.

The queue does not claim distributed exactly-once delivery by itself; it
provides stable idempotency and process-local duplicate suppression around
a durable idempotent delivery adapter.

## Validation

```bash
npx vitest run contracts/rate_model/redemption_queue contracts/admin/redemption_queue.test.ts
```
