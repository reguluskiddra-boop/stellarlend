# Idempotent Redemption Queue (#1904)

`contracts/rate_model/redemption_queue/index.ts` provides an asynchronous
redemption queue with cooldown enforcement, stable idempotency keys, retryable
delivery, and structured observability. The admin controller adds an explicit
operator allow-list and admin action events.

## Behaviour

- Replaying the same idempotency key and payload returns the original record.
- Reusing a key with a different user, asset, amount, or cooldown is rejected.
- Amounts must be positive; identifiers and timestamps are validated.
- Delivery is blocked until the cooldown expires.
- Successful delivery is persisted and subsequent calls return that result.
- Concurrent delivery calls in one process share one in-flight operation.
- Failed delivery remains retryable and reuses the same stable key.
- Events and counters expose queue activity; observer failures are isolated.

## Storage and durability

The queue accepts an asynchronous `RedemptionQueueStore`. The in-memory store
is intended only for tests and local use. `RedisRedemptionQueueStore` provides
persistent record storage and uses a Redis Lua script to atomically create a
record and reserve its idempotency key across processes. It accepts an
ioredis-compatible client, so the application must inject its configured Redis
client when constructing the queue.

Redis persistence, replication, backup, and failover settings must be chosen
for the deployment's durability requirements. The queue currently coalesces
concurrent delivery calls within one process; the Redis store's atomic create
does not itself provide a distributed delivery lease. A multi-worker
deployment must coordinate delivery ownership and use a downstream adapter
that durably deduplicates the supplied idempotency key. The queue does not
claim distributed exactly-once delivery by itself.

If a downstream side effect succeeds but persisting the completed record fails,
retrying must use the same idempotency key so the provider can return the
original result rather than repeat the side effect.

## Validation

Existing TypeScript contract tests use Vitest. The intended focused command is:

```bash
npx vitest run contracts/rate_model/redemption_queue contracts/admin/redemption_queue.test.ts
```

The command has not yet been executed in this environment.
