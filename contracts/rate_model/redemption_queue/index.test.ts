import { describe, expect, it, vi } from 'vitest';
import {
  InMemoryRedemptionQueueStore,
  RedemptionQueue,
  RedemptionQueueError,
  RedisRedemptionQueueStore,
  type RedemptionQueueEvent,
  type RedemptionRecord,
} from './index';

const request = (overrides: Partial<Parameters<RedemptionQueue['enqueue']>[0]> = {}) => ({
  idempotencyKey: 'redeem-001',
  userAddress: 'GUSER123',
  assetAddress: 'CASSET123',
  amount: 5000n,
  cooldownSeconds: 60,
  nowSeconds: 1_000,
  ...overrides,
});

describe('idempotent redemption queue (#1904)', () => {
  it('returns the original record for a replayed idempotency key', async () => {
    const queue = new RedemptionQueue();
    const first = await queue.enqueue(request());
    const replay = await queue.enqueue(request({ nowSeconds: 1_030 }));

    expect(replay).toEqual(first);
    expect(await queue.list()).toHaveLength(1);
    expect(queue.metrics.queued).toBe(1);
  });

  it('rejects reuse of a key with a different redemption payload', async () => {
    const queue = new RedemptionQueue();
    await queue.enqueue(request());

    await expect(queue.enqueue(request({ amount: 6000n }))).rejects.toBeInstanceOf(RedemptionQueueError);
    try {
      await queue.enqueue(request({ amount: 6000n }));
    } catch (error) {
      expect((error as RedemptionQueueError).code).toBe('IDEMPOTENCY_CONFLICT');
    }
    expect(await queue.list()).toHaveLength(1);
  });

  it('handles a concurrent create race without duplicating a redemption', async () => {
    const backing = new InMemoryRedemptionQueueStore();
    let firstCreate = true;
    const racingStore = {
      get: (id: string) => backing.get(id),
      findByIdempotencyKey: (key: string) => backing.findByIdempotencyKey(key),
      list: () => backing.list(),
      update: (record: RedemptionRecord) => backing.update(record),
      create: async (record: RedemptionRecord) => {
        if (firstCreate) {
          firstCreate = false;
          await backing.create(record);
          throw new Error('unique key already inserted by another worker');
        }
        await backing.create(record);
      },
    };
    const queue = new RedemptionQueue({ store: racingStore });
    const result = await queue.enqueue(request());

    expect(result.idempotencyKey).toBe('redeem-001');
    expect(await queue.list()).toHaveLength(1);
  });

  it('preserves the stable key when delivery succeeds but completion persistence fails', async () => {
    const backing = new InMemoryRedemptionQueueStore();
    let failCompletionWrite = true;
    const store = {
      get: (id: string) => backing.get(id),
      findByIdempotencyKey: (key: string) => backing.findByIdempotencyKey(key),
      create: async (record: RedemptionRecord) => backing.create(record),
      list: () => backing.list(),
      update: async (record: RedemptionRecord) => {
        if (record.status === 'delivered' && failCompletionWrite) {
          throw new Error('database temporarily unavailable');
        }
        await backing.update(record);
      },
    };
    const queue = new RedemptionQueue({ store });
    await queue.enqueue(request());
    const adapter = vi.fn(async (_record: RedemptionRecord, key: string) => `receipt:${key}`);

    await expect(queue.deliver('redeem-001', 1_060, adapter)).rejects.toMatchObject({
      code: 'STORE_FAILED',
    });
    expect((await backing.get('redeem-001'))?.status).toBe('queued');

    failCompletionWrite = false;
    const retried = await queue.deliver('redeem-001', 1_061, adapter);
    expect(retried.status).toBe('delivered');
    expect(retried.deliveryAttempts).toBe(2);
    expect(adapter).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({ idempotencyKey: 'redeem-001' }),
      'redeem-001',
    );
  });

  it('validates identifiers, positive amounts and safe timestamps', async () => {
    const queue = new RedemptionQueue();
    await expect(queue.enqueue(request({ amount: 0n }))).rejects.toThrow(/invalid identifier, amount, or timestamp/);
    await expect(queue.enqueue(request({ idempotencyKey: 'bad key' }))).rejects.toBeInstanceOf(RedemptionQueueError);
    await expect(queue.enqueue(request({ nowSeconds: Number.MAX_SAFE_INTEGER, cooldownSeconds: 1 }))).rejects.toBeInstanceOf(RedemptionQueueError);
  });

  it('waits for cooldown and marks a successful delivery exactly once', async () => {
    const events: RedemptionQueueEvent[] = [];
    const queue = new RedemptionQueue({ onEvent: (event) => events.push(event) });
    await queue.enqueue(request());
    const deliver = vi.fn(async (_record: RedemptionRecord, key: string) => `receipt:${key}`);

    await expect(queue.deliver('redeem-001', 1_059, deliver)).rejects.toMatchObject({
      code: 'COOLDOWN_NOT_MET',
    });
    const delivered = await queue.deliver('redeem-001', 1_060, deliver);
    const replay = await queue.deliver('redeem-001', 1_061, deliver);

    expect(delivered.status).toBe('delivered');
    expect(delivered.receipt).toBe('receipt:redeem-001');
    expect(replay).toEqual(delivered);
    expect(deliver).toHaveBeenCalledTimes(1);
    expect(events.map((event) => event.type)).toEqual(['queued', 'delivery_started', 'delivered']);
    expect(queue.metrics.delivered).toBe(1);
  });

  it('coalesces concurrent deliveries into one downstream call', async () => {
    const queue = new RedemptionQueue();
    await queue.enqueue(request());
    let resolveDelivery!: (value: string) => void;
    let markStarted!: () => void;
    const started = new Promise<void>((resolve) => { markStarted = resolve; });
    const deliver = vi.fn(() => {
      markStarted();
      return new Promise<string>((resolve) => { resolveDelivery = resolve; });
    });

    const first = queue.deliver('redeem-001', 1_060, deliver);
    const second = queue.deliver('redeem-001', 1_060, deliver);
    await started;
    resolveDelivery('shared-receipt');

    const [a, b] = await Promise.all([first, second]);
    expect(a).toEqual(b);
    expect(deliver).toHaveBeenCalledTimes(1);
  });

  it('clears the in-flight operation when a delivery adapter throws synchronously', async () => {
    const queue = new RedemptionQueue();
    await queue.enqueue(request());
    const synchronousFailure = vi.fn(() => {
      throw new Error('synchronous provider failure');
    });

    await expect(queue.deliver('redeem-001', 1_060, synchronousFailure)).rejects.toMatchObject({
      code: 'DELIVERY_FAILED',
    });

    const retry = vi.fn(async (_record: RedemptionRecord, key: string) => `recovered:${key}`);
    const result = await queue.deliver('redeem-001', 1_061, retry);

    expect(result.status).toBe('delivered');
    expect(result.deliveryAttempts).toBe(2);
    expect(retry).toHaveBeenCalledTimes(1);
  });

  it('allows a failed delivery to be retried with the same stable key', async () => {
    const store = new InMemoryRedemptionQueueStore();
    const queue = new RedemptionQueue({ store });
    await queue.enqueue(request());
    const failing = vi.fn(async () => { throw new Error('temporary outage'); });

    await expect(queue.deliver('redeem-001', 1_060, failing)).rejects.toMatchObject({
      code: 'DELIVERY_FAILED',
    });
    const succeeding = vi.fn(async (_record: RedemptionRecord, key: string) => `ok:${key}`);
    const result = await queue.deliver('redeem-001', 1_061, succeeding);

    expect(result.status).toBe('delivered');
    expect(result.deliveryAttempts).toBe(2);
    expect(succeeding).toHaveBeenCalledWith(expect.objectContaining({ id: 'redeem-001' }), 'redeem-001');
    expect(queue.metrics.deliveryFailures).toBe(1);
  });

  it('uses the injected store to retain idempotency state across queue instances', async () => {
    const store = new InMemoryRedemptionQueueStore();
    const first = new RedemptionQueue({ store });
    const original = await first.enqueue(request());
    const restarted = new RedemptionQueue({ store });

    expect(await restarted.enqueue(request({ nowSeconds: 1_020 }))).toEqual(original);
    expect(await restarted.list()).toHaveLength(1);
  });

  it('persists bigint records and idempotency mappings through the Redis adapter', async () => {
    const values = new Map<string, string>();
    const sets = new Map<string, Set<string>>();
    const redis = {
      get: async (key: string) => values.get(key) ?? null,
      smembers: async (key: string) => [...(sets.get(key) ?? [])],
      eval: async (_script: string, numberOfKeys: number, ...args: string[]) => {
        if (numberOfKeys === 3) {
          const [recordKey, idempotencyKey, indexKey, encoded, id] = args;
          if (values.has(recordKey) || values.has(idempotencyKey)) return 0;
          values.set(recordKey, encoded);
          values.set(idempotencyKey, id);
          const index = sets.get(indexKey) ?? new Set<string>();
          index.add(id);
          sets.set(indexKey, index);
          return 1;
        }
        const [recordKey, encoded] = args;
        if (!values.has(recordKey)) return 0;
        values.set(recordKey, encoded);
        return 1;
      },
    };
    const store = new RedisRedemptionQueueStore(redis, 'test:queue');
    const queue = new RedemptionQueue({ store });
    const created = await queue.enqueue(request());
    const restarted = new RedemptionQueue({ store });

    expect(await restarted.enqueue(request({ nowSeconds: 1_020 }))).toEqual(created);
    expect((await restarted.get('redeem-001'))?.amount).toBe(5000n);
    expect(await restarted.list()).toHaveLength(1);
  });

  it('isolates observability hook failures', async () => {
    const queue = new RedemptionQueue({ onEvent: () => { throw new Error('sink down'); } });
    await expect(queue.enqueue(request())).resolves.toBeDefined();
    expect((await queue.get('redeem-001'))?.status).toBe('queued');
  });
});
