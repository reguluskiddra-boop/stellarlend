/**
 * Idempotent redemption queue orchestration (issue #1904).
 * Durable deployments should inject RedisRedemptionQueueStore and a delivery
 * adapter that durably deduplicates the stable idempotency key.
 */

export type RedemptionStatus = 'queued' | 'delivered';
export type RedemptionQueueErrorCode =
  | 'INVALID_INPUT' | 'IDEMPOTENCY_CONFLICT' | 'NOT_FOUND'
  | 'COOLDOWN_NOT_MET' | 'DELIVERY_FAILED' | 'STORE_FAILED' | 'UNAUTHORIZED';

export class RedemptionQueueError extends Error {
  constructor(public readonly code: RedemptionQueueErrorCode, message: string, public readonly cause?: unknown) {
    super(message);
    this.name = 'RedemptionQueueError';
  }
}

export interface EnqueueRedemptionInput {
  readonly idempotencyKey: string;
  readonly userAddress: string;
  readonly assetAddress: string;
  readonly amount: bigint;
  readonly cooldownSeconds: number;
  readonly nowSeconds: number;
}

export interface RedemptionRecord {
  readonly id: string;
  readonly idempotencyKey: string;
  readonly userAddress: string;
  readonly assetAddress: string;
  readonly amount: bigint;
  readonly queuedAt: number;
  readonly cooldownSeconds: number;
  readonly unlockAt: number;
  readonly status: RedemptionStatus;
  readonly deliveryAttempts: number;
  readonly deliveredAt?: number;
  readonly receipt?: string;
}

export interface RedemptionQueueStore {
  get(id: string): Promise<RedemptionRecord | undefined>;
  findByIdempotencyKey(key: string): Promise<RedemptionRecord | undefined>;
  create(record: RedemptionRecord): Promise<void>;
  update(record: RedemptionRecord): Promise<void>;
  list(): Promise<readonly RedemptionRecord[]>;
}

export class InMemoryRedemptionQueueStore implements RedemptionQueueStore {
  private readonly records = new Map<string, RedemptionRecord>();
  private readonly keys = new Map<string, string>();

  async get(id: string): Promise<RedemptionRecord | undefined> { return this.records.get(id); }
  async findByIdempotencyKey(key: string): Promise<RedemptionRecord | undefined> {
    const id = this.keys.get(key);
    return id ? this.records.get(id) : undefined;
  }
  async create(record: RedemptionRecord): Promise<void> {
    if (this.records.has(record.id) || this.keys.has(record.idempotencyKey)) throw new Error('redemption record already exists');
    this.records.set(record.id, Object.freeze({ ...record }));
    this.keys.set(record.idempotencyKey, record.id);
  }
  async update(record: RedemptionRecord): Promise<void> {
    if (!this.records.has(record.id)) throw new Error('redemption record does not exist');
    this.records.set(record.id, Object.freeze({ ...record }));
  }
  async list(): Promise<readonly RedemptionRecord[]> { return Object.freeze([...this.records.values()]); }
}

/** Minimal ioredis-compatible surface; avoids coupling contract code to a package import. */
export interface RedemptionQueueRedisClient {
  get(key: string): Promise<string | null>;
  smembers(key: string): Promise<string[]>;
  eval(script: string, numberOfKeys: number, ...args: string[]): Promise<unknown>;
}

const CREATE_SCRIPT = `
if redis.call('EXISTS', KEYS[1]) == 1 or redis.call('EXISTS', KEYS[2]) == 1 then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
redis.call('SADD', KEYS[3], ARGV[2])
return 1
`;
const UPDATE_SCRIPT = `
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('SET', KEYS[1], ARGV[1])
return 1
`;

/**
 * Redis-backed durable store. Redis Lua scripts make idempotency-key creation
 * atomic across processes. Redis must be configured with appropriate
 * persistence/replication for the deployment's durability requirements.
 */
export class RedisRedemptionQueueStore implements RedemptionQueueStore {
  constructor(private readonly redis: RedemptionQueueRedisClient, private readonly prefix = 'stellarlend:redemption-queue') {
    if (!prefix || prefix.includes('*')) throw new Error('a non-empty Redis key prefix is required');
  }

  private recordKey(id: string): string { return `${this.prefix}:record:${id}`; }
  private idempotencyKey(key: string): string { return `${this.prefix}:idempotency:${key}`; }
  private indexKey(): string { return `${this.prefix}:records`; }

  async get(id: string): Promise<RedemptionRecord | undefined> {
    return this.decode(await this.redis.get(this.recordKey(id)));
  }
  async findByIdempotencyKey(key: string): Promise<RedemptionRecord | undefined> {
    const id = await this.redis.get(this.idempotencyKey(key));
    return id ? this.get(id) : undefined;
  }
  async create(record: RedemptionRecord): Promise<void> {
    const encoded = this.encode(record);
    const result = await this.redis.eval(
      CREATE_SCRIPT, 3,
      this.recordKey(record.id), this.idempotencyKey(record.idempotencyKey), this.indexKey(),
      encoded, record.id,
    );
    if (Number(result) !== 1) throw new Error('redemption record or idempotency key already exists');
  }
  async update(record: RedemptionRecord): Promise<void> {
    const result = await this.redis.eval(UPDATE_SCRIPT, 1, this.recordKey(record.id), this.encode(record));
    if (Number(result) !== 1) throw new Error('redemption record does not exist');
  }
  async list(): Promise<readonly RedemptionRecord[]> {
    const ids = await this.redis.smembers(this.indexKey());
    const records = await Promise.all(ids.map((id) => this.get(id)));
    return Object.freeze(records.filter((record): record is RedemptionRecord => record !== undefined));
  }
  private encode(record: RedemptionRecord): string {
    return JSON.stringify({ ...record, amount: record.amount.toString() });
  }
  private decode(value: string | null): RedemptionRecord | undefined {
    if (!value) return undefined;
    const parsed = JSON.parse(value) as Omit<RedemptionRecord, 'amount'> & { amount: string };
    return Object.freeze({ ...parsed, amount: BigInt(parsed.amount) });
  }
}

export type RedemptionQueueEvent =
  | { readonly type: 'queued'; readonly id: string; readonly at: number }
  | { readonly type: 'delivery_started'; readonly id: string; readonly attempt: number; readonly at: number }
  | { readonly type: 'delivered'; readonly id: string; readonly at: number }
  | { readonly type: 'delivery_failed'; readonly id: string; readonly attempt: number; readonly at: number }
  | { readonly type: 'rejected'; readonly idempotencyKey?: string; readonly code: RedemptionQueueErrorCode };

export interface RedemptionQueueMetrics {
  readonly queued: number;
  readonly delivered: number;
  readonly deliveryAttempts: number;
  readonly deliveryFailures: number;
  readonly rejected: number;
}
export interface RedemptionQueueOptions {
  readonly store?: RedemptionQueueStore;
  readonly onEvent?: (event: RedemptionQueueEvent) => void;
}
export type RedemptionDelivery = (record: RedemptionRecord, idempotencyKey: string) => Promise<string | void>;

const IDENTIFIER = /^[A-Za-z0-9:_.-]{1,128}$/;
function validTime(value: number): boolean { return Number.isSafeInteger(value) && value >= 0; }
function sameRequest(record: RedemptionRecord, input: EnqueueRedemptionInput): boolean {
  return record.userAddress === input.userAddress && record.assetAddress === input.assetAddress
    && record.amount === input.amount && record.cooldownSeconds === input.cooldownSeconds;
}

export class RedemptionQueue {
  private readonly store: RedemptionQueueStore;
  private readonly onEvent?: (event: RedemptionQueueEvent) => void;
  private readonly inFlight = new Map<string, Promise<RedemptionRecord>>();
  private readonly counters = { queued: 0, delivered: 0, deliveryAttempts: 0, deliveryFailures: 0, rejected: 0 };

  constructor(options: RedemptionQueueOptions = {}) {
    this.store = options.store ?? new InMemoryRedemptionQueueStore();
    this.onEvent = options.onEvent;
  }
  get metrics(): RedemptionQueueMetrics { return Object.freeze({ ...this.counters }); }

  async enqueue(input: EnqueueRedemptionInput): Promise<RedemptionRecord> {
    try {
      this.validateInput(input);
      const existing = await this.store.findByIdempotencyKey(input.idempotencyKey);
      if (existing) {
        if (!sameRequest(existing, input)) throw new RedemptionQueueError('IDEMPOTENCY_CONFLICT', 'idempotency key was already used with a different redemption request');
        return existing;
      }
      const record: RedemptionRecord = Object.freeze({
        id: input.idempotencyKey, idempotencyKey: input.idempotencyKey,
        userAddress: input.userAddress, assetAddress: input.assetAddress, amount: input.amount,
        queuedAt: input.nowSeconds, cooldownSeconds: input.cooldownSeconds,
        unlockAt: input.nowSeconds + input.cooldownSeconds, status: 'queued', deliveryAttempts: 0,
      });
      try {
        await this.store.create(record);
      } catch (error) {
        const raced = await this.store.findByIdempotencyKey(input.idempotencyKey);
        if (raced) {
          if (sameRequest(raced, input)) return raced;
          throw new RedemptionQueueError('IDEMPOTENCY_CONFLICT', 'idempotency key was concurrently used with a different redemption request');
        }
        throw new RedemptionQueueError('STORE_FAILED', 'could not persist redemption record', error);
      }
      this.counters.queued += 1;
      this.emit({ type: 'queued', id: record.id, at: input.nowSeconds });
      return record;
    } catch (error) {
      this.reject(input?.idempotencyKey, error);
      throw error;
    }
  }

  async get(id: string): Promise<RedemptionRecord | undefined> {
    try { return await this.store.get(id); }
    catch (error) { throw new RedemptionQueueError('STORE_FAILED', 'could not read redemption record', error); }
  }
  async list(): Promise<readonly RedemptionRecord[]> {
    try { return Object.freeze([...(await this.store.list())]); }
    catch (error) { throw new RedemptionQueueError('STORE_FAILED', 'could not list redemption records', error); }
  }

  deliver(id: string, nowSeconds: number, deliver: RedemptionDelivery): Promise<RedemptionRecord> {
    const active = this.inFlight.get(id);
    if (active) return active;
    // Register before any store I/O so concurrent calls in this process coalesce.
    const operation = Promise.resolve().then(() => this.performDelivery(id, nowSeconds, deliver));
    this.inFlight.set(id, operation);
    void operation.finally(() => {
      if (this.inFlight.get(id) === operation) this.inFlight.delete(id);
    }).catch(() => undefined);
    return operation;
  }

  private async performDelivery(id: string, nowSeconds: number, deliver: RedemptionDelivery): Promise<RedemptionRecord> {
    const record = await this.requireRecord(id);
    if (record.status === 'delivered') return record;
    if (!validTime(nowSeconds)) throw new RedemptionQueueError('INVALID_INPUT', 'nowSeconds must be a non-negative safe integer');
    if (nowSeconds < record.unlockAt) throw new RedemptionQueueError('COOLDOWN_NOT_MET', 'redemption cooldown has not elapsed');
    if (typeof deliver !== 'function') throw new RedemptionQueueError('INVALID_INPUT', 'delivery adapter must be a function');

    const attempt = record.deliveryAttempts + 1;
    const started: RedemptionRecord = Object.freeze({ ...record, deliveryAttempts: attempt });
    try { await this.store.update(started); }
    catch (error) {
      const failure = new RedemptionQueueError('STORE_FAILED', 'could not persist redemption delivery attempt', error);
      this.reject(id, failure);
      throw failure;
    }
    this.counters.deliveryAttempts += 1;
    this.emit({ type: 'delivery_started', id, attempt, at: nowSeconds });
    try {
      const receipt = await deliver(started, started.idempotencyKey);
      const completed: RedemptionRecord = Object.freeze({
        ...started, status: 'delivered', deliveredAt: nowSeconds,
        ...(receipt !== undefined ? { receipt } : {}),
      });
      try { await this.store.update(completed); }
      catch (error) {
        throw new RedemptionQueueError('STORE_FAILED', 'delivery completed but its result could not be persisted; retry with the same idempotency key', error);
      }
      this.counters.delivered += 1;
      this.emit({ type: 'delivered', id, at: nowSeconds });
      return completed;
    } catch (error) {
      this.counters.deliveryFailures += 1;
      this.emit({ type: 'delivery_failed', id, attempt, at: nowSeconds });
      if (error instanceof RedemptionQueueError && error.code === 'STORE_FAILED') throw error;
      throw new RedemptionQueueError('DELIVERY_FAILED', `redemption delivery failed: ${error instanceof Error ? error.message : String(error)}`, error);
    }
  }

  private async requireRecord(id: string): Promise<RedemptionRecord> {
    const record = typeof id === 'string' ? await this.get(id) : undefined;
    if (!record) throw new RedemptionQueueError('NOT_FOUND', `redemption ${String(id)} was not found`);
    return record;
  }
  private validateInput(input: EnqueueRedemptionInput): void {
    if (!input || typeof input.idempotencyKey !== 'string' || !IDENTIFIER.test(input.idempotencyKey)
      || typeof input.userAddress !== 'string' || !IDENTIFIER.test(input.userAddress)
      || typeof input.assetAddress !== 'string' || !IDENTIFIER.test(input.assetAddress)
      || typeof input.amount !== 'bigint' || input.amount <= 0n
      || !validTime(input.cooldownSeconds) || !validTime(input.nowSeconds)
      || !validTime(input.nowSeconds + input.cooldownSeconds)) {
      throw new RedemptionQueueError('INVALID_INPUT', 'redemption input contains an invalid identifier, amount, or timestamp');
    }
  }
  private reject(idempotencyKey: string | undefined, error: unknown): void {
    const code = error instanceof RedemptionQueueError ? error.code : 'STORE_FAILED';
    this.counters.rejected += 1;
    this.emit({ type: 'rejected', ...(idempotencyKey ? { idempotencyKey } : {}), code });
  }
  private emit(event: RedemptionQueueEvent): void {
    try { this.onEvent?.(event); } catch { /* Observability must not alter queue outcomes. */ }
  }
}
