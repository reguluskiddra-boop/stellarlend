/**
 * Idempotent redemption queue orchestration (issue #1904).
 *
 * The store interface is deliberately injectable: production callers should
 * provide a durable implementation shared by all workers. The in-memory
 * implementation is intended for tests and local use only.
 */

export type RedemptionStatus = 'queued' | 'delivered';

export type RedemptionQueueErrorCode =
  | 'INVALID_INPUT'
  | 'IDEMPOTENCY_CONFLICT'
  | 'NOT_FOUND'
  | 'COOLDOWN_NOT_MET'
  | 'DELIVERY_FAILED'
  | 'STORE_FAILED'
  | 'UNAUTHORIZED';

export class RedemptionQueueError extends Error {
  constructor(
    public readonly code: RedemptionQueueErrorCode,
    message: string,
    public readonly cause?: unknown,
  ) {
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
  get(id: string): RedemptionRecord | undefined;
  findByIdempotencyKey(key: string): RedemptionRecord | undefined;
  create(record: RedemptionRecord): void;
  update(record: RedemptionRecord): void;
  list(): readonly RedemptionRecord[];
}

export class InMemoryRedemptionQueueStore implements RedemptionQueueStore {
  private readonly records = new Map<string, RedemptionRecord>();
  private readonly keys = new Map<string, string>();

  get(id: string): RedemptionRecord | undefined {
    return this.records.get(id);
  }

  findByIdempotencyKey(key: string): RedemptionRecord | undefined {
    const id = this.keys.get(key);
    return id ? this.records.get(id) : undefined;
  }

  create(record: RedemptionRecord): void {
    if (this.records.has(record.id) || this.keys.has(record.idempotencyKey)) {
      throw new Error('redemption record already exists');
    }
    this.records.set(record.id, Object.freeze({ ...record }));
    this.keys.set(record.idempotencyKey, record.id);
  }

  update(record: RedemptionRecord): void {
    if (!this.records.has(record.id)) throw new Error('redemption record does not exist');
    this.records.set(record.id, Object.freeze({ ...record }));
  }

  list(): readonly RedemptionRecord[] {
    return Object.freeze([...this.records.values()]);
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

export type RedemptionDelivery = (
  record: RedemptionRecord,
  idempotencyKey: string,
) => Promise<string | void>;

const IDENTIFIER = /^[A-Za-z0-9:_.-]{1,128}$/;

function validTime(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function sameRequest(record: RedemptionRecord, input: EnqueueRedemptionInput): boolean {
  return record.userAddress === input.userAddress
    && record.assetAddress === input.assetAddress
    && record.amount === input.amount
    && record.cooldownSeconds === input.cooldownSeconds;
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

  get metrics(): RedemptionQueueMetrics {
    return Object.freeze({ ...this.counters });
  }

  enqueue(input: EnqueueRedemptionInput): RedemptionRecord {
    try {
      this.validateInput(input);
      const existing = this.store.findByIdempotencyKey(input.idempotencyKey);
      if (existing) {
        if (!sameRequest(existing, input)) {
          throw new RedemptionQueueError(
            'IDEMPOTENCY_CONFLICT',
            'idempotency key was already used with a different redemption request',
          );
        }
        return existing;
      }

      const record: RedemptionRecord = Object.freeze({
        id: input.idempotencyKey,
        idempotencyKey: input.idempotencyKey,
        userAddress: input.userAddress,
        assetAddress: input.assetAddress,
        amount: input.amount,
        queuedAt: input.nowSeconds,
        cooldownSeconds: input.cooldownSeconds,
        unlockAt: input.nowSeconds + input.cooldownSeconds,
        status: 'queued',
        deliveryAttempts: 0,
      });
      try {
        this.store.create(record);
      } catch (error) {
        // A durable store may observe the same key from another worker between
        // the lookup above and this atomic create.
        const raced = this.store.findByIdempotencyKey(input.idempotencyKey);
        if (raced) {
          if (sameRequest(raced, input)) return raced;
          throw new RedemptionQueueError(
            'IDEMPOTENCY_CONFLICT',
            'idempotency key was concurrently used with a different redemption request',
          );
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

  get(id: string): RedemptionRecord | undefined {
    return this.store.get(id);
  }

  list(): readonly RedemptionRecord[] {
    return Object.freeze([...this.store.list()]);
  }

  /**
   * Calls the downstream delivery adapter with the stable idempotency key.
   * The adapter MUST deduplicate that key durably; this queue also suppresses
   * repeated and concurrent calls within this process.
   */
  async deliver(id: string, nowSeconds: number, deliver: RedemptionDelivery): Promise<RedemptionRecord> {
    const active = this.inFlight.get(id);
    if (active) return active;

    const record = this.requireRecord(id);
    if (record.status === 'delivered') return Promise.resolve(record);
    if (!validTime(nowSeconds)) {
      throw new RedemptionQueueError('INVALID_INPUT', 'nowSeconds must be a non-negative safe integer');
    }
    if (nowSeconds < record.unlockAt) {
      throw new RedemptionQueueError('COOLDOWN_NOT_MET', 'redemption cooldown has not elapsed');
    }
    if (typeof deliver !== 'function') {
      throw new RedemptionQueueError('INVALID_INPUT', 'delivery adapter must be a function');
    }

    const attempt = record.deliveryAttempts + 1;
    const started: RedemptionRecord = Object.freeze({ ...record, deliveryAttempts: attempt });
    try {
      this.store.update(started);
    } catch (error) {
      const failure = new RedemptionQueueError('STORE_FAILED', 'could not persist redemption delivery attempt', error);
      this.reject(id, failure);
      throw failure;
    }
    this.counters.deliveryAttempts += 1;
    this.emit({ type: 'delivery_started', id, attempt, at: nowSeconds });

    // Defer adapter invocation until after the promise is registered. An
    // adapter may throw synchronously despite its Promise-returning type.
    const operation = Promise.resolve().then(async (): Promise<RedemptionRecord> => {
      try {
        const receipt = await deliver(started, started.idempotencyKey);
        const completed: RedemptionRecord = Object.freeze({
          ...started,
          status: 'delivered',
          deliveredAt: nowSeconds,
          ...(receipt !== undefined ? { receipt } : {}),
        });
        try {
          this.store.update(completed);
        } catch (error) {
          throw new RedemptionQueueError(
            'STORE_FAILED',
            'delivery completed but its result could not be persisted; retry with the same idempotency key',
            error,
          );
        }
        this.counters.delivered += 1;
        this.emit({ type: 'delivered', id, at: nowSeconds });
        return completed;
      } catch (error) {
        this.counters.deliveryFailures += 1;
        this.emit({ type: 'delivery_failed', id, attempt, at: nowSeconds });
        if (error instanceof RedemptionQueueError && error.code === 'STORE_FAILED') {
          throw error;
        }
        throw new RedemptionQueueError(
          'DELIVERY_FAILED',
          `redemption delivery failed: ${error instanceof Error ? error.message : String(error)}`,
          error,
        );
      } finally {
        this.inFlight.delete(id);
      }
    });

    this.inFlight.set(id, operation);
    return operation;
  }

  private requireRecord(id: string): RedemptionRecord {
    const record = typeof id === 'string' ? this.store.get(id) : undefined;
    if (!record) throw new RedemptionQueueError('NOT_FOUND', `redemption ${String(id)} was not found`);
    return record;
  }

  private validateInput(input: EnqueueRedemptionInput): void {
    if (
      !input
      || typeof input.idempotencyKey !== 'string'
      || !IDENTIFIER.test(input.idempotencyKey)
      || typeof input.userAddress !== 'string'
      || !IDENTIFIER.test(input.userAddress)
      || typeof input.assetAddress !== 'string'
      || !IDENTIFIER.test(input.assetAddress)
      || typeof input.amount !== 'bigint'
      || input.amount <= 0n
      || !validTime(input.cooldownSeconds)
      || !validTime(input.nowSeconds)
      || !validTime(input.nowSeconds + input.cooldownSeconds)
    ) {
      throw new RedemptionQueueError('INVALID_INPUT', 'redemption input contains an invalid identifier, amount, or timestamp');
    }
  }

  private reject(idempotencyKey: string | undefined, error: unknown): void {
    const code = error instanceof RedemptionQueueError ? error.code : 'STORE_FAILED';
    this.counters.rejected += 1;
    this.emit({ type: 'rejected', ...(idempotencyKey ? { idempotencyKey } : {}), code });
  }

  private emit(event: RedemptionQueueEvent): void {
    try {
      this.onEvent?.(event);
    } catch {
      // Observability sinks must never change queue or delivery outcomes.
    }
  }
}
