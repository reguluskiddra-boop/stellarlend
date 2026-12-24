/**
 * Admin controls for the idempotent rate-model redemption queue (issue #1904).
 * All state and delivery semantics live in the rate-model queue; this layer
 * adds an explicit operator allow-list and admin audit events.
 */
import {
  RedemptionQueue,
  RedemptionQueueError,
  type EnqueueRedemptionInput,
  type RedemptionDelivery,
  type RedemptionQueueEvent,
  type RedemptionQueueMetrics,
  type RedemptionQueueStore,
  type RedemptionRecord,
} from '../rate_model/redemption_queue/index';

export { RedemptionQueueError };

const OPERATOR_ID = /^[A-Za-z0-9:_.-]{1,128}$/;

export interface AdminRedemptionQueueOptions {
  readonly operators: readonly string[];
  readonly store?: RedemptionQueueStore;
  readonly onEvent?: (event: AdminRedemptionQueueEvent) => void;
}

export type AdminRedemptionQueueEvent =
  | RedemptionQueueEvent
  | { readonly type: 'admin_action'; readonly action: 'enqueue' | 'deliver'; readonly actor: string; readonly redemptionId: string };

export class AdminRedemptionQueueController {
  private readonly operators: ReadonlySet<string>;
  private readonly queue: RedemptionQueue;
  private readonly onEvent?: (event: AdminRedemptionQueueEvent) => void;

  constructor(options: AdminRedemptionQueueOptions) {
    if (!options || !Array.isArray(options.operators) || options.operators.length === 0) {
      throw new RedemptionQueueError('INVALID_INPUT', 'at least one admin operator must be configured');
    }
    const operators = new Set<string>();
    for (const operator of options.operators) {
      if (typeof operator !== 'string' || !OPERATOR_ID.test(operator)) {
        throw new RedemptionQueueError('INVALID_INPUT', 'admin operator identifiers must be valid');
      }
      operators.add(operator);
    }
    this.operators = operators;
    this.onEvent = options.onEvent;
    this.queue = new RedemptionQueue({
      store: options.store,
      onEvent: (event) => this.emit(event),
    });
  }

  get metrics(): RedemptionQueueMetrics {
    return this.queue.metrics;
  }

  enqueue(actor: string, input: EnqueueRedemptionInput): RedemptionRecord {
    this.authorize(actor);
    const record = this.queue.enqueue(input);
    this.emit({ type: 'admin_action', action: 'enqueue', actor, redemptionId: record.id });
    return record;
  }

  deliver(actor: string, id: string, nowSeconds: number, adapter: RedemptionDelivery): Promise<RedemptionRecord> {
    this.authorize(actor);
    return this.queue.deliver(id, nowSeconds, adapter).then((record) => {
      this.emit({ type: 'admin_action', action: 'deliver', actor, redemptionId: id });
      return record;
    });
  }

  get(id: string): RedemptionRecord | undefined {
    return this.queue.get(id);
  }

  list(): readonly RedemptionRecord[] {
    return this.queue.list();
  }

  private authorize(actor: string): void {
    if (typeof actor !== 'string' || !this.operators.has(actor)) {
      throw new RedemptionQueueError('INVALID_INPUT', 'actor is not an authorised redemption queue operator');
    }
  }

  private emit(event: AdminRedemptionQueueEvent): void {
    try {
      this.onEvent?.(event);
    } catch {
      // Admin audit sinks must not change queue outcomes.
    }
  }
}
