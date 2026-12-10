import { TtlLruCache } from './cache.js';
import { StaleRequestError } from './errors.js';
import { stableSerialize } from './serialize.js';
import type {
  AsyncTask,
  ChannelRunOptions,
  DropStaleChannel,
  DropStaleController,
  DropStaleOptions,
  DropStaleStats,
  RunOptions,
  RunSafeResult,
  StaleReason,
} from './types.js';

interface CallerWaiter<T> {
  resolve: (result: RunSafeResult<T>) => void;
  deduped: boolean;
  settled: boolean;
  cleanupSignal?: () => void;
}

interface InFlightFlight {
  generation: number;
  payloadSignature: string;
  abortController: AbortController;
  waiters: Set<CallerWaiter<unknown>>;
  cacheKey: string;
  cacheTtlMs: number;
  settled: boolean;
}

interface PendingDebounce {
  generation: number;
  payloadSignature: string;
  task: AsyncTask<unknown>;
  cacheKey: string;
  cacheTtlMs: number;
  waiters: Set<CallerWaiter<unknown>>;
  timer: ReturnType<typeof setTimeout>;
  maxWaitTimer: ReturnType<typeof setTimeout> | null;
  firstScheduledAt: number;
}

interface KeySlot {
  latestGeneration: number;
  active: InFlightFlight | null;
  debounced: PendingDebounce | null;
  lastLeadingRunAt: number;
  leadingTimer: ReturnType<typeof setTimeout> | null;
}

const MAX_TIMEOUT_MS = 2_147_483_647;

function settleWaiter<T>(waiter: CallerWaiter<T>, result: RunSafeResult<T>): void {
  if (waiter.settled) {
    return;
  }
  waiter.settled = true;
  if (waiter.cleanupSignal) {
    waiter.cleanupSignal();
    waiter.cleanupSignal = undefined;
  }
  waiter.resolve(result);
}

export function createDropStale(defaultOptions: DropStaleOptions = {}): DropStaleController {
  const slots = new Map<string, KeySlot>();
  const cache = new TtlLruCache(defaultOptions.maxCacheSize ?? 100);
  let globalGeneration = 0;
  let disposed = false;

  const stats: DropStaleStats = {
    started: 0,
    completed: 0,
    aborted: 0,
    deduped: 0,
    cacheHits: 0,
    droppedLate: 0,
    errors: 0,
  };

  function getOrCreateSlot(key: string): KeySlot {
    let slot = slots.get(key);
    if (!slot) {
      slot = {
        latestGeneration: 0,
        active: null,
        debounced: null,
        lastLeadingRunAt: 0,
        leadingTimer: null,
      };
      slots.set(key, slot);
    }
    return slot;
  }

  function scheduleLeadingReset(
    key: string,
    slot: KeySlot,
    leadingRunAt: number,
    debounceMs: number
  ): void {
    if (slot.leadingTimer !== null) {
      clearTimeout(slot.leadingTimer);
      slot.leadingTimer = null;
    }

    slot.lastLeadingRunAt = leadingRunAt;
    if (debounceMs <= 0 || Number.isNaN(debounceMs)) {
      slot.lastLeadingRunAt = 0;
      return;
    }
    if (!Number.isFinite(debounceMs)) {
      return;
    }

    let timer: ReturnType<typeof setTimeout>;
    const reset = (): void => {
      if (slot.leadingTimer !== timer) {
        return;
      }
      const remaining = debounceMs - (Date.now() - leadingRunAt);
      if (remaining > 0) {
        timer = setTimeout(reset, Math.min(remaining, MAX_TIMEOUT_MS));
        slot.leadingTimer = timer;
        return;
      }
      slot.lastLeadingRunAt = 0;
      slot.leadingTimer = null;
      cleanupSlotIfIdle(key, slot);
    };

    timer = setTimeout(reset, Math.min(debounceMs, MAX_TIMEOUT_MS));
    slot.leadingTimer = timer;
  }

  function cleanupSlotIfIdle(key: string, slot: KeySlot): void {
    if (!slot.active && !slot.debounced && slot.lastLeadingRunAt === 0) {
      slots.delete(key);
    }
  }

  function cancelDebounce(slot: KeySlot, reason: StaleReason, countAbort: boolean): number | null {
    const pending = slot.debounced;
    if (!pending) {
      return null;
    }
    clearTimeout(pending.timer);
    if (pending.maxWaitTimer !== null) {
      clearTimeout(pending.maxWaitTimer);
    }
    slot.debounced = null;
    const firstScheduledAt = pending.firstScheduledAt;
    for (const waiter of pending.waiters) {
      settleWaiter(waiter, {
        status: 'stale',
        reason,
        generation: pending.generation,
      });
    }
    pending.waiters.clear();
    if (countAbort) {
      stats.aborted += 1;
    }
    return firstScheduledAt;
  }

  function abortActiveFlight(
    key: string,
    slot: KeySlot,
    reason: StaleReason
  ): boolean {
    const active = slot.active;
    if (!active || active.settled) {
      return false;
    }
    active.settled = true;
    slot.active = null;
    stats.aborted += 1;
    active.abortController.abort(new StaleRequestError(key, reason, active.generation));
    for (const waiter of active.waiters) {
      settleWaiter(waiter, {
        status: 'stale',
        reason,
        generation: active.generation,
      });
    }
    active.waiters.clear();
    return true;
  }

  function attachExternalSignal<T>(
    signal: AbortSignal | undefined,
    waiter: CallerWaiter<T>,
    onAbort: () => void
  ): void {
    if (!signal) {
      return;
    }
    const handler = (): void => {
      onAbort();
    };
    signal.addEventListener('abort', handler, { once: true });
    waiter.cleanupSignal = () => {
      signal.removeEventListener('abort', handler);
    };
  }

  function startFlight(
    key: string,
    slot: KeySlot,
    generation: number,
    payloadSignature: string,
    task: AsyncTask<unknown>,
    waiters: Set<CallerWaiter<unknown>>,
    cacheKey: string,
    cacheTtlMs: number
  ): void {
    if (disposed || slot.latestGeneration !== generation || waiters.size === 0) {
      const reason: StaleReason = disposed ? 'disposed' : 'superseded';
      for (const waiter of waiters) {
        settleWaiter(waiter, { status: 'stale', reason, generation });
      }
      waiters.clear();
      cleanupSlotIfIdle(key, slot);
      return;
    }

    const abortController = new AbortController();
    const flight: InFlightFlight = {
      generation,
      payloadSignature,
      abortController,
      waiters,
      cacheKey,
      cacheTtlMs,
      settled: false,
    };
    slot.active = flight;
    stats.started += 1;

    Promise.resolve()
      .then(() => task({ signal: abortController.signal, key, generation }))
      .then(
        (data) => {
          if (
            flight.settled ||
            disposed ||
            slot.latestGeneration !== generation ||
            abortController.signal.aborted
          ) {
            stats.droppedLate += 1;
            if (!flight.settled) {
              flight.settled = true;
              if (slot.active === flight) {
                slot.active = null;
              }
              const reason: StaleReason = disposed ? 'disposed' : 'superseded';
              for (const waiter of flight.waiters) {
                settleWaiter(waiter, { status: 'stale', reason, generation });
              }
              flight.waiters.clear();
            }
            cleanupSlotIfIdle(key, slot);
            return;
          }

          flight.settled = true;
          if (slot.active === flight) {
            slot.active = null;
          }
          if (flight.cacheTtlMs > 0) {
            cache.set(flight.cacheKey, key, data, flight.cacheTtlMs);
          }
          stats.completed += 1;
          for (const waiter of flight.waiters) {
            settleWaiter(waiter, {
              status: 'ok',
              data,
              deduped: waiter.deduped,
              fromCache: false,
              generation,
            });
          }
          flight.waiters.clear();
          cleanupSlotIfIdle(key, slot);
        },
        (error) => {
          if (
            flight.settled ||
            disposed ||
            slot.latestGeneration !== generation ||
            abortController.signal.aborted
          ) {
            if (!flight.settled) {
              flight.settled = true;
              if (slot.active === flight) {
                slot.active = null;
              }
              const reason: StaleReason = disposed ? 'disposed' : 'aborted';
              for (const waiter of flight.waiters) {
                settleWaiter(waiter, { status: 'stale', reason, generation });
              }
              flight.waiters.clear();
            }
            cleanupSlotIfIdle(key, slot);
            return;
          }

          flight.settled = true;
          if (slot.active === flight) {
            slot.active = null;
          }
          stats.errors += 1;
          for (const waiter of flight.waiters) {
            settleWaiter(waiter, {
              status: 'error',
              error,
              generation,
            });
          }
          flight.waiters.clear();
          cleanupSlotIfIdle(key, slot);
        }
      );
  }

  function runSafe<T>(
    key: string,
    task: AsyncTask<T>,
    options: RunOptions = {}
  ): Promise<RunSafeResult<T>> {
    if (disposed) {
      return Promise.resolve({
        status: 'stale',
        reason: 'disposed',
        generation: globalGeneration,
      });
    }

    if (options.signal?.aborted) {
      const existingSlot = slots.get(key);
      return Promise.resolve({
        status: 'stale',
        reason: 'aborted',
        generation: existingSlot ? existingSlot.latestGeneration : globalGeneration,
      });
    }

    const debounceMs = Math.max(0, options.debounceMs ?? defaultOptions.debounceMs ?? 0);
    const maxWaitMs = options.maxWaitMs ?? defaultOptions.maxWaitMs;
    const leading = options.leading ?? defaultOptions.leading ?? false;
    const immediate = options.immediate ?? false;
    const dedupe = options.dedupe ?? defaultOptions.dedupe ?? true;
    const cacheTtlMs = Math.max(0, options.cacheTtlMs ?? defaultOptions.cacheTtlMs ?? 0);
    const bypassCache = options.bypassCache ?? false;
    const serialize =
      options.serializePayload ?? defaultOptions.serializePayload ?? stableSerialize;

    const payloadSignature = serialize(options.payload);
    const cacheKey = `${key}\0${payloadSignature}`;
    const slot = getOrCreateSlot(key);

    if (dedupe && !immediate && slot.debounced && slot.debounced.payloadSignature === payloadSignature) {
      const pending = slot.debounced;
      stats.deduped += 1;
      return new Promise<RunSafeResult<T>>((resolve) => {
        const waiter: CallerWaiter<T> = {
          resolve,
          deduped: true,
          settled: false,
        };
        const typedWaiter = waiter as CallerWaiter<unknown>;
        pending.waiters.add(typedWaiter);
        attachExternalSignal(options.signal, waiter, () => {
          pending.waiters.delete(typedWaiter);
          settleWaiter(waiter, {
            status: 'stale',
            reason: 'aborted',
            generation: pending.generation,
          });
          if (pending.waiters.size === 0 && slot.debounced === pending) {
            cancelDebounce(slot, 'aborted', true);
            cleanupSlotIfIdle(key, slot);
          }
        });
      });
    }

    if (
      dedupe &&
      !slot.debounced &&
      slot.active &&
      !slot.active.settled &&
      slot.active.payloadSignature === payloadSignature
    ) {
      const active = slot.active;
      stats.deduped += 1;
      return new Promise<RunSafeResult<T>>((resolve) => {
        const waiter: CallerWaiter<T> = {
          resolve,
          deduped: true,
          settled: false,
        };
        const typedWaiter = waiter as CallerWaiter<unknown>;
        active.waiters.add(typedWaiter);
        attachExternalSignal(options.signal, waiter, () => {
          active.waiters.delete(typedWaiter);
          settleWaiter(waiter, {
            status: 'stale',
            reason: 'aborted',
            generation: active.generation,
          });
          if (active.waiters.size === 0 && slot.active === active) {
            abortActiveFlight(key, slot, 'aborted');
            cleanupSlotIfIdle(key, slot);
          }
        });
      });
    }

    if (cacheTtlMs > 0 && !bypassCache) {
      const cached = cache.get<T>(cacheKey);
      if (cached.hit) {
        cancelDebounce(slot, 'superseded', true);
        abortActiveFlight(key, slot, 'superseded');
        globalGeneration += 1;
        slot.latestGeneration = globalGeneration;
        stats.cacheHits += 1;
        cleanupSlotIfIdle(key, slot);
        return Promise.resolve({
          status: 'ok',
          data: cached.value,
          deduped: false,
          fromCache: true,
          generation: slot.latestGeneration,
        });
      }
    }

    const hadPendingDebounce = slot.debounced !== null;
    const previousFirstScheduledAt = cancelDebounce(slot, 'superseded', true);
    abortActiveFlight(key, slot, 'superseded');

    globalGeneration += 1;
    const generation = globalGeneration;
    slot.latestGeneration = generation;

    const now = Date.now();
    const shouldRunLeading =
      leading && !hadPendingDebounce && now - slot.lastLeadingRunAt >= debounceMs;
    const shouldExecuteImmediately = immediate || debounceMs <= 0 || shouldRunLeading;

    if (shouldExecuteImmediately) {
      if (leading) {
        scheduleLeadingReset(key, slot, now, debounceMs);
      }
      return new Promise<RunSafeResult<T>>((resolve) => {
        const waiter: CallerWaiter<T> = {
          resolve,
          deduped: false,
          settled: false,
        };
        const typedWaiter = waiter as CallerWaiter<unknown>;
        const waiters = new Set<CallerWaiter<unknown>>([typedWaiter]);
        attachExternalSignal(options.signal, waiter, () => {
          waiters.delete(typedWaiter);
          settleWaiter(waiter, {
            status: 'stale',
            reason: 'aborted',
            generation,
          });
          if (waiters.size === 0 && slot.active?.generation === generation) {
            abortActiveFlight(key, slot, 'aborted');
            cleanupSlotIfIdle(key, slot);
          }
        });
        startFlight(
          key,
          slot,
          generation,
          payloadSignature,
          task as AsyncTask<unknown>,
          waiters,
          cacheKey,
          cacheTtlMs
        );
      });
    }

    const firstScheduledAt = previousFirstScheduledAt ?? now;

    return new Promise<RunSafeResult<T>>((resolve) => {
      const waiter: CallerWaiter<T> = {
        resolve,
        deduped: false,
        settled: false,
      };
      const typedWaiter = waiter as CallerWaiter<unknown>;
      const waiters = new Set<CallerWaiter<unknown>>([typedWaiter]);

      const flush = (): void => {
        if (slot.debounced !== pending) {
          return;
        }
        clearTimeout(pending.timer);
        if (pending.maxWaitTimer !== null) {
          clearTimeout(pending.maxWaitTimer);
        }
        slot.debounced = null;
        startFlight(
          key,
          slot,
          pending.generation,
          pending.payloadSignature,
          pending.task,
          pending.waiters,
          pending.cacheKey,
          pending.cacheTtlMs
        );
      };

      const timer = setTimeout(flush, debounceMs);
      let maxWaitTimer: ReturnType<typeof setTimeout> | null = null;
      if (maxWaitMs !== undefined && maxWaitMs > 0) {
        const elapsed = now - firstScheduledAt;
        const remaining = Math.max(0, maxWaitMs - elapsed);
        maxWaitTimer = setTimeout(flush, remaining);
      }

      const pending: PendingDebounce = {
        generation,
        payloadSignature,
        task: task as AsyncTask<unknown>,
        cacheKey,
        cacheTtlMs,
        waiters,
        timer,
        maxWaitTimer,
        firstScheduledAt,
      };

      slot.debounced = pending;

      attachExternalSignal(options.signal, waiter, () => {
        pending.waiters.delete(typedWaiter);
        settleWaiter(waiter, {
          status: 'stale',
          reason: 'aborted',
          generation,
        });
        if (pending.waiters.size === 0 && slot.debounced === pending) {
          cancelDebounce(slot, 'aborted', true);
          cleanupSlotIfIdle(key, slot);
        }
      });
    });
  }

  async function run<T>(key: string, task: AsyncTask<T>, options?: RunOptions): Promise<T> {
    const result = await runSafe(key, task, options);
    if (result.status === 'ok') {
      return result.data;
    }
    if (result.status === 'stale') {
      throw new StaleRequestError(key, result.reason, result.generation);
    }
    throw result.error;
  }

  function abort(key: string, reason: StaleReason = 'aborted'): boolean {
    const slot = slots.get(key);
    if (!slot) {
      return false;
    }
    const cancelledDebounce = cancelDebounce(slot, reason, true) !== null;
    const cancelledActive = abortActiveFlight(key, slot, reason);
    if (cancelledDebounce || cancelledActive) {
      globalGeneration += 1;
      slot.latestGeneration = globalGeneration;
      cleanupSlotIfIdle(key, slot);
      return true;
    }
    return false;
  }

  function abortAll(reason: StaleReason = 'aborted'): number {
    let count = 0;
    for (const key of Array.from(slots.keys())) {
      if (abort(key, reason)) {
        count += 1;
      }
    }
    return count;
  }

  function invalidate(key?: string, payload?: unknown): void {
    if (key === undefined) {
      cache.clear();
      return;
    }
    if (arguments.length >= 2) {
      const serialize = defaultOptions.serializePayload ?? stableSerialize;
      const cacheKey = `${key}\0${serialize(payload)}`;
      cache.delete(cacheKey);
      return;
    }
    cache.deleteByKey(key);
  }

  function clearCache(): void {
    cache.clear();
  }

  function isPending(key: string): boolean {
    const slot = slots.get(key);
    if (!slot) {
      return false;
    }
    return Boolean((slot.active && !slot.active.settled) || slot.debounced);
  }

  function getPendingCount(): number {
    let count = 0;
    for (const slot of slots.values()) {
      if ((slot.active && !slot.active.settled) || slot.debounced) {
        count += 1;
      }
    }
    return count;
  }

  function getStats(): DropStaleStats {
    return { ...stats };
  }

  function resetStats(): void {
    stats.started = 0;
    stats.completed = 0;
    stats.aborted = 0;
    stats.deduped = 0;
    stats.cacheHits = 0;
    stats.droppedLate = 0;
    stats.errors = 0;
  }

  function dispose(): void {
    if (disposed) {
      return;
    }
    disposed = true;
    abortAll('disposed');
    for (const slot of slots.values()) {
      if (slot.leadingTimer !== null) {
        clearTimeout(slot.leadingTimer);
      }
    }
    slots.clear();
    cache.clear();
  }

  function channel<TPayload, TResult>(
    key: string,
    channelOptions: DropStaleOptions = {}
  ): DropStaleChannel<TPayload, TResult> {
    const mergeOptions = (
      payload: TPayload,
      callOptions?: ChannelRunOptions
    ): RunOptions => ({
      debounceMs: callOptions?.debounceMs ?? channelOptions.debounceMs,
      maxWaitMs: callOptions?.maxWaitMs ?? channelOptions.maxWaitMs,
      leading: callOptions?.leading ?? channelOptions.leading,
      immediate: callOptions?.immediate,
      dedupe: callOptions?.dedupe ?? channelOptions.dedupe,
      cacheTtlMs: callOptions?.cacheTtlMs ?? channelOptions.cacheTtlMs,
      bypassCache: callOptions?.bypassCache,
      signal: callOptions?.signal,
      serializePayload:
        callOptions?.serializePayload ?? channelOptions.serializePayload,
      payload,
    });

    return {
      key,
      run(payload, task, callOptions) {
        return run<TResult>(key, task, mergeOptions(payload, callOptions));
      },
      runSafe(payload, task, callOptions) {
        return runSafe<TResult>(key, task, mergeOptions(payload, callOptions));
      },
      abort(reason?: StaleReason) {
        return abort(key, reason);
      },
      invalidate(payload?: TPayload) {
        if (arguments.length >= 1) {
          const serialize =
            channelOptions.serializePayload ??
            defaultOptions.serializePayload ??
            stableSerialize;
          cache.delete(`${key}\0${serialize(payload)}`);
          return;
        }
        invalidate(key);
      },
      isPending() {
        return isPending(key);
      },
    };
  }

  return {
    run,
    runSafe,
    channel,
    abort,
    abortAll,
    invalidate,
    clearCache,
    isPending,
    getPendingCount,
    getStats,
    resetStats,
    dispose,
  };
}

export function createChannel<TPayload, TResult>(
  key: string,
  options: DropStaleOptions = {}
): DropStaleChannel<TPayload, TResult> {
  const controller = createDropStale(options);
  return controller.channel<TPayload, TResult>(key, options);
}
