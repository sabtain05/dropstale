export type StaleReason = 'superseded' | 'aborted' | 'disposed';

export type PayloadSerializer = (payload: unknown) => string;

export interface TaskContext {
  signal: AbortSignal;
  key: string;
  generation: number;
}

export type AsyncTask<T> = (context: TaskContext) => Promise<T> | T;

export interface DropStaleOptions {
  debounceMs?: number;
  maxWaitMs?: number;
  leading?: boolean;
  dedupe?: boolean;
  cacheTtlMs?: number;
  maxCacheSize?: number;
  serializePayload?: PayloadSerializer;
}

export interface RunOptions {
  payload?: unknown;
  debounceMs?: number;
  maxWaitMs?: number;
  leading?: boolean;
  immediate?: boolean;
  dedupe?: boolean;
  cacheTtlMs?: number;
  bypassCache?: boolean;
  signal?: AbortSignal;
  serializePayload?: PayloadSerializer;
}

export interface ChannelRunOptions extends Omit<RunOptions, 'payload'> {}

export interface OkResult<T> {
  status: 'ok';
  data: T;
  deduped: boolean;
  fromCache: boolean;
  generation: number;
}

export interface StaleResult {
  status: 'stale';
  reason: StaleReason;
  generation: number;
}

export interface ErrorResult {
  status: 'error';
  error: unknown;
  generation: number;
}

export type RunSafeResult<T> = OkResult<T> | StaleResult | ErrorResult;

export interface DropStaleStats {
  started: number;
  completed: number;
  aborted: number;
  deduped: number;
  cacheHits: number;
  droppedLate: number;
  errors: number;
}

export interface DropStaleChannel<TPayload, TResult> {
  readonly key: string;
  run(
    payload: TPayload,
    task: (context: TaskContext) => Promise<TResult> | TResult,
    options?: ChannelRunOptions
  ): Promise<TResult>;
  runSafe(
    payload: TPayload,
    task: (context: TaskContext) => Promise<TResult> | TResult,
    options?: ChannelRunOptions
  ): Promise<RunSafeResult<TResult>>;
  abort(reason?: StaleReason): boolean;
  invalidate(payload?: TPayload): void;
  isPending(): boolean;
}

export interface DropStaleController {
  run<T>(key: string, task: AsyncTask<T>, options?: RunOptions): Promise<T>;
  runSafe<T>(key: string, task: AsyncTask<T>, options?: RunOptions): Promise<RunSafeResult<T>>;
  channel<TPayload, TResult>(
    key: string,
    options?: DropStaleOptions
  ): DropStaleChannel<TPayload, TResult>;
  abort(key: string, reason?: StaleReason): boolean;
  abortAll(reason?: StaleReason): number;
  invalidate(key?: string, payload?: unknown): void;
  clearCache(): void;
  isPending(key: string): boolean;
  getPendingCount(): number;
  getStats(): DropStaleStats;
  resetStats(): void;
  dispose(): void;
}
