import type { StaleReason } from './types.js';

export class StaleRequestError extends Error {
  readonly code = 'DROPSTALE_STALE_REQUEST';
  readonly key: string;
  readonly reason: StaleReason;
  readonly generation: number;

  constructor(key: string, reason: StaleReason, generation: number) {
    super(`Request "${key}" was dropped (${reason})`);
    this.name = 'StaleRequestError';
    this.key = key;
    this.reason = reason;
    this.generation = generation;
    Object.setPrototypeOf(this, StaleRequestError.prototype);
  }
}

export function isStaleError(error: unknown): error is StaleRequestError {
  return (
    error instanceof StaleRequestError ||
    (typeof error === 'object' &&
      error !== null &&
      'code' in error &&
      (error as { code?: unknown }).code === 'DROPSTALE_STALE_REQUEST')
  );
}

export function isAbortError(error: unknown): boolean {
  if (isStaleError(error)) {
    return true;
  }
  if (typeof error === 'object' && error !== null && 'name' in error) {
    return (error as { name?: unknown }).name === 'AbortError';
  }
  return false;
}
