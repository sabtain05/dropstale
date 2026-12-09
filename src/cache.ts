interface CacheEntry {
  key: string;
  value: unknown;
  expiresAt: number;
}

export class TtlLruCache {
  private readonly store = new Map<string, CacheEntry>();
  private readonly maxSize: number;

  constructor(maxSize: number) {
    this.maxSize = Math.max(1, Math.floor(maxSize));
  }

  get<T>(cacheKey: string): { hit: true; value: T } | { hit: false } {
    const entry = this.store.get(cacheKey);
    if (!entry) {
      return { hit: false };
    }
    if (Date.now() >= entry.expiresAt) {
      this.store.delete(cacheKey);
      return { hit: false };
    }
    this.store.delete(cacheKey);
    this.store.set(cacheKey, entry);
    return { hit: true, value: entry.value as T };
  }

  set(cacheKey: string, key: string, value: unknown, ttlMs: number): void {
    if (ttlMs <= 0) {
      return;
    }
    if (this.store.has(cacheKey)) {
      this.store.delete(cacheKey);
    } else if (this.store.size >= this.maxSize) {
      const oldestKey = this.store.keys().next().value;
      if (oldestKey !== undefined) {
        this.store.delete(oldestKey);
      }
    }
    this.store.set(cacheKey, {
      key,
      value,
      expiresAt: Date.now() + ttlMs,
    });
  }

  delete(cacheKey: string): void {
    this.store.delete(cacheKey);
  }

  deleteByKey(key: string): void {
    for (const [cacheKey, entry] of this.store.entries()) {
      if (entry.key === key) {
        this.store.delete(cacheKey);
      }
    }
  }

  clear(): void {
    this.store.clear();
  }
}
