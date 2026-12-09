# dropstale

Zero-dependency, framework-agnostic request deduplicator and auto-canceling async controller built for UI search, filtering, and tab switching.

## The Problem

When users type rapidly into a search bar, click through pagination tabs, or toggle filter checkboxes back and forth, frontends fire overlapping network requests. Slower earlier responses often arrive after faster newer ones and overwrite fresh UI state. Manually wiring `AbortController`, debounce timers, and in-flight deduplication on every input is repetitive and prone to subtle race conditions and dangling promises.

## Why `dropstale`

- **Automatic Stale-Request Cancellation**: Every new call with a different payload for the same key aborts the previous in-flight `AbortController` and guards against late-arriving promises with a monotonic generation counter—even if the underlying fetcher ignores `AbortSignal`.
- **Smart Debounce + In-Flight Deduplication**: Combines configurable typing debounce (`debounceMs`, `maxWaitMs`, `leading`, `immediate`) with canonical payload matching. If two components request the exact same query simultaneously, only one network call runs and both callers share the result.
- **Reference-Counted Signal Multiplexing**: Pass an external `AbortSignal` (e.g., on component unmount). If one of two deduplicated callers aborts, the shared request stays alive for the remaining caller; once all callers abort, the underlying network request aborts.
- **Optional TTL + LRU Cache**: Toggle a filter ON → OFF → ON or switch Tab 1 → Tab 2 → Tab 1 with instant cache hits (`cacheTtlMs`, `maxCacheSize`).
- **Zero Framework Lock-In**: Works identically in vanilla TypeScript, React, Vue, Svelte, Solid, Angular, and Node.js (`>= 18`).

## Installation

```bash
npm install dropstale
```

## Quick Start

### Scoped Channel (`runSafe`)

`runSafe` returns a discriminated union (`status: 'ok' | 'stale' | 'error'`) so you never need `try/catch` boilerplate for canceled requests:

```ts
import { createChannel } from 'dropstale';

const search = createChannel<string, { items: string[] }>('product-search', {
  debounceMs: 200,
  maxWaitMs: 800,
  cacheTtlMs: 30_000,
});

async function onSearchInput(query: string) {
  const result = await search.runSafe(query, ({ signal }) =>
    fetch(`/api/products?q=${encodeURIComponent(query)}`, { signal }).then((res) =>
      res.json()
    )
  );

  if (result.status === 'ok') {
    renderProducts(result.data.items);
  } else if (result.status === 'error') {
    renderError(result.error);
  }
}
```

### Shared Controller (`run` + `isStaleError`)

```ts
import { createDropStale, isStaleError } from 'dropstale';

const requests = createDropStale({ cacheTtlMs: 15_000 });

async function loadTab(tabId: string, page: number) {
  try {
    const data = await requests.run(
      'orders-tab',
      ({ signal }) =>
        fetch(`/api/orders?tab=${tabId}&page=${page}`, { signal }).then((res) =>
          res.json()
        ),
      { payload: { tabId, page } }
    );
    renderOrders(data);
  } catch (error) {
    if (!isStaleError(error)) {
      renderError(error);
    }
  }
}
```

## Framework Examples

### React (`useEffect`)

```tsx
import { useEffect, useState } from 'react';
import { createChannel } from 'dropstale';

const userSearch = createChannel<string, User[]>('users', {
  debounceMs: 250,
  cacheTtlMs: 60_000,
});

export function UserSearch({ query }: { query: string }) {
  const [users, setUsers] = useState<User[]>([]);

  useEffect(() => {
    const unmount = new AbortController();

    userSearch
      .runSafe(
        query,
        ({ signal }) =>
          fetch(`/api/users?q=${encodeURIComponent(query)}`, { signal }).then((r) =>
            r.json()
          ),
        { signal: unmount.signal }
      )
      .then((res) => {
        if (res.status === 'ok') {
          setUsers(res.data);
        }
      });

    return () => unmount.abort();
  }, [query]);

  return <ul>{users.map((u) => <li key={u.id}>{u.name}</li>)}</ul>;
}
```

### Vue (`watch`)

```ts
import { ref, watch } from 'vue';
import { createChannel } from 'dropstale';

const filterChannel = createChannel<{ category: string; inStock: boolean }, Product[]>(
  'catalog-filter',
  { debounceMs: 150, cacheTtlMs: 20_000 }
);

const category = ref('all');
const inStock = ref(true);
const products = ref<Product[]>([]);

watch([category, inStock], async ([cat, stock], _old, onCleanup) => {
  const ac = new AbortController();
  onCleanup(() => ac.abort());

  const res = await filterChannel.runSafe(
    { category: cat, inStock: stock },
    ({ signal }) =>
      fetch(`/api/catalog?category=${cat}&inStock=${stock}`, { signal }).then((r) =>
        r.json()
      ),
    { signal: ac.signal }
  );

  if (res.status === 'ok') {
    products.value = res.data;
  }
});
```

### Svelte

```ts
import { writable } from 'svelte/store';
import { createChannel } from 'dropstale';

const tabChannel = createChannel<number, PageData>('articles-page', {
  cacheTtlMs: 30_000,
});

export const pageData = writable<PageData | null>(null);

export async function selectPage(page: number) {
  const res = await tabChannel.runSafe(page, ({ signal }) =>
    fetch(`/api/articles?page=${page}`, { signal }).then((r) => r.json())
  );
  if (res.status === 'ok') {
    pageData.set(res.data);
  }
}
```

## API Reference

### `createDropStale(defaultOptions?)`

Creates a controller instance managing keyed async operations.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `debounceMs` | `number` | `0` | Trailing debounce window in milliseconds. |
| `maxWaitMs` | `number` | `undefined` | Maximum wait time before forcing execution during continuous bursts. |
| `leading` | `boolean` | `false` | Execute immediately on the leading edge of a debounce window. |
| `dedupe` | `boolean` | `true` | Deduplicate concurrent calls with identical serialized payloads. |
| `cacheTtlMs` | `number` | `0` | Cache TTL in milliseconds (`0` disables caching). |
| `maxCacheSize` | `number` | `100` | Maximum number of entries in the built-in LRU cache. |
| `serializePayload` | `(payload: unknown) => string` | `stableSerialize` | Custom serializer for payload identity matching. |

### Controller Methods

- `run(key, task, options?)` → `Promise<T>`: Resolves with task output or rejects with `StaleRequestError` if superseded/aborted, or the underlying task error.
- `runSafe(key, task, options?)` → `Promise<RunSafeResult<T>>`: Never throws; resolves to `{ status: 'ok', data, deduped, fromCache, generation }`, `{ status: 'stale', reason, generation }`, or `{ status: 'error', error, generation }`.
- `channel(key, options?)` → `DropStaleChannel<TPayload, TResult>`: Creates a typed channel bound to `key`.
- `abort(key, reason?)` → `boolean`: Cancels any debounced or in-flight request for `key`.
- `abortAll(reason?)` → `number`: Cancels all pending requests across all keys.
- `invalidate(key?, payload?)`: Invalidates cache for a specific `(key, payload)`, an entire `key`, or the full cache.
- `clearCache()`: Clears all cached entries.
- `isPending(key)` → `boolean`: Returns `true` if `key` has an active or debounced request.
- `getPendingCount()` → `number`: Returns the count of keys with pending work.
- `getStats()` → `DropStaleStats`: Returns counters for `started`, `completed`, `aborted`, `deduped`, `cacheHits`, `droppedLate`, and `errors`.
- `resetStats()`: Resets all stat counters to zero.
- `dispose()`: Aborts all pending work, clears caches, and marks the controller disposed.

### Per-Call `RunOptions`

Extends `DropStaleOptions` with:
- `payload?: unknown`: Payload used for deduplication and caching.
- `immediate?: boolean`: Bypasses `debounceMs` for this call (e.g., pressing Enter).
- `bypassCache?: boolean`: Skips reading from cache while still updating it on success.
- `signal?: AbortSignal`: External caller abort signal (reference-counted across deduplicated callers).

### Error Guards & Helpers

- `StaleRequestError`: Thrown by `run()` when dropped (`code === 'DROPSTALE_STALE_REQUEST'`, `key`, `reason`, `generation`).
- `isStaleError(error)`: Type guard for `StaleRequestError`.
- `isAbortError(error)`: Returns `true` for `StaleRequestError` or standard `AbortError`.
- `stableSerialize(payload)`: Key-order-independent canonical serializer.

## License

MIT

---

<strong>A Sabtain Ali production</strong>
