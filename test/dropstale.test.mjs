import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import {
  createDropStale,
  createChannel,
  StaleRequestError,
  isStaleError,
  isAbortError,
  stableSerialize,
} from '../dist/index.mjs';

const require = createRequire(import.meta.url);
const cjs = require('../dist/index.cjs');

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('dropstale', () => {
  it('aborts previous in-flight request when a newer payload arrives for the same key', async () => {
    const ctrl = createDropStale();
    const signals = [];
    const d1 = deferred();
    const d2 = deferred();

    const p1 = ctrl.runSafe(
      'search',
      ({ signal }) => {
        signals.push(signal);
        return d1.promise;
      },
      { payload: 're' }
    );

    const p2 = ctrl.runSafe(
      'search',
      ({ signal }) => {
        signals.push(signal);
        return d2.promise;
      },
      { payload: 'react' }
    );

    await delay(10);
    assert.equal(signals.length, 2);
    assert.equal(signals[0].aborted, true);
    assert.equal(signals[1].aborted, false);

    d2.resolve(['react']);
    d1.resolve(['re']);

    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(r1.status, 'stale');
    assert.equal(r1.reason, 'superseded');
    assert.equal(r2.status, 'ok');
    assert.deepEqual(r2.data, ['react']);
    assert.equal(ctrl.getStats().droppedLate, 1);
  });

  it('drops late-arriving responses even when the fetcher ignores AbortSignal', async () => {
    const ctrl = createDropStale();
    const rendered = [];

    const slow = ctrl.runSafe(
      'tab',
      async () => {
        await delay(80);
        return 'old-tab-data';
      },
      { payload: 1 }
    );

    await delay(10);

    const fast = ctrl.runSafe(
      'tab',
      async () => {
        await delay(15);
        return 'new-tab-data';
      },
      { payload: 2 }
    );

    const [rFast, rSlow] = await Promise.all([
      fast.then((res) => {
        if (res.status === 'ok') rendered.push(res.data);
        return res;
      }),
      slow.then((res) => {
        if (res.status === 'ok') rendered.push(res.data);
        return res;
      }),
    ]);

    assert.equal(rFast.status, 'ok');
    assert.equal(rFast.data, 'new-tab-data');
    assert.equal(rSlow.status, 'stale');
    assert.deepEqual(rendered, ['new-tab-data']);
  });

  it('deduplicates concurrent identical-payload requests and shares a single network call', async () => {
    const ctrl = createDropStale();
    let networkCalls = 0;
    const gate = deferred();

    const p1 = ctrl.runSafe(
      'filter',
      () => {
        networkCalls += 1;
        return gate.promise;
      },
      { payload: { page: 1, sort: 'asc' } }
    );

    const p2 = ctrl.runSafe(
      'filter',
      () => {
        networkCalls += 1;
        return gate.promise;
      },
      { payload: { sort: 'asc', page: 1 } }
    );

    gate.resolve({ items: [1, 2, 3] });
    const [r1, r2] = await Promise.all([p1, p2]);

    assert.equal(networkCalls, 1);
    assert.equal(r1.status, 'ok');
    assert.equal(r1.deduped, false);
    assert.equal(r2.status, 'ok');
    assert.equal(r2.deduped, true);
    assert.deepEqual(r1.data, r2.data);
    assert.equal(ctrl.getStats().deduped, 1);
  });

  it('supports disabling deduplication per call via dedupe: false', async () => {
    const ctrl = createDropStale();
    let calls = 0;
    const d1 = deferred();
    const d2 = deferred();

    const p1 = ctrl.runSafe(
      'refresh',
      () => {
        calls += 1;
        return d1.promise;
      },
      { payload: 'same', dedupe: false }
    );

    const p2 = ctrl.runSafe(
      'refresh',
      () => {
        calls += 1;
        return d2.promise;
      },
      { payload: 'same', dedupe: false }
    );

    d2.resolve('fresh');
    d1.resolve('old');

    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(calls, 2);
    assert.equal(r1.status, 'stale');
    assert.equal(r2.status, 'ok');
    assert.equal(r2.data, 'fresh');
  });

  it('multiplexes external AbortSignals across deduplicated callers without premature abort', async () => {
    const ctrl = createDropStale();
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const gate = deferred();
    let innerSignal;

    const p1 = ctrl.runSafe(
      'shared',
      ({ signal }) => {
        innerSignal = signal;
        return gate.promise;
      },
      { payload: 'x', signal: ac1.signal }
    );

    const p2 = ctrl.runSafe(
      'shared',
      () => gate.promise,
      { payload: 'x', signal: ac2.signal }
    );

    await delay(10);
    ac1.abort();
    const r1 = await p1;
    assert.equal(r1.status, 'stale');
    assert.equal(r1.reason, 'aborted');
    assert.equal(innerSignal.aborted, false);

    gate.resolve('shared-ok');
    const r2 = await p2;
    assert.equal(r2.status, 'ok');
    assert.equal(r2.data, 'shared-ok');
  });

  it('aborts underlying request once all deduplicated callers abort', async () => {
    const ctrl = createDropStale();
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const gate = deferred();
    let innerSignal;

    const p1 = ctrl.runSafe(
      'shared-abort',
      ({ signal }) => {
        innerSignal = signal;
        return gate.promise;
      },
      { payload: 'y', signal: ac1.signal }
    );

    const p2 = ctrl.runSafe(
      'shared-abort',
      () => gate.promise,
      { payload: 'y', signal: ac2.signal }
    );

    await delay(10);
    ac1.abort();
    assert.equal(innerSignal.aborted, false);
    ac2.abort();
    assert.equal(innerSignal.aborted, true);

    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(r1.status, 'stale');
    assert.equal(r2.status, 'stale');
    assert.equal(ctrl.isPending('shared-abort'), false);
  });

  it('debounces rapid typing into a single request and settles superseded callers cleanly', async () => {
    const ctrl = createDropStale({ debounceMs: 40 });
    const executed = [];

    const p1 = ctrl.runSafe('q', async () => {
      executed.push('a');
      return 'a';
    }, { payload: 'a' });

    await delay(15);
    const p2 = ctrl.runSafe('q', async () => {
      executed.push('ab');
      return 'ab';
    }, { payload: 'ab' });

    await delay(15);
    const p3 = ctrl.runSafe('q', async () => {
      executed.push('abc');
      return 'abc';
    }, { payload: 'abc' });

    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    assert.deepEqual(executed, ['abc']);
    assert.equal(r1.status, 'stale');
    assert.equal(r2.status, 'stale');
    assert.equal(r3.status, 'ok');
    assert.equal(r3.data, 'abc');
  });

  it('respects maxWaitMs during continuous typing bursts', async () => {
   const ctrl = createDropStale({ debounceMs: 150, maxWaitMs: 220 });
    const executed = [];

    const p1 = ctrl.runSafe('burst', async () => {
      executed.push('1');
      return '1';
    }, { payload: '1' });

    await delay(50);
    const p2 = ctrl.runSafe('burst', async () => {
      executed.push('2');
      return '2';
    }, { payload: '2' });

    await delay(50);
    const p3 = ctrl.runSafe('burst', async () => {
      executed.push('3');
      return '3';
    }, { payload: '3' });

    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    assert.equal(r1.status, 'stale');
    assert.equal(r2.status, 'stale');
    assert.equal(r3.status, 'ok');
    assert.deepEqual(executed, ['3']);
  });

  it('supports leading execution and immediate bypass', async () => {
    const ctrl = createDropStale({ debounceMs: 80, leading: true });
    let calls = 0;

    const r1 = await ctrl.runSafe(
      'lead',
      async () => {
        calls += 1;
        return 'first';
      },
      { payload: 'first' }
    );
    assert.equal(r1.status, 'ok');
    assert.equal(r1.data, 'first');
    assert.equal(calls, 1);

    const p2 = ctrl.runSafe(
      'lead',
      async () => {
        calls += 1;
        return 'second';
      },
      { payload: 'second' }
    );

    const r3 = await ctrl.runSafe(
      'lead',
      async () => {
        calls += 1;
        return 'enter-pressed';
      },
      { payload: 'enter-pressed', immediate: true }
    );

    const r2 = await p2;
    assert.equal(r2.status, 'stale');
    assert.equal(r3.status, 'ok');
    assert.equal(r3.data, 'enter-pressed');
    assert.equal(calls, 2);
  });

  it('releases idle key slots after leading debounce windows expire', async () => {
    const NativeMap = globalThis.Map;
    const nativeSetTimeout = globalThis.setTimeout;
    const nativeClearTimeout = globalThis.clearTimeout;
    const nativeNow = Date.now;
    const trackedMaps = [];
    const scheduledTimers = [];
    const cancelledTimers = new Set();
    const keyCount = 20;
    const startAt = 1000;
    let nextTimerId = 0;
    let requests;

    try {
      globalThis.Map = class extends NativeMap {
        constructor(...args) {
          super(...args);
          trackedMaps.push(this);
        }
      };
      globalThis.setTimeout = (callback, delayMs) => {
        const id = ++nextTimerId;
        scheduledTimers.push({ id, callback, delayMs });
        return id;
      };
      globalThis.clearTimeout = (id) => {
        cancelledTimers.add(id);
      };
      Date.now = () => startAt;

      const ctrl = createDropStale({ debounceMs: 25, leading: true });
      requests = Array.from({ length: keyCount }, (_, index) =>
        ctrl.runSafe(`unique-${index}`, () => index)
      );
    } finally {
      globalThis.Map = NativeMap;
      globalThis.setTimeout = nativeSetTimeout;
      globalThis.clearTimeout = nativeClearTimeout;
      Date.now = nativeNow;
    }

    await Promise.all(requests);

    const slotMap = trackedMaps.find((map) => map.size === keyCount);
    assert.ok(slotMap);
    assert.equal(scheduledTimers.length, keyCount);
    assert.ok(scheduledTimers.every((timer) => timer.delayMs === 25));

    Date.now = () => startAt + 25;
    try {
      for (const timer of scheduledTimers) {
        if (!cancelledTimers.has(timer.id)) {
          timer.callback();
        }
      }
    } finally {
      Date.now = nativeNow;
    }

    assert.equal(slotMap.size, 0);
  });

  it('serves identical-payload TTL cache hits and supports LRU eviction and invalidation', async () => {
    const ctrl = createDropStale({ cacheTtlMs: 200, maxCacheSize: 2 });
    let calls = 0;

    const fetchPage = (page) =>
      ctrl.runSafe(
        'pages',
        async () => {
          calls += 1;
          return `page-${page}`;
        },
        { payload: page }
      );

    const first = await fetchPage(1);
    assert.equal(first.status, 'ok');
    assert.equal(first.fromCache, false);

    const cached = await fetchPage(1);
    assert.equal(cached.status, 'ok');
    assert.equal(cached.fromCache, true);
    assert.equal(cached.data, 'page-1');
    assert.equal(calls, 1);

    await fetchPage(2);
    await fetchPage(3);
    assert.equal(calls, 3);

    const evicted = await fetchPage(1);
    assert.equal(evicted.status, 'ok');
    assert.equal(evicted.fromCache, false);
    assert.equal(calls, 4);

    ctrl.invalidate('pages', 1);
    const afterInvalidate = await fetchPage(1);
    assert.equal(afterInvalidate.status, 'ok');
    assert.equal(afterInvalidate.fromCache, false);
    assert.equal(calls, 5);
  });

  it('throws StaleRequestError from run() and identifies it with isStaleError and isAbortError', async () => {
    const ctrl = createDropStale();
    const d1 = deferred();

    const p1 = ctrl.run('req', () => d1.promise, { payload: 'a' });
    const p2 = ctrl.run('req', async () => 'b', { payload: 'b' });

    await assert.rejects(p1, (err) => {
      assert.equal(err instanceof StaleRequestError, true);
      assert.equal(isStaleError(err), true);
      assert.equal(isAbortError(err), true);
      assert.equal(err.key, 'req');
      assert.equal(err.reason, 'superseded');
      return true;
    });

    assert.equal(await p2, 'b');
    assert.equal(isAbortError({ name: 'AbortError' }), true);
    assert.equal(isStaleError(new Error('network')), false);
  });

  it('propagates real task errors to active callers and drops stale errors', async () => {
    const ctrl = createDropStale();
    const boom = new Error('500 Internal Server Error');

    const res = await ctrl.runSafe('err', async () => {
      throw boom;
    });
    assert.equal(res.status, 'error');
    assert.equal(res.error, boom);
    assert.equal(ctrl.getStats().errors, 1);

    const d1 = deferred();
    const p1 = ctrl.runSafe('err-stale', () => d1.promise, { payload: 1 });
    const p2 = ctrl.runSafe('err-stale', async () => 'recovered', { payload: 2 });
    d1.reject(new Error('stale failure'));

    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(r1.status, 'stale');
    assert.equal(r2.status, 'ok');
    assert.equal(r2.data, 'recovered');
  });

  it('keeps independent keys isolated and supports scoped channels', async () => {
    const search = createChannel('search', { cacheTtlMs: 500 });
    const tabs = createChannel('tabs');

    const dSearch = deferred();
    const pSearch = search.runSafe('shoes', () => dSearch.promise);
    const pTab = tabs.runSafe(2, async () => 'tab-2');

    assert.equal(search.isPending(), true);
    const rTab = await pTab;
    assert.equal(rTab.status, 'ok');
    assert.equal(rTab.data, 'tab-2');
    assert.equal(search.isPending(), true);

    dSearch.resolve(['sneakers']);
    const rSearch = await pSearch;
    assert.equal(rSearch.status, 'ok');
    assert.deepEqual(rSearch.data, ['sneakers']);
    assert.equal(search.isPending(), false);
  });

  it('handles abort, abortAll, dispose, and pre-aborted signals cleanly', async () => {
    const ctrl = createDropStale();
    const preAborted = new AbortController();
    preAborted.abort();

    const rPre = await ctrl.runSafe('pre', async () => 'nope', { signal: preAborted.signal });
    assert.equal(rPre.status, 'stale');
    assert.equal(rPre.reason, 'aborted');

    const d1 = deferred();
    const d2 = deferred();
    const p1 = ctrl.runSafe('k1', () => d1.promise, { payload: 1 });
    const p2 = ctrl.runSafe('k2', () => d2.promise, { payload: 2 });
    assert.equal(ctrl.getPendingCount(), 2);

    assert.equal(ctrl.abort('k1'), true);
    assert.equal(ctrl.abort('nonexistent'), false);
    assert.equal(ctrl.getPendingCount(), 1);

    ctrl.dispose();
    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(r1.status, 'stale');
    assert.equal(r1.reason, 'aborted');
    assert.equal(r2.status, 'stale');
    assert.equal(r2.reason, 'disposed');

    const afterDispose = await ctrl.runSafe('k3', async () => 'x');
    assert.equal(afterDispose.status, 'stale');
    assert.equal(afterDispose.reason, 'disposed');
  });

  it('serializes complex and circular payloads deterministically', () => {
    assert.equal(
      stableSerialize({ b: 2, a: [1, { y: true, x: null }] }),
      stableSerialize({ a: [1, { x: null, y: true }], b: 2 })
    );
    assert.equal(
      stableSerialize(new URLSearchParams('b=2&a=1')),
      stableSerialize(new URLSearchParams('a=1&b=2'))
    );
    assert.equal(
      stableSerialize(new Set(['b', 'a'])),
      stableSerialize(new Set(['a', 'b']))
    );
    assert.equal(
      stableSerialize(new Map([['b', 2], ['a', 1]])),
      stableSerialize(new Map([['a', 1], ['b', 2]]))
    );
    const circular = { name: 'self' };
    circular.self = circular;
    assert.equal(stableSerialize(circular), '{"name":"self","self":[Circular]}');
  });

  it('exports identical runtime API in both ESM and CommonJS builds', async () => {
    assert.equal(typeof cjs.createDropStale, 'function');
    assert.equal(typeof cjs.createChannel, 'function');
    assert.equal(typeof cjs.StaleRequestError, 'function');
    assert.equal(typeof cjs.isStaleError, 'function');
    assert.equal(typeof cjs.isAbortError, 'function');
    assert.equal(typeof cjs.stableSerialize, 'function');

    const cjsCtrl = cjs.createDropStale();
    const res = await cjsCtrl.runSafe('cjs-test', async () => 42, { payload: 'ok' });
    assert.equal(res.status, 'ok');
    assert.equal(res.data, 42);
  });
});
