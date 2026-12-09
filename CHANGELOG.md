# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-09

### Added
- `createDropStale` controller with per-key automatic stale-request cancellation via `AbortController` and monotonic generation guards.
- `createChannel` and `controller.channel()` scoped typed channels for search bars, filters, and pagination tabs.
- `run` and `runSafe` execution methods with discriminated union results (`ok`, `stale`, `error`).
- Identical-payload in-flight request deduplication with reference-counted external `AbortSignal` multiplexing.
- Built-in debounce scheduler supporting `debounceMs`, `maxWaitMs`, `leading`, and per-call `immediate` bypass.
- Built-in O(1) TTL + LRU result cache (`cacheTtlMs`, `maxCacheSize`, `bypassCache`, `invalidate`, `clearCache`).
- Deterministic canonical payload serialization (`stableSerialize`) supporting nested objects, arrays, `Date`, `RegExp`, `Map`, `Set`, `URL`, `URLSearchParams`, `BigInt`, and circular references.
- Typed `StaleRequestError` with `isStaleError` and `isAbortError` guards.
- Runtime observability via `isPending`, `getPendingCount`, `getStats`, `resetStats`, `abort`, `abortAll`, and `dispose`.
- Dual ESM and CommonJS builds with full TypeScript declarations and zero runtime dependencies.
