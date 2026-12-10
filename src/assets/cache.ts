import { Clock, Effect, Schema, Semaphore } from "effect";
import {
  effectiveBudgetBytes,
  fitsSingleItemLimit,
  selectLruEvictions,
  type AssetCacheBudget,
  type SizedLruItem,
} from "../budget";

export class AssetCacheError extends Schema.TaggedError<AssetCacheError>()("AssetCacheError", {
  operation: Schema.String,
  message: Schema.String,
}) {}

export const toAssetCacheError = (operation: string, cause: unknown): AssetCacheError =>
  cause instanceof AssetCacheError
    ? cause
    : new AssetCacheError({
        operation,
        message: cause instanceof Error ? cause.message : String(cause ?? "Asset cache failed"),
      });

export interface CachedAsset {
  readonly key: string;
  readonly bytes: Uint8Array;
  readonly contentType: string;
  readonly lastUsedAt: number;
}

export interface AssetIndexEntry extends SizedLruItem {
  readonly contentType: string;
}

export interface AssetPutResult {
  readonly stored: boolean;
  readonly evicted: ReadonlyArray<string>;
  readonly totalBytes: number;
}

export interface AssetStats {
  readonly count: number;
  readonly totalBytes: number;
  readonly maxBytes: number;
}

export interface AssetBackend {
  readonly loadIndex: Effect.Effect<ReadonlyArray<AssetIndexEntry>, AssetCacheError>;
  readonly saveIndex: (
    entries: ReadonlyArray<AssetIndexEntry>,
  ) => Effect.Effect<void, AssetCacheError>;
  readonly readBlob: (
    key: string,
  ) => Effect.Effect<
    { readonly bytes: Uint8Array; readonly contentType: string } | undefined,
    AssetCacheError
  >;
  readonly writeBlob: (
    key: string,
    bytes: Uint8Array,
    contentType: string,
  ) => Effect.Effect<void, AssetCacheError>;
  readonly deleteBlobs: (keys: ReadonlyArray<string>) => Effect.Effect<void, AssetCacheError>;
  readonly wipeAll: Effect.Effect<void, AssetCacheError>;
  readonly quotaBytes?: Effect.Effect<number | undefined, AssetCacheError> | undefined;
  readonly untrackedBytes?: Effect.Effect<number, AssetCacheError> | undefined;
}

export interface BoundedAssetCache {
  readonly get: (key: string) => Effect.Effect<CachedAsset | undefined, AssetCacheError>;
  readonly has: (key: string) => Effect.Effect<boolean, AssetCacheError>;
  readonly put: (
    key: string,
    bytes: Uint8Array,
    contentType: string,
  ) => Effect.Effect<AssetPutResult, AssetCacheError>;
  readonly remove: (key: string) => Effect.Effect<void, AssetCacheError>;
  readonly sweep: Effect.Effect<ReadonlyArray<string>, AssetCacheError>;
  readonly wipe: Effect.Effect<void, AssetCacheError>;
  readonly stats: Effect.Effect<AssetStats, AssetCacheError>;
}

const totalBytesOf = (entries: ReadonlyMap<string, AssetIndexEntry>): number => {
  let sum = 0;
  for (const entry of entries.values()) sum += entry.bytes;
  return sum;
};

const recencyFlushIntervalMs = 1_000;

export const makeBoundedAssetCache = (backend: AssetBackend, budget: AssetCacheBudget) =>
  Effect.gen(function* () {
    const lock = yield* Semaphore.make(1);
    const serialized = lock.withPermits(1);
    const loaded = yield* backend.loadIndex.pipe(
      Effect.orElseSucceed((): ReadonlyArray<AssetIndexEntry> => []),
    );
    const index = new Map(loaded.map((entry) => [entry.key, entry]));
    let lastStamp = Math.max(0, ...loaded.map((entry) => entry.lastUsedAt));
    let lastFlushAt = 0;

    const stamp = Effect.map(Clock.currentTimeMillis, (now) => {
      lastStamp = Math.max(now, lastStamp + 1);
      return lastStamp;
    });

    const resolveCap = Effect.gen(function* () {
      const quota =
        backend.quotaBytes === undefined
          ? undefined
          : yield* backend.quotaBytes.pipe(Effect.orElseSucceed(() => undefined));
      return effectiveBudgetBytes(budget, quota);
    });

    const untrackedBytes =
      backend.untrackedBytes === undefined
        ? Effect.succeed(0)
        : backend.untrackedBytes.pipe(Effect.orElseSucceed(() => 0));

    const usedBytes = Effect.map(untrackedBytes, (untracked) => totalBytesOf(index) + untracked);

    const persistIndex = Effect.suspend(() => backend.saveIndex(Array.from(index.values()))).pipe(
      Effect.andThen(
        Effect.sync(() => {
          lastFlushAt = lastStamp;
        }),
      ),
    );

    const persistIndexBestEffort = Effect.ignore(persistIndex);

    const sweep = serialized(
      Effect.gen(function* () {
        const evict = selectLruEvictions(
          Array.from(index.values()),
          yield* untrackedBytes,
          yield* resolveCap,
        );
        if (evict.length === 0) return [] as ReadonlyArray<string>;
        for (const key of evict) index.delete(key);
        yield* backend.deleteBlobs(evict);
        yield* persistIndexBestEffort;
        return evict;
      }),
    );

    yield* sweep;

    const get = Effect.fn("BoundedAssetCache.get")(function* (key: string) {
      return yield* serialized(
        Effect.gen(function* () {
          const meta = index.get(key);
          if (meta === undefined) return undefined;
          const blob = yield* backend.readBlob(key);
          if (blob === undefined) {
            index.delete(key);
            yield* persistIndexBestEffort;
            return undefined;
          }
          const lastUsedAt = yield* stamp;
          index.set(key, { ...meta, lastUsedAt });
          if (lastUsedAt - lastFlushAt >= recencyFlushIntervalMs) yield* persistIndexBestEffort;
          return {
            key,
            bytes: blob.bytes,
            contentType: meta.contentType,
            lastUsedAt,
          } satisfies CachedAsset;
        }),
      );
    });

    const has = (key: string) => serialized(Effect.sync(() => index.has(key)));

    const put = Effect.fn("BoundedAssetCache.put")(function* (
      key: string,
      bytes: Uint8Array,
      contentType: string,
    ) {
      return yield* serialized(
        Effect.gen(function* () {
          const size = bytes.byteLength;
          const cap = yield* resolveCap;
          if (!fitsSingleItemLimit(budget, size) || size > cap) {
            return {
              stored: false,
              evicted: [],
              totalBytes: yield* usedBytes,
            } satisfies AssetPutResult;
          }
          const others = Array.from(index.values()).filter((entry) => entry.key !== key);
          const evict = selectLruEvictions(others, size + (yield* untrackedBytes), cap);
          for (const victim of evict) index.delete(victim);
          if (evict.length > 0) yield* backend.deleteBlobs(evict);
          const kept = others.filter((entry) => index.has(entry.key));
          const used = kept.reduce((sum, entry) => sum + entry.bytes, yield* untrackedBytes);
          if (used + size > cap) {
            yield* persistIndexBestEffort;
            return {
              stored: false,
              evicted: evict,
              totalBytes: yield* usedBytes,
            } satisfies AssetPutResult;
          }
          yield* backend.writeBlob(key, bytes, contentType);
          index.set(key, { key, bytes: size, contentType, lastUsedAt: yield* stamp });
          yield* persistIndex.pipe(
            Effect.tapError(() =>
              Effect.suspend(() => {
                index.delete(key);
                return backend.deleteBlobs([key]).pipe(Effect.ignore);
              }),
            ),
          );
          return {
            stored: true,
            evicted: evict,
            totalBytes: yield* usedBytes,
          } satisfies AssetPutResult;
        }),
      );
    });

    const remove = Effect.fn("BoundedAssetCache.remove")(function* (key: string) {
      return yield* serialized(
        Effect.gen(function* () {
          if (!index.delete(key)) return;
          yield* backend.deleteBlobs([key]);
          yield* persistIndexBestEffort;
        }),
      );
    });

    const wipe = serialized(
      Effect.suspend(() => {
        index.clear();
        return backend.wipeAll;
      }),
    );

    const stats = serialized(
      Effect.all({ maxBytes: resolveCap, totalBytes: usedBytes }).pipe(
        Effect.map(({ maxBytes, totalBytes }): AssetStats => ({
          count: index.size,
          totalBytes,
          maxBytes,
        })),
      ),
    );

    return {
      get,
      has,
      put,
      remove,
      sweep,
      wipe,
      stats,
    } satisfies BoundedAssetCache;
  });

export const memoryAssetBackend = (quotaBytes?: number): AssetBackend => {
  let savedIndex: ReadonlyArray<AssetIndexEntry> = [];
  const blobs = new Map<string, { readonly bytes: Uint8Array; readonly contentType: string }>();
  return {
    loadIndex: Effect.sync(() => savedIndex),
    saveIndex: (entries) =>
      Effect.sync(() => {
        savedIndex = entries;
      }),
    readBlob: (key) => Effect.sync(() => blobs.get(key)),
    writeBlob: (key, bytes, contentType) =>
      Effect.sync(() => {
        blobs.set(key, { bytes: new Uint8Array(bytes), contentType });
      }),
    deleteBlobs: (keys) =>
      Effect.sync(() => {
        for (const key of keys) blobs.delete(key);
      }),
    wipeAll: Effect.sync(() => {
      savedIndex = [];
      blobs.clear();
    }),
    quotaBytes: quotaBytes === undefined ? undefined : Effect.succeed(quotaBytes),
  };
};
