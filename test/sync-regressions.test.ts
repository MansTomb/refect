import { describe, expect, test } from "bun:test";
import { Deferred, Effect, Exit, Fiber, Layer, Stream } from "effect";
import { AtomRegistry } from "effect/reactivity";
import {
  AssetCacheError,
  makeBoundedAssetCache,
  memoryAssetBackend,
  type AssetBackend,
  type AssetCacheBudget,
  type AssetIndexEntry,
} from "../src/assets";
import {
  SyncClient,
  SyncStorage,
  SyncStore,
  makeMemoryDisk,
  memoryStorage,
  type StorageNamespace,
} from "../src/client";
import {
  SyncSeq,
  scopeId,
  syncSeqZero,
  type ScopeId,
  type SyncBootstrap,
  type SyncPacket,
} from "../src/protocol";
import { SyncLog, makeSyncHub, type VisibilityPolicy } from "../src/server";
import { syncLogBackends } from "./sync-log-backends";

const SCOPE_A = scopeId("repo", "A");
const SCOPE_B = scopeId("repo", "B");
const SCOPE_P1 = scopeId("repo", "p1");

const smallAssetBudget: AssetCacheBudget = {
  maxBytes: 1000,
  maxQuotaFraction: 1,
  maxSingleItemBytes: 900,
};

const testNamespace: StorageNamespace = {
  appNamespace: "app",
  userId: "u1",
  schemaVersion: 1,
};

describe("Sync regressions (concurrency, cursor, storage)", () => {
  test("S1: concurrent asset puts serialize accounting and never exceed maxBytes", async () => {
    const blobs = new Map<string, Uint8Array>();
    let savedIndex: ReadonlyArray<AssetIndexEntry> = [];
    const backend: AssetBackend = {
      loadIndex: Effect.sync(() => savedIndex),
      saveIndex: (entries) =>
        Effect.yieldNow.pipe(
          Effect.andThen(
            Effect.sync(() => {
              savedIndex = entries;
            }),
          ),
        ),
      readBlob: (key) =>
        Effect.sync(() => {
          const bytes = blobs.get(key);
          return bytes === undefined ? undefined : { bytes, contentType: "image/webp" };
        }),
      writeBlob: (key, bytes) =>
        Effect.yieldNow.pipe(
          Effect.andThen(
            Effect.sync(() => {
              blobs.set(key, new Uint8Array(bytes));
            }),
          ),
        ),
      deleteBlobs: (keys) =>
        Effect.sync(() => {
          for (const key of keys) blobs.delete(key);
        }),
      wipeAll: Effect.sync(() => {
        blobs.clear();
        savedIndex = [];
      }),
    };

    const stats = await Effect.runPromise(
      Effect.gen(function* () {
        const cache = yield* makeBoundedAssetCache(backend, smallAssetBudget);
        yield* Effect.all(
          [
            cache.put("a", new Uint8Array(800), "image/webp"),
            cache.put("b", new Uint8Array(800), "image/webp"),
          ],
          { concurrency: "unbounded" },
        );
        return yield* cache.stats;
      }),
    );

    let actualBytes = 0;
    for (const value of blobs.values()) actualBytes += value.byteLength;
    expect(actualBytes).toBeLessThanOrEqual(1000);
    expect(stats.totalBytes).toBe(actualBytes);
    expect(blobs.size).toBe(1);
  });

  test("S7: failed saveIndex rolls back written blob and propagates error", async () => {
    const base = memoryAssetBackend();
    let failSave = true;
    const failingBackend: AssetBackend = {
      ...base,
      saveIndex: (entries) =>
        failSave
          ? Effect.fail(new AssetCacheError({ operation: "saveIndex", message: "disk full" }))
          : base.saveIndex(entries),
    };

    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const cache = yield* makeBoundedAssetCache(failingBackend, smallAssetBudget);
        const exit = yield* cache.put("a", new Uint8Array(800), "image/webp").pipe(Effect.exit);
        failSave = false;
        const blobAfterFail = yield* base.readBlob("a");
        const stats = yield* cache.stats;
        return { exit, blobAfterFail, stats };
      }),
    );

    expect(Exit.isFailure(result.exit)).toBe(true);
    expect(result.blobAfterFail).toBeUndefined();
    expect(result.stats.totalBytes).toBe(0);
  });

  test("S3: stale tab flush cannot overwrite newer record or regress stored syncSeq", async () => {
    const disk = makeMemoryDisk();
    const makeTab = () =>
      SyncStore.layer({ persistDelay: "1 hour" }).pipe(
        Layer.provideMerge(memoryStorage({ disk, namespace: testNamespace })),
        Layer.provideMerge(AtomRegistry.layer),
      );

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const ctx1 = yield* Layer.build(makeTab());
          const ctx2 = yield* Layer.build(makeTab());
          const tab1 = yield* Effect.provide(
            Effect.gen(function* () {
              const store = yield* SyncStore;
              yield* store.hydrate;
              return store;
            }),
            ctx1,
          );
          const tab2 = yield* Effect.provide(
            Effect.gen(function* () {
              const store = yield* SyncStore;
              yield* store.hydrate;
              return store;
            }),
            ctx2,
          );

          yield* tab1.apply({
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(1),
              entity: "thread",
              id: "a",
              scope: SCOPE_P1,
              op: "upsert",
              value: { version: "v1" },
              ackMutationId: null,
              at: 1,
            },
          });

          yield* tab2.apply({
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(2),
              entity: "thread",
              id: "a",
              scope: SCOPE_P1,
              op: "upsert",
              value: { version: "v2" },
              ackMutationId: null,
              at: 2,
            },
          });
          yield* tab2.flush;
          yield* tab1.flush;

          yield* tab2.apply({
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(3),
              entity: "thread",
              id: "b",
              scope: SCOPE_P1,
              op: "upsert",
              value: { version: "v3" },
              ackMutationId: null,
              at: 3,
            },
          });
          yield* tab2.flush;
        }),
      ),
    );

    const reloaded = await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* SyncStorage;
        const records = (yield* storage.loadSnapshot).records;
        const meta = (yield* storage.loadSnapshot).meta;
        return { records, meta };
      }).pipe(Effect.provide(memoryStorage({ disk, namespace: testNamespace }))),
    );

    const aRecord = reloaded.records.find((r) => r.id === "a");
    expect(aRecord?.value).toEqual({ version: "v2" });
    expect(reloaded.meta._tag === "Some" ? reloaded.meta.value.syncSeq : null).toBe(
      SyncSeq.make(3),
    );
  });

  test("S4: Tier-0 eviction keeps persisted syncSeq at 0 across later incremental flushes", async () => {
    const disk = makeMemoryDisk();
    const budget = { maxBytes: 500, maxTier1Groups: 10, maxTier1ItemsPerGroup: 10 };
    const layer = SyncStore.layer({
      persistDelay: "1 hour",
      tierOf: () => 0,
    }).pipe(
      Layer.provideMerge(memoryStorage({ disk, namespace: testNamespace, budget })),
      Layer.provideMerge(AtomRegistry.layer),
    );

    const metaSeq = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const store = yield* SyncStore;
          const storage = yield* SyncStorage;
          yield* store.hydrate;

          yield* store.apply({
            _tag: "Bootstrap",
            snapshot: {
              syncSeq: SyncSeq.make(1),
              schemaVersion: 1,
              records: [
                { entity: "cfg", id: "1", scope: null, value: "x".repeat(220), updatedAt: 1 },
                { entity: "cfg", id: "2", scope: null, value: "y".repeat(220), updatedAt: 2 },
              ],
              serverTime: 2,
            },
          });
          yield* store.flush;

          yield* store.apply({
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(2),
              entity: "cfg",
              id: "3",
              scope: null,
              op: "upsert",
              value: "ok",
              ackMutationId: null,
              at: 3,
            },
          });
          yield* store.flush;

          const meta = (yield* storage.loadSnapshot).meta;
          return meta._tag === "Some" ? meta.value.syncSeq : null;
        }).pipe(Effect.provide(layer)),
      ),
    );

    expect(metaSeq).toBe(syncSeqZero);
  });

  test("S5: mutate fails and undoes optimistic state when outbox exceeds storage budget", async () => {
    const disk = makeMemoryDisk();
    const budget = { maxBytes: 400, maxTier1Groups: 10, maxTier1ItemsPerGroup: 10 };
    const layer = SyncClient.layerMemory({
      disk,
      namespace: testNamespace,
      budget,
    }).pipe(Layer.provideMerge(AtomRegistry.layer));

    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const client = yield* SyncClient;
          const registry = yield* AtomRegistry.AtomRegistry;
          const exit = yield* client
            .mutate({
              kind: "PostMessage",
              payload: { body: "z".repeat(1200) },
              patches: [
                {
                  _tag: "Upsert",
                  entity: "thread",
                  id: "t-oversize",
                  scope: SCOPE_P1,
                  value: { title: "Should not linger" },
                },
              ],
            })
            .pipe(Effect.exit);
          const pending = yield* client.pending;
          const atomVal = registry.get(client.entityAtom("thread", "t-oversize"));
          return { exit, pending, atomVal };
        }).pipe(Effect.provide(layer)),
      ),
    );

    expect(Exit.isFailure(result.exit)).toBe(true);
    expect(result.pending.length).toBe(0);
    expect(result.atomVal).toBeUndefined();
  });
});

for (const backend of syncLogBackends) {
  describe(`SyncLog regressions on ${backend.name}`, () => {
    test("S2: ScopeGranted does not advance replay cursor past queued rows in other scopes", async () => {
      const layer = backend.layer();

      const packets = await Effect.runPromise(
        Effect.gen(function* () {
          const scopes = new Set<ScopeId>([SCOPE_B]);
          const policy: VisibilityPolicy<{ readonly id: string }> = {
            viewerId: (v) => v.id,
            canSee: (_v, row) =>
              Effect.succeed(row.scope === null || scopes.has(row.scope) ? "visible" : "hidden"),
            bootstrap: (_v, syncSeq) =>
              Effect.succeed({
                syncSeq,
                schemaVersion: 1,
                records: [],
                serverTime: 1,
              } satisfies SyncBootstrap),
            hydrateScope: (_v, scope) =>
              Effect.succeed([{ entity: "item", id: "a1", scope, value: { v: 1 }, updatedAt: 1 }]),
          };

          const hub = yield* makeSyncHub(policy);
          const ready = yield* Deferred.make<void>();
          const seen: Array<SyncPacket> = [];
          const done = yield* Deferred.make<void>();

          const fiber = yield* hub
            .streamFor({ id: "u1" }, syncSeqZero, {
              activeScopes: [{ scope: SCOPE_B, sinceSeq: syncSeqZero }],
            })
            .pipe(
              Stream.tap((packet) => {
                seen.push(packet);
                if (packet._tag === "ScopeHydrate" && packet.scope === SCOPE_B) {
                  return Deferred.succeed(ready, undefined);
                }
                if (packet._tag === "Delta" && packet.delta.id === "b1") {
                  return Deferred.succeed(done, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.forkChild,
            );

          yield* Deferred.await(ready);
          scopes.add(SCOPE_A);
          yield* hub.grantScope("u1", SCOPE_A);
          yield* hub.withTransaction((record) =>
            record([
              {
                entity: "item",
                id: "b1",
                scope: SCOPE_B,
                op: "upsert",
                ownerId: null,
                value: { ok: true },
              },
            ]),
          );

          yield* Deferred.await(done);
          yield* Fiber.interrupt(fiber);
          return seen;
        }).pipe(Effect.provide(layer)),
      );

      expect(packets.some((p) => p._tag === "ScopeHydrate" && p.scope === SCOPE_A)).toBe(true);
      expect(packets.some((p) => p._tag === "Delta" && p.delta.id === "b1")).toBe(true);
    });

    test("S6: compaction preserves scope A tombstone when entity moves to scope B", async () => {
      const layer = backend.layer();

      const rows = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;

          yield* log.append([
            {
              entity: "item",
              id: "x",
              scope: SCOPE_A,
              op: "upsert",
              ownerId: null,
              value: { v: 1 },
            },
            {
              entity: "item",
              id: "x",
              scope: SCOPE_A,
              op: "delete",
              ownerId: null,
              value: null,
            },
            {
              entity: "item",
              id: "x",
              scope: SCOPE_B,
              op: "upsert",
              ownerId: null,
              value: { v: 2 },
            },
          ]);

          yield* log.compact({ ackRetentionMs: -60_000 });
          const read = yield* log.readSince(SyncSeq.make(1));
          return read._tag === "Rows" ? read.rows : [];
        }).pipe(Effect.provide(layer)),
      );

      expect(rows.some((r) => r.scope === SCOPE_A && r.op === "delete")).toBe(true);
      expect(rows.some((r) => r.scope === SCOPE_B && r.op === "upsert")).toBe(true);
    });
  });
}
