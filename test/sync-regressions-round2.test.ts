import { describe, expect, test } from "bun:test";
import { Effect, Exit, Layer } from "effect";
import { AtomRegistry } from "effect/reactivity";
import { makeBoundedAssetCache, memoryAssetBackend, type AssetCacheBudget } from "../src/assets";
import {
  SyncStorage,
  SyncStore,
  makeMemoryDisk,
  memoryStorage,
  type StorageNamespace,
} from "../src/client";
import {
  ClientId,
  MutationId,
  SyncSeq,
  scopeId,
  syncSeqZero,
  type SyncPacket,
} from "../src/protocol";
import { SyncLog } from "../src/server";
import { syncLogBackends } from "./sync-log-backends";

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

describe("Sync regressions (checkpoint, compaction, eviction)", () => {
  test("R2-S1: stale upsert after deletion cannot resurrect record past persisted checkpoint", async () => {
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

          const upsert1: SyncPacket = {
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(1),
              entity: "thread",
              id: "a",
              scope: SCOPE_P1,
              op: "upsert",
              value: { title: "v1" },
              ackMutationId: null,
              at: 1,
            },
          };
          const delete2: SyncPacket = {
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(2),
              entity: "thread",
              id: "a",
              scope: SCOPE_P1,
              op: "delete",
              value: null,
              ackMutationId: null,
              at: 2,
            },
          };

          yield* tab1.apply(upsert1);
          yield* tab2.apply(upsert1);
          yield* tab2.apply(delete2);
          yield* tab2.flush;
          yield* tab1.flush;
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

    expect(reloaded.records.find((r) => r.id === "a")).toBeUndefined();
    expect(reloaded.meta._tag === "Some" ? reloaded.meta.value.syncSeq : null).toBe(
      SyncSeq.make(2),
    );
  });

  test("R2-S2: a read just before a put keeps the item warm and its recency reaches disk", async () => {
    const backend = memoryAssetBackend();
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const cache = yield* makeBoundedAssetCache(backend, smallAssetBudget);
        yield* cache.put("a", new Uint8Array(400), "image/webp");
        yield* cache.put("b", new Uint8Array(400), "image/webp");
        const read = yield* cache.get("a");
        const put = yield* cache.put("c", new Uint8Array(400), "image/webp");
        const saved = yield* backend.loadIndex;
        return {
          evicted: put.evicted,
          readAt: read?.lastUsedAt,
          savedA: saved.find((entry) => entry.key === "a")?.lastUsedAt,
          savedKeys: saved.map((entry) => entry.key).toSorted(),
        };
      }),
    );

    expect(result.evicted).toEqual(["b"]);
    expect(result.savedA).toBe(result.readAt);
    expect(result.savedKeys).toEqual(["a", "c"]);
  });

  test("R2-S3: stale ScopeEvict older than store cursor is ignored", async () => {
    const disk = makeMemoryDisk();
    const layer = SyncStore.layer({ persistDelay: "1 hour" }).pipe(
      Layer.provideMerge(memoryStorage({ disk, namespace: testNamespace })),
      Layer.provideMerge(AtomRegistry.layer),
    );

    const value = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const store = yield* SyncStore;
          const registry = yield* AtomRegistry.AtomRegistry;
          yield* store.hydrate;
          yield* store.apply({
            _tag: "Bootstrap",
            snapshot: {
              syncSeq: SyncSeq.make(2),
              schemaVersion: 1,
              records: [
                {
                  entity: "thread",
                  id: "t1",
                  scope: SCOPE_P1,
                  value: { title: "Keep me" },
                  updatedAt: 1,
                },
              ],
              serverTime: 2,
            },
          });
          yield* store.apply({ _tag: "ScopeEvict", scope: SCOPE_P1, syncSeq: SyncSeq.make(1) });
          return registry.get(store.entityAtom("thread", "t1"));
        }).pipe(Effect.provide(layer)),
      ),
    );

    expect(value).toEqual({ title: "Keep me" });
  });

  test("R2-S4: saveOutbox and saveMeta validate combined persisted auxiliary bytes against budget", async () => {
    const disk = makeMemoryDisk();
    const budget = { maxBytes: 220, maxTier1Groups: 10, maxTier1ItemsPerGroup: 10 };

    const exit = await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* SyncStorage;
        yield* storage.commit({ meta: { syncSeq: SyncSeq.make(1), schemaVersion: 1 } });
        return yield* storage
          .commit({
            outbox: {
              ops: [
                {
                  _tag: "Put",
                  mutation: {
                    envelope: {
                      mutationId: MutationId.make("m1"),
                      clientId: ClientId.make("c1"),
                      kind: "PostMessage",
                      payload: { text: "a".repeat(140) },
                      createdAt: 1,
                    },
                    patches: [],
                  },
                },
              ],
            },
          })
          .pipe(Effect.exit);
      }).pipe(Effect.provide(memoryStorage({ disk, namespace: testNamespace, budget }))),
    );

    expect(Exit.isFailure(exit)).toBe(true);
    expect(disk.totalBytes()).toBeLessThanOrEqual(budget.maxBytes);
  });

  test("R3-S1: ScopeEvict and ScopeHydrate at the current checkpoint persist cleanly", async () => {
    const disk = makeMemoryDisk();
    const layer = SyncStore.layer({ persistDelay: "1 hour" }).pipe(
      Layer.provideMerge(memoryStorage({ disk, namespace: testNamespace })),
      Layer.provideMerge(AtomRegistry.layer),
    );

    const remaining = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const store = yield* SyncStore;
          const storage = yield* SyncStorage;
          yield* store.hydrate;
          yield* store.apply({
            _tag: "Bootstrap",
            snapshot: {
              syncSeq: SyncSeq.make(5),
              schemaVersion: 1,
              records: [
                { entity: "thread", id: "t1", scope: SCOPE_P1, value: { ok: 1 }, updatedAt: 1 },
              ],
              serverTime: 5,
            },
          });
          yield* store.flush;
          yield* store.apply({ _tag: "ScopeEvict", scope: SCOPE_P1, syncSeq: SyncSeq.make(5) });
          yield* store.flush;
          return (yield* storage.loadSnapshot).records;
        }).pipe(Effect.provide(layer)),
      ),
    );

    expect(remaining.find((r) => r.id === "t1")).toBeUndefined();
  });

  test("R3-S3: delayed stale Bootstrap flush cannot regress disk cursor or resurrect deleted rows", async () => {
    const disk = makeMemoryDisk();
    const makeTab = () =>
      SyncStore.layer({ persistDelay: "1 hour" }).pipe(
        Layer.provideMerge(memoryStorage({ disk, namespace: testNamespace })),
        Layer.provideMerge(AtomRegistry.layer),
      );

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const ctxA = yield* Layer.build(makeTab());
          const ctxB = yield* Layer.build(makeTab());
          const tabA = yield* Effect.provide(
            Effect.gen(function* () {
              const s = yield* SyncStore;
              yield* s.hydrate;
              return s;
            }),
            ctxA,
          );
          const tabB = yield* Effect.provide(
            Effect.gen(function* () {
              const s = yield* SyncStore;
              yield* s.hydrate;
              return s;
            }),
            ctxB,
          );

          const boot1: SyncPacket = {
            _tag: "Bootstrap",
            snapshot: {
              syncSeq: SyncSeq.make(1),
              schemaVersion: 1,
              records: [
                { entity: "thread", id: "x", scope: SCOPE_P1, value: { v: 1 }, updatedAt: 1 },
              ],
              serverTime: 1,
            },
          };
          yield* tabA.apply(boot1);
          yield* tabB.apply(boot1);
          yield* tabB.apply({
            _tag: "Delta",
            delta: {
              seq: SyncSeq.make(2),
              entity: "thread",
              id: "x",
              scope: SCOPE_P1,
              op: "delete",
              value: null,
              ackMutationId: null,
              at: 2,
            },
          });
          yield* tabB.flush;
          yield* tabA.flush;
        }),
      ),
    );

    const after = await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* SyncStorage;
        return {
          records: (yield* storage.loadSnapshot).records,
          meta: (yield* storage.loadSnapshot).meta,
        };
      }).pipe(Effect.provide(memoryStorage({ disk, namespace: testNamespace }))),
    );

    expect(after.records.find((r) => r.id === "x")).toBeUndefined();
    expect(after.meta._tag === "Some" ? after.meta.value.syncSeq : null).toBe(SyncSeq.make(2));
  });
});

for (const backend of syncLogBackends) {
  describe(`SyncLog compaction regressions on ${backend.name}`, () => {
    test("R2-S5: SyncLog compacts on startup so repeated restarts never exceed maxRows", async () => {
      const database = backend.database();
      const budget = { maxRows: 3, maxAgeMs: 7 * 24 * 60 * 60 * 1000, compactEveryWrites: 100 };

      try {
        for (let i = 0; i < 6; i++) {
          const layer = database.open({ budget });
          await Effect.runPromise(
            Effect.gen(function* () {
              const log = yield* SyncLog;
              yield* log.append([
                {
                  entity: "item",
                  id: `id-${i}`,
                  scope: SCOPE_P1,
                  op: "upsert",
                  ownerId: null,
                  value: { i },
                },
              ]);
            }).pipe(Effect.provide(layer)),
          );
        }

        const layer = database.open({ budget });
        const stats = await Effect.runPromise(
          Effect.gen(function* () {
            const log = yield* SyncLog;
            return yield* log.stats;
          }).pipe(Effect.provide(layer)),
        );

        expect(stats.count).toBeLessThanOrEqual(3);
        expect(stats.floorSeq).toBeGreaterThan(syncSeqZero);
      } finally {
        database.close();
      }
    });
  });
}
