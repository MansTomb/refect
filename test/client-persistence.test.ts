import { describe, expect, test } from "bun:test";
import { Context, Deferred, Effect, Fiber, Layer, Option } from "effect";
import { AtomRegistry } from "effect/reactivity";
import type { PendingMutation, StorageNamespace } from "../src/client/model";
import {
  SyncStorage,
  makeMemoryDisk,
  makeSyncStorage,
  memoryDriver,
  memoryStorage,
  type MemoryDisk,
  type StorageDriver,
} from "../src/client/storage";
import { SyncStore } from "../src/client/store";
import { ClientId, MutationId, SyncSeq, scopeId, type SyncRecord } from "../src/protocol";
import { read, record, registryLayer, runTest } from "./client-harness";

const namespace: StorageNamespace = { appNamespace: "app", userId: "u-1", schemaVersion: 1 };

const s = (id: string) => scopeId("repo", id);

const mutation = (id: string, entityId = "t-1"): PendingMutation => ({
  envelope: {
    mutationId: MutationId.make(id),
    clientId: ClientId.make("c-1"),
    kind: "thread.rename",
    payload: { id: entityId },
    createdAt: 0,
  },
  patches: [{ _tag: "Upsert", entity: "thread", id: entityId, scope: s("zerno"), value: id }],
});

const bulkyMutation = (id: string): PendingMutation => ({
  ...mutation(id),
  envelope: { ...mutation(id).envelope, payload: { id: "t-1", note: "m".repeat(600) } },
});

const bootstrap = (syncSeq: number, records: ReadonlyArray<SyncRecord>) => ({
  _tag: "Bootstrap" as const,
  snapshot: { syncSeq: SyncSeq.make(syncSeq), schemaVersion: 1, records, serverTime: 0 },
});

const smallBudget = (maxBytes: number) => ({
  maxBytes,
  maxTier1Groups: 10,
  maxTier1ItemsPerGroup: 10,
});

const openStorage = (disk: MemoryDisk, budget?: { readonly maxBytes: number }) =>
  Effect.map(
    Layer.build(
      memoryStorage({
        disk,
        namespace,
        ...(budget === undefined ? {} : { budget: smallBudget(budget.maxBytes) }),
      }),
    ),
    (context) => Context.get(context, SyncStorage),
  );

const openStore = Effect.fnUntraced(function* (
  disk: MemoryDisk,
  options: {
    readonly canonicalWriter?: boolean;
    readonly driver?: StorageDriver;
    readonly maxBytes?: number;
  } = {},
) {
  const registry = AtomRegistry.make();
  const storage =
    options.driver === undefined
      ? memoryStorage({
          disk,
          namespace,
          ...(options.maxBytes === undefined ? {} : { budget: smallBudget(options.maxBytes) }),
        })
      : Layer.effect(SyncStorage, makeSyncStorage({ driver: options.driver, namespace }));
  const layer = SyncStore.layer({
    persistDelay: "1 hour",
    ...(options.canonicalWriter === undefined ? {} : { canonicalWriter: options.canonicalWriter }),
  }).pipe(Layer.provideMerge(storage), Layer.provide(registryLayer(registry)));
  const context = yield* Layer.build(layer);
  return { store: Context.get(context, SyncStore), registry };
});

describe("canonical cache persistence", () => {
  test("hydration reads records, checkpoint and outbox from one consistent snapshot", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const seed = yield* openStore(disk);
        yield* seed.store.hydrate;
        yield* seed.store.apply(bootstrap(3, [record("thread", "t-1", s("zerno"), "old")]));
        yield* seed.store.flush;

        const gate = yield* Deferred.make<void>();
        const base = memoryDriver(disk, namespace);
        const slowDriver: StorageDriver = {
          ...base,
          readSnapshot: Effect.flatMap(base.readSnapshot, (snapshot) =>
            Effect.as(Deferred.await(gate), snapshot),
          ),
        };
        const reader = yield* openStore(disk, { driver: slowDriver });
        const hydrating = yield* Effect.forkChild(reader.store.hydrate);
        yield* Effect.yieldNow;

        const writer = yield* openStorage(disk);
        yield* writer.commit({
          replaceAll: true,
          puts: [{ record: record("thread", "t-2", s("zerno"), "new"), tier: 1 }],
          meta: { syncSeq: SyncSeq.make(9), schemaVersion: 1 },
        });
        yield* Deferred.succeed(gate, undefined);
        const status = yield* Fiber.join(hydrating);

        expect(status.syncSeq).toBe(SyncSeq.make(3));
        expect(read(reader.registry, reader.store.entityAtom("thread", "t-1"))).toBe("old");
        expect(read(reader.registry, reader.store.entityAtom("thread", "t-2"))).toBeUndefined();
      }),
    ));

  test("two tabs enqueuing and settling local mutations never overwrite each other's outbox", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const first = yield* openStore(disk);
        const second = yield* openStore(disk, { canonicalWriter: false });
        yield* first.store.hydrate;
        yield* second.store.hydrate;

        yield* first.store.enqueue(mutation("m-a"));
        yield* second.store.enqueue(mutation("m-b"));
        yield* first.store.enqueue(mutation("m-c", "t-2"));
        yield* first.store.settle(MutationId.make("m-a"), {
          _tag: "Rejected",
          code: "denied",
          message: "No access",
        });
        yield* second.store.reconcile;

        const storage = yield* openStorage(disk);
        const outbox = (yield* storage.loadSnapshot).outbox;
        const open = [MutationId.make("m-b"), MutationId.make("m-c")];
        expect(
          outbox.filter((row) => row.state._tag !== "Settled").map((row) => row.mutationId),
        ).toEqual(open);
        for (const tab of [first, second]) {
          const entries = yield* tab.store.entries;
          expect(entries.map((entry) => entry.mutation.envelope.mutationId)).toEqual(open);
        }
      }),
    ));

  test("a tier-0 eviction that leaves zero records keeps the cache incomplete until a full replace", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* openStorage(disk, { maxBytes: 800 });
        yield* storage.commit({ meta: { syncSeq: SyncSeq.make(5), schemaVersion: 1 } });
        const result = yield* storage.commit({
          puts: [{ record: record("project", "p-1", null, "x".repeat(900)), tier: 0 }],
        });
        expect(result.incomplete).toBe(true);
        expect((yield* storage.stats).records).toBe(0);

        yield* storage.commit({ meta: { syncSeq: SyncSeq.make(6), schemaVersion: 1 } });
        yield* storage.commit({
          puts: [{ record: record("thread", "t-1", s("z"), "small"), tier: 1 }],
        });
        expect(Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.incomplete)).toEqual(
          Option.some(true),
        );

        const reloaded = yield* openStore(disk);
        expect((yield* reloaded.store.hydrate).syncSeq).toBe(SyncSeq.make(0));

        yield* storage.commit({
          replaceAll: true,
          puts: [{ record: record("project", "p-1", null, "fits"), tier: 0 }],
          meta: { syncSeq: SyncSeq.make(7), schemaVersion: 1 },
        });
        expect((yield* storage.loadSnapshot).meta).toEqual(
          Option.some({ syncSeq: SyncSeq.make(7), schemaVersion: 1, incomplete: false }),
        );
      }),
    ));

  test("only the canonical writer persists records and checkpoints; a promoted follower writes its full state", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const follower = yield* openStore(disk, { canonicalWriter: false });
        yield* follower.store.hydrate;
        yield* follower.store.apply(bootstrap(4, [record("thread", "t-1", s("zerno"), "v4")]));
        yield* follower.store.flush;
        const storage = yield* openStorage(disk);
        expect((yield* storage.loadSnapshot).records).toEqual([]);
        expect((yield* storage.loadSnapshot).meta).toEqual(Option.none());

        yield* follower.store.setCanonicalWriter(true);
        yield* follower.store.flush;
        expect((yield* storage.loadSnapshot).records.map((stored) => stored.value)).toEqual(["v4"]);
        expect(Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.syncSeq)).toEqual(
          Option.some(SyncSeq.make(4)),
        );
      }),
    ));

  test("per-scope hydratedScopes persist across reload and never mark Tier-0 incomplete", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const { store } = yield* openStore(disk);
        yield* store.hydrate;
        yield* store.apply({
          _tag: "Bootstrap",
          snapshot: {
            syncSeq: SyncSeq.make(5),
            schemaVersion: 1,
            records: [record("project", "p-1", null, "p")],
            serverTime: 0,
          },
        });
        yield* store.flush;
        const storage = yield* openStorage(disk);
        expect(Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.incomplete)).toEqual(
          Option.some(false),
        );

        const scopeB = s("scope-b");
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: scopeB,
          records: [record("thread", "t-b", scopeB, "b")],
          syncSeq: SyncSeq.make(6),
        });
        yield* store.flush;
        const snapshot = yield* storage.loadSnapshot;
        expect(snapshot.records.map((stored) => stored.id).toSorted()).toEqual(["p-1", "t-b"]);
        expect(Option.map(snapshot.meta, (meta) => meta.incomplete)).toEqual(Option.some(false));
        expect(Option.map(snapshot.meta, (meta) => meta.syncSeq)).toEqual(
          Option.some(SyncSeq.make(5)),
        );
        expect(Option.map(snapshot.meta, (meta) => meta.hydratedScopes?.[scopeB]?.seq)).toEqual(
          Option.some(SyncSeq.make(6)),
        );

        const reloaded = yield* openStore(disk);
        expect((yield* reloaded.store.hydrate).syncSeq).toBe(SyncSeq.make(5));
        expect(yield* reloaded.store.scopeSeq(scopeB)).toBe(SyncSeq.make(6));
      }),
    ));

  test("an outbox write that evicts a tier-0 record keeps the cache incomplete across later ScopeHydrate", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const { store } = yield* openStore(disk, { maxBytes: 1200 });
        yield* store.hydrate;
        yield* store.apply({
          _tag: "Bootstrap",
          snapshot: {
            syncSeq: SyncSeq.make(5),
            schemaVersion: 1,
            records: [record("project", "p-1", null, "p".repeat(300))],
            serverTime: 0,
          },
        });
        yield* store.flush;
        const storage = yield* openStorage(disk, { maxBytes: 1200 });
        expect((yield* storage.loadSnapshot).records.map((stored) => stored.id)).toEqual(["p-1"]);

        yield* store.enqueue(bulkyMutation("m-1"));
        expect((yield* storage.loadSnapshot).records).toEqual([]);

        const scopeB = s("scope-b");
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: scopeB,
          records: [record("thread", "t-b", scopeB, "b")],
          syncSeq: SyncSeq.make(5),
        });
        yield* store.flush;

        const snapshot = yield* storage.loadSnapshot;
        expect(snapshot.records.map((stored) => stored.id)).not.toContain("p-1");
        expect(Option.map(snapshot.meta, (meta) => meta.incomplete)).toEqual(Option.some(true));
        const reloaded = yield* openStore(disk, { maxBytes: 1200 });
        expect((yield* reloaded.store.hydrate).syncSeq).toBe(SyncSeq.make(0));
      }),
    ));

  test("a promoted follower never clears the incompleteness of a cache it did not fully write", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* openStorage(disk, { maxBytes: 1200 });
        yield* storage.commit({
          replaceAll: true,
          puts: [{ record: record("project", "p-1", null, "p".repeat(300)), tier: 0 }],
          meta: { syncSeq: SyncSeq.make(4), schemaVersion: 1 },
        });
        const follower = yield* openStore(disk, { canonicalWriter: false, maxBytes: 1200 });
        expect((yield* follower.store.hydrate).syncSeq).toBe(SyncSeq.make(4));

        const evicting = yield* storage.commit({
          outbox: { ops: [{ _tag: "Put", mutation: bulkyMutation("m-leader") }] },
        });
        expect(evicting.incomplete).toBe(true);

        yield* follower.store.setCanonicalWriter(true);
        yield* follower.store.flush;
        expect(Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.incomplete)).toEqual(
          Option.some(true),
        );
        const reloaded = yield* openStore(disk, { maxBytes: 1200 });
        expect((yield* reloaded.store.hydrate).syncSeq).toBe(SyncSeq.make(0));
      }),
    ));

  test("an outbox eviction leaves the current screen hydrated without persisting a false checkpoint", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const { store, registry } = yield* openStore(disk, { maxBytes: 1200 });
        const scope = s("a");
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("task", "1", scope, "a".repeat(450))]));
        yield* store.flush;
        expect(yield* store.scopeSeq(scope)).toBe(SyncSeq.make(1));
        yield* store.enqueue(bulkyMutation("m-1"));
        expect(read(registry, store.scopeHydrated(scope))).toBe(true);
        yield* store.apply({ _tag: "DeltaBatch", deltas: [], syncSeq: SyncSeq.make(2) });
        yield* store.flush;
        const reloaded = yield* openStore(disk, { maxBytes: 1200 });
        yield* reloaded.store.hydrate;
        expect(yield* reloaded.store.scopeSeq(scope)).toBe(SyncSeq.make(0));
      }),
    ));

  test("a live upsert for a scope evicted from disk does not recreate its persisted checkpoint", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const { store } = yield* openStore(disk, { maxBytes: 1500 });
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("project", "p-1", null, "p")]));
        const scopeA = s("scope-a");
        const scopeB = s("scope-b");
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: scopeA,
          records: [record("thread", "t-a", scopeA, "a".repeat(350))],
          syncSeq: SyncSeq.make(2),
        });
        yield* store.flush;
        expect(yield* store.scopeSeq(scopeA)).toBe(SyncSeq.make(2));

        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: scopeB,
          records: [record("thread", "t-b", scopeB, "b".repeat(450))],
          syncSeq: SyncSeq.make(3),
        });
        yield* store.flush;
        expect(yield* store.scopeSeq(scopeA)).toBe(SyncSeq.make(0));

        yield* store.apply({
          _tag: "Delta",
          delta: {
            seq: SyncSeq.make(4),
            entity: "thread",
            id: "t-a-live",
            scope: scopeA,
            op: "upsert",
            value: "tiny",
            ackMutationId: null,
            at: 4,
          },
        });
        expect(yield* store.scopeSeq(scopeA)).toBe(SyncSeq.make(0));
        yield* store.flush;

        const reloaded = yield* openStore(disk, { maxBytes: 1500 });
        yield* reloaded.store.hydrate;
        expect(yield* reloaded.store.scopeSeq(scopeA)).toBe(SyncSeq.make(0));
      }),
    ));

  test("evicting the last hydrated scope clears hydratedScopes on disk so the old checkpoint does not return", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const { store } = yield* openStore(disk);
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("project", "p-1", null, "p")]));
        const scopeA = s("only-scope");
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: scopeA,
          records: [record("thread", "t-1", scopeA, "v1")],
          syncSeq: SyncSeq.make(2),
        });
        yield* store.flush;
        expect(yield* store.scopeSeq(scopeA)).toBe(SyncSeq.make(2));

        yield* store.apply({ _tag: "ScopeEvict", scope: scopeA, syncSeq: SyncSeq.make(3) });
        yield* store.flush;

        const storage = yield* openStorage(disk);
        expect(
          Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.hydratedScopes),
        ).toEqual(Option.some(undefined));
        const reloaded = yield* openStore(disk);
        yield* reloaded.store.hydrate;
        expect(yield* reloaded.store.scopeSeq(scopeA)).toBe(SyncSeq.make(0));
      }),
    ));
});
