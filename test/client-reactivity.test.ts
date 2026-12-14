import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer, Schema } from "effect";
import { AtomRegistry } from "effect/reactivity";
import { MemorySyncServer } from "../src/client/memory-server";
import { SyncClient } from "../src/client/runtime";
import { makeMemoryDisk, memoryStorage } from "../src/client/storage";
import { SyncStore } from "../src/client/store";
import { defineSyncEntity, defineSyncMutation } from "../src/client/typed";
import { SyncSeq, scopeId } from "../src/protocol";
import type { MemoryDisk } from "../src/client/storage";
import { eventually, observe, read, record, registryLayer, runTest } from "./client-harness";

const ZERNO = scopeId("repo", "zerno");

const manualRegistry = () => {
  const tasks: Array<() => void> = [];
  const registry = AtomRegistry.make({
    scheduleTask: (task) => {
      tasks.push(task);
      return () => undefined;
    },
  });
  const settle = Effect.sync(() => {
    while (tasks.length > 0) tasks.shift()?.();
  });
  return { registry, settle };
};

const Thread = defineSyncEntity({
  kind: "thread",
  schema: Schema.Struct({ title: Schema.String, createdAt: Schema.DateTimeUtcFromMillis }),
});

const RenameThread = defineSyncMutation({
  kind: "thread.rename",
  payload: Schema.Struct({ id: Schema.String, title: Schema.String }),
  optimistic: ({ id, title }: { readonly id: string; readonly title: string }) => [
    Thread.upsert(id, ZERNO, { title, createdAt: createdAt(0) }),
  ],
});

const createdAt = (millis: number) => Schema.decodeSync(Schema.DateTimeUtcFromMillis)(millis);

describe("reactive atoms", () => {
  test("1,000 subscribe and unsubscribe cycles leave no registry nodes behind", () =>
    runTest(
      Effect.gen(function* () {
        const { registry, settle: settleRegistry } = manualRegistry();
        const context = yield* Layer.build(
          SyncStore.layer().pipe(
            Layer.provide(
              memoryStorage({
                disk: makeMemoryDisk(),
                namespace: {
                  appNamespace: "app",
                  userId: "u-1",
                  schemaVersion: 1,
                },
              }),
            ),
            Layer.provide(registryLayer(registry)),
          ),
        );
        const store = Context.get(context, SyncStore);
        yield* store.hydrate;
        yield* store.apply({
          _tag: "Bootstrap",
          snapshot: {
            syncSeq: SyncSeq.make(1),
            schemaVersion: 1,
            records: [record("thread", "t-1", ZERNO, "v1")],
            serverTime: 0,
          },
        });
        yield* settleRegistry;
        const baseline = registry.getNodes().size;

        for (let index = 0; index < 1_000; index += 1) {
          const entity = observe(registry, store.entityAtom("thread", `t-${index}`));
          const collection = observe(
            registry,
            store.collectionAtom("thread", scopeId("repo", `scope-${index}`)),
          );
          entity.cancel();
          collection.cancel();
        }
        yield* settleRegistry;
        expect(registry.getNodes().size).toBe(baseline);

        const again = observe(registry, store.entityAtom("thread", "t-1"));
        yield* store.apply({
          _tag: "Delta",
          delta: {
            seq: SyncSeq.make(2),
            entity: "thread",
            id: "t-1",
            scope: ZERNO,
            op: "upsert",
            value: "v2",
            ackMutationId: null,
            at: 2,
          },
        });
        expect(again.values).toEqual(["v1", "v2"]);
        again.cancel();
      }),
    ));

  test("typed entities decode server values and typed mutations encode payload and overlay", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          {
            entity: "thread",
            id: "t-1",
            scope: ZERNO,
            value: { title: "Seeded", createdAt: 10 },
          },
          { entity: "thread", id: "t-bad", scope: ZERNO, value: { title: 42 } },
        ]);
        yield* server.holdMutations;
        const registry = AtomRegistry.make();
        const client = Context.get(
          yield* Layer.build(
            SyncClient.layerMemory({
              server,
              initialScopes: Effect.succeed([ZERNO]),
            }).pipe(Layer.provide(registryLayer(registry))),
          ),
          SyncClient,
        );
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        const seeded = read(registry, client.entity(Thread, "t-1"));
        expect(seeded?.title).toBe("Seeded");
        expect(seeded?.createdAt.epochMilliseconds).toBe(10);
        expect(read(registry, client.entity(Thread, "t-bad"))).toBeUndefined();
        expect(client.entity(Thread, "t-1")).toBe(client.entity(Thread, "t-1"));

        const titles = observe(registry, client.collection(Thread, ZERNO));
        yield* client.mutateTyped(RenameThread, { id: "t-1", title: "Typed" });
        const request = yield* server.nextMutation;
        expect(request.envelope.payload).toEqual({ id: "t-1", title: "Typed" });
        expect(titles.values.map((threads) => threads.map((thread) => thread.title))).toEqual([
          ["Seeded"],
          ["Typed"],
        ]);
        titles.cancel();
      }),
    ));

  test("scopeHydrated is true on the first read after a cold restore, even for an empty scope", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const EMPTY = scopeId("taskspace", "empty");
        const first = yield* openHydrationStore(disk);
        yield* first.store.hydrate;
        yield* first.store.apply({
          _tag: "Bootstrap",
          snapshot: { syncSeq: SyncSeq.make(1), schemaVersion: 1, records: [], serverTime: 0 },
        });
        const flag = observe(first.registry, first.store.scopeHydrated(EMPTY));
        yield* first.store.apply({
          _tag: "ScopeHydrate",
          scope: EMPTY,
          syncSeq: SyncSeq.make(2),
          records: [],
        });
        expect(flag.values).toEqual([false, true]);
        yield* first.store.flush;
        flag.cancel();

        const second = yield* openHydrationStore(disk);
        expect(read(second.registry, second.store.scopeHydrated(EMPTY))).toBe(false);
        yield* second.store.hydrate;
        expect(read(second.registry, second.store.scopeHydrated(EMPTY))).toBe(true);
        expect(read(second.registry, second.store.collectionAtom("task", EMPTY))).toEqual([]);
      }),
    ));

  test("a cache written before the current bootstrap generation keeps its records but resumes from zero", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const older = yield* openHydrationStore(disk, 1);
        yield* older.store.hydrate;
        yield* older.store.apply({
          _tag: "Bootstrap",
          snapshot: {
            syncSeq: SyncSeq.make(7),
            schemaVersion: 1,
            records: [
              { entity: "workspace", id: "w-1", scope: null, value: "cached", updatedAt: 0 },
            ],
            serverTime: 0,
          },
        });
        yield* older.store.apply({
          _tag: "ScopeHydrate",
          scope: ZERNO,
          records: [{ entity: "thread", id: "t-1", scope: ZERNO, value: "cached", updatedAt: 0 }],
          syncSeq: SyncSeq.make(7),
        });
        yield* older.store.flush;

        const same = yield* openHydrationStore(disk, 1);
        yield* same.store.hydrate;
        expect(yield* same.store.resumeSeq).toBe(SyncSeq.make(7));

        const newer = yield* openHydrationStore(disk, 2);
        yield* newer.store.hydrate;
        expect(read(newer.registry, newer.store.entityAtom("workspace", "w-1"))).toBe("cached");
        expect(yield* newer.store.resumeSeq).toBe(SyncSeq.make(0));
        expect(yield* same.store.scopeSeq(ZERNO)).toBe(SyncSeq.make(7));
        expect(yield* newer.store.scopeSeq(ZERNO)).toBe(SyncSeq.make(0));
        expect(read(newer.registry, newer.store.entityAtom("thread", "t-1"))).toBe("cached");
      }),
    ));

  test("scopeHydrated turns false when the scope is evicted or the store resets", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openHydrationStore(makeMemoryDisk());
        yield* store.hydrate;
        const flag = observe(registry, store.scopeHydrated(ZERNO));
        const hydrateZerno = (seq: number) =>
          store.apply({
            _tag: "ScopeHydrate",
            scope: ZERNO,
            syncSeq: SyncSeq.make(seq),
            records: [{ entity: "thread", id: "t-1", scope: ZERNO, value: "v", updatedAt: 0 }],
          });
        yield* hydrateZerno(1);
        yield* store.apply({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: SyncSeq.make(2) });
        yield* hydrateZerno(3);
        yield* store.reset;
        expect(flag.values).toEqual([false, true, false, true, false]);
        flag.cancel();
      }),
    ));
});

const openHydrationStore = Effect.fnUntraced(function* (
  disk: MemoryDisk,
  bootstrapGeneration?: number,
) {
  const registry = AtomRegistry.make();
  const context = yield* Layer.build(
    SyncStore.layer({
      persistDelay: "100 millis",
      ...(bootstrapGeneration === undefined ? {} : { bootstrapGeneration }),
    }).pipe(
      Layer.provide(
        memoryStorage({
          disk,
          namespace: { appNamespace: "app", userId: "u-1", schemaVersion: 1 },
        }),
      ),
      Layer.provide(registryLayer(registry)),
    ),
  );
  return { store: Context.get(context, SyncStore), registry };
});
